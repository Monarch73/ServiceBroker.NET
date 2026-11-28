using System.Data;
using System.Transactions;
using Microsoft.Data.SqlClient;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Manages the durable <c>[sb].[Subscriptions]</c> registry with TTL-cached polymorphic subscriber lookup,
/// per-service deduplication, and idempotent startup upserts (<c>FR-026</c>, <c>FR-028</c>, <c>ADR-007</c>).
/// </summary>
public sealed class SubscriptionRegistry : IDisposable
{
    private readonly ISqlConnectionFactory _connectionFactory;
    private readonly SqlServerTransportOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly SemaphoreSlim _cacheGate = new(1, 1);

    private volatile CachedSnapshot? _snapshot;

    /// <summary>
    /// Initializes a new instance of the <see cref="SubscriptionRegistry"/> class.
    /// </summary>
    public SubscriptionRegistry(
        ISqlConnectionFactory connectionFactory,
        SqlServerTransportOptions options,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(connectionFactory);
        ArgumentNullException.ThrowIfNull(options);

        _connectionFactory = connectionFactory;
        _options = options;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// Idempotently upserts all logical message type URNs subscribed by <paramref name="endpointName"/> into
    /// <c>[sb].[Subscriptions]</c> and invalidates the local cache immediately (<c>FR-026</c>).
    /// Existing subscriptions for other endpoints or previously registered types are never automatically deleted (<c>ADR-007</c>).
    /// </summary>
    public async Task UpsertSubscriptionsAsync(
        string schemaName,
        string subscriberServiceUri,
        string endpointName,
        IEnumerable<string> subscribedMessageTypes,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(subscribedMessageTypes);
        string validSchema = SqlIdentifierValidator.ValidateSchemaName(schemaName);
        string validServiceUri = SqlIdentifierValidator.ValidateServiceBrokerUri(subscriberServiceUri);
        string validEndpoint = SqlIdentifierValidator.ValidateEndpointName(endpointName);

        List<string> distinctUrns = [];
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (string rawUrn in subscribedMessageTypes)
        {
            DefaultMessageTypeNameFormatter.ValidateUrn(rawUrn, requireCanonicalMessageFormat: false);
            if (seen.Add(rawUrn))
            {
                distinctUrns.Add(rawUrn);
            }
        }

        if (distinctUrns.Count == 0)
        {
            return;
        }

        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(validSchema, TopologyModel.SubscriptionsTableName);
        DateTime utcNow = _timeProvider.GetUtcNow().UtcDateTime;

        // Autonomous upsert outside any caller transaction so subscription writes never collide with receive rollbacks
        using var suppress = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled);
        await using SqlConnection conn = await _connectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);
        await using var tx = (SqlTransaction)await conn
            .BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, cancellationToken)
            .ConfigureAwait(false);

        foreach (string urn in distinctUrns)
        {
            await using var cmd = new SqlCommand(
                $"""
                 UPDATE {tableName} WITH (UPDLOCK, HOLDLOCK)
                 SET [EndpointName]  = @endpointName,
                     [LastSeenAtUtc] = @nowUtc
                 WHERE [MessageType]       = @messageType
                   AND [SubscriberService] = @subscriberService;

                 IF @@ROWCOUNT = 0
                 BEGIN
                     INSERT INTO {tableName}
                         ([MessageType], [SubscriberService], [EndpointName], [RegisteredAtUtc], [LastSeenAtUtc])
                     VALUES
                         (@messageType, @subscriberService, @endpointName, @nowUtc, @nowUtc);
                 END
                 """,
                conn,
                tx);

            cmd.Parameters.Add(new SqlParameter("@messageType", SqlDbType.NVarChar, 256) { Value = urn });
            cmd.Parameters.Add(new SqlParameter("@subscriberService", SqlDbType.NVarChar, 256) { Value = validServiceUri });
            cmd.Parameters.Add(new SqlParameter("@endpointName", SqlDbType.NVarChar, 128) { Value = validEndpoint });
            cmd.Parameters.Add(new SqlParameter("@nowUtc", SqlDbType.DateTime2, 3) { Value = utcNow });

            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
        suppress.Complete();

        InvalidateCache();
    }

    /// <summary>
    /// Resolves all unique subscribed Service Broker service URIs matching any logical URN in <paramref name="messageTypes"/>,
    /// deduplicated per subscriber service so polymorphic hierarchies never double-deliver to the same endpoint (<c>FR-028</c>, <c>ADR-007</c>).
    /// </summary>
    public async Task<IReadOnlyList<string>> ResolveSubscriberServicesAsync(
        string schemaName,
        IReadOnlyList<string> messageTypes,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messageTypes);
        if (messageTypes.Count == 0)
        {
            return [];
        }

        CachedSnapshot snapshot = await GetOrRefreshSnapshotAsync(schemaName, cancellationToken).ConfigureAwait(false);
        return ResolveFromIndex(snapshot.ByMessageType, messageTypes);
    }

    /// <summary>
    /// Immediately invalidates the in-memory subscription cache so the next publish refreshes from <c>[sb].[Subscriptions]</c>.
    /// </summary>
    public void InvalidateCache() => _snapshot = null;

    /// <summary>
    /// Lists all durable rows currently stored in <c>[sb].[Subscriptions]</c> (<c>FR-049</c>).
    /// </summary>
    public async Task<IReadOnlyList<SubscriptionDto>> ListSubscriptionsAsync(
        string schemaName,
        CancellationToken cancellationToken = default)
    {
        string validSchema = SqlIdentifierValidator.ValidateSchemaName(schemaName);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(validSchema, TopologyModel.SubscriptionsTableName);

        var rows = new List<SubscriptionDto>();
        await using SqlConnection conn = await _connectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);
        await using var cmd = new SqlCommand(
            $"""
             SELECT [MessageType], [SubscriberService], [EndpointName], [RegisteredAtUtc], [LastSeenAtUtc]
             FROM {tableName}
             ORDER BY [MessageType] ASC, [EndpointName] ASC, [SubscriberService] ASC;
             """,
            conn);

        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
        {
            rows.Add(new SubscriptionDto(
                MessageType: reader.GetString(0),
                SubscriberService: reader.GetString(1),
                EndpointName: reader.GetString(2),
                RegisteredAtUtc: new DateTimeOffset(DateTime.SpecifyKind(reader.GetDateTime(3), DateTimeKind.Utc)),
                LastSeenAtUtc: new DateTimeOffset(DateTime.SpecifyKind(reader.GetDateTime(4), DateTimeKind.Utc))));
        }

        return rows;
    }

    /// <summary>
    /// Permanently removes a subscription row from <c>[sb].[Subscriptions]</c> and invalidates the local cache (<c>FR-049</c>).
    /// </summary>
    /// <returns><see langword="true"/> if a matching row was deleted; otherwise <see langword="false"/>.</returns>
    public async Task<bool> DeleteSubscriptionAsync(
        string schemaName,
        string messageType,
        string subscriberService,
        CancellationToken cancellationToken = default)
    {
        string validSchema = SqlIdentifierValidator.ValidateSchemaName(schemaName);
        DefaultMessageTypeNameFormatter.ValidateUrn(messageType, requireCanonicalMessageFormat: false);
        string validServiceUri = SqlIdentifierValidator.ValidateServiceBrokerUri(subscriberService);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(validSchema, TopologyModel.SubscriptionsTableName);

        using var suppress = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled);
        await using SqlConnection conn = await _connectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);
        await using var cmd = new SqlCommand(
            $"""
             DELETE FROM {tableName}
             WHERE [MessageType]       = @messageType
               AND [SubscriberService] = @subscriberService;
             """,
            conn);
        cmd.Parameters.Add(new SqlParameter("@messageType", SqlDbType.NVarChar, 256) { Value = messageType });
        cmd.Parameters.Add(new SqlParameter("@subscriberService", SqlDbType.NVarChar, 256) { Value = validServiceUri });

        int affected = await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        suppress.Complete();

        if (affected > 0)
        {
            InvalidateCache();
        }

        return affected > 0;
    }

    /// <summary>
    /// Pure helper resolving and deduplicating subscriber service URIs across a polymorphic <paramref name="messageTypes"/> list.
    /// </summary>
    internal static IReadOnlyList<string> ResolveFromIndex(
        IReadOnlyDictionary<string, IReadOnlyList<string>> index,
        IReadOnlyList<string> messageTypes)
    {
        if (messageTypes.Count == 0 || index.Count == 0)
        {
            return [];
        }

        var uniqueServices = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (string urn in messageTypes)
        {
            if (index.TryGetValue(urn, out IReadOnlyList<string>? subscribers))
            {
                foreach (string subscriber in subscribers)
                {
                    uniqueServices.Add(subscriber);
                }
            }
        }

        if (uniqueServices.Count == 0)
        {
            return [];
        }

        string[] result = [.. uniqueServices];
        Array.Sort(result, StringComparer.OrdinalIgnoreCase);
        return result;
    }

    private async Task<CachedSnapshot> GetOrRefreshSnapshotAsync(string schemaName, CancellationToken cancellationToken)
    {
        DateTimeOffset now = _timeProvider.GetUtcNow();
        CachedSnapshot? current = _snapshot;
        if (current is not null && now < current.ExpiresAtUtc)
        {
            return current;
        }

        await _cacheGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            now = _timeProvider.GetUtcNow();
            current = _snapshot;
            if (current is not null && now < current.ExpiresAtUtc)
            {
                return current;
            }

            Dictionary<string, List<string>> map = new(StringComparer.Ordinal);
            string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.SubscriptionsTableName);

            using var suppress = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled);
            await using SqlConnection conn = await _connectionFactory
                .CreateOpenConnectionAsync(cancellationToken)
                .ConfigureAwait(false);

            await using var cmd = new SqlCommand(
                $"SELECT [MessageType], [SubscriberService] FROM {tableName};",
                conn);

            await using SqlDataReader reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                string messageType = reader.GetString(0);
                string subscriberService = reader.GetString(1);
                if (!map.TryGetValue(messageType, out List<string>? list))
                {
                    list = [];
                    map[messageType] = list;
                }

                list.Add(subscriberService);
            }

            suppress.Complete();

            var frozen = new Dictionary<string, IReadOnlyList<string>>(map.Count, StringComparer.Ordinal);
            foreach (KeyValuePair<string, List<string>> kvp in map)
            {
                frozen[kvp.Key] = kvp.Value;
            }

            var refreshed = new CachedSnapshot(frozen, now.Add(_options.SubscriptionCacheTtl));
            _snapshot = refreshed;
            return refreshed;
        }
        finally
        {
            _cacheGate.Release();
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        _cacheGate.Dispose();
    }

    private sealed record CachedSnapshot(
        IReadOnlyDictionary<string, IReadOnlyList<string>> ByMessageType,
        DateTimeOffset ExpiresAtUtc);
}
