using System.Data;
using System.Text.Json;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// SQL Server implementation of <see cref="ISubscriptionStore"/> backed by <c>[sb].[Subscriptions]</c>.
/// </summary>
internal sealed partial class SqlSubscriptionStore : ISubscriptionStore
{
    private readonly IBrokerTransactionFactory _transactionFactory;
    private readonly ILogger _logger;

    public SqlSubscriptionStore(IBrokerTransactionFactory transactionFactory, ILogger<SqlSubscriptionStore>? logger = null)
    {
        ArgumentNullException.ThrowIfNull(transactionFactory);
        _transactionFactory = transactionFactory;
        _logger = logger ?? (ILogger)NullLogger<SqlSubscriptionStore>.Instance;
    }

    public async Task<IReadOnlyList<ReplacedBindingCount>> UpsertSubscriptionBindingsAsync(
        string schemaName,
        string endpointName,
        string subscriberService,
        IReadOnlyList<SubscriptionBinding> bindings,
        DateTime nowUtc,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(bindings);
        string validSchema = SqlIdentifierValidator.ValidateSchemaName(schemaName);
        string validEndpoint = SqlIdentifierValidator.ValidateEndpointName(endpointName);
        string validServiceUri = SqlIdentifierValidator.ValidateServiceBrokerUri(subscriberService);

        if (bindings.Count == 0)
        {
            return [];
        }

        SubscriptionKeySize.EnsureWithinLimit(bindings, validServiceUri);

        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(validSchema, TopologyModel.SubscriptionsTableName);

        var replacedFilteredBindings = new List<ReplacedBindingCount>();
        await _transactionFactory.ExecuteAutonomousAsync(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                await SubscriptionRegistrationLock.AcquireForRegistrationAsync(sqlTx, tableName, ct).ConfigureAwait(false);
                // Match clustered PK ascending order (MessageType, SubscriberService, BindingKey) to prevent lock-order inversion.
                foreach (IGrouping<string, SubscriptionBinding> messageTypeBindings in bindings
                    .GroupBy(static b => b.MessageTypeUrn, StringComparer.Ordinal)
                    .OrderBy(static g => g.Key, StringComparer.Ordinal))
                {
                    SubscriptionBinding[] orderedBindings = [.. messageTypeBindings.OrderBy(static b => b.BindingKey, StringComparer.Ordinal)];
                    int removed = await DeleteStaleBindingsAsync(sqlTx, tableName, validServiceUri, messageTypeBindings.Key, orderedBindings, ct).ConfigureAwait(false);
                    if (removed > 0 && !orderedBindings.Any(static b => b.IsFiltered))
                    {
                        replacedFilteredBindings.Add(new ReplacedBindingCount(messageTypeBindings.Key, removed));
                    }

                    foreach (SubscriptionBinding binding in orderedBindings)
                    {
                        await UpsertBindingAsync(sqlTx, tableName, validEndpoint, validServiceUri, binding, nowUtc, ct).ConfigureAwait(false);
                    }
                }
            },
            cancellationToken).ConfigureAwait(false);

        return replacedFilteredBindings;
    }

    public Task<IReadOnlyList<SubscriptionDto>> ListSubscriptionsAsync(
        string schemaName,
        CancellationToken cancellationToken = default)
    {
        string validSchema = SqlIdentifierValidator.ValidateSchemaName(schemaName);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(validSchema, TopologyModel.SubscriptionsTableName);

        return _transactionFactory.ExecuteAutonomousAsync<IReadOnlyList<SubscriptionDto>>(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                var rows = new List<SubscriptionDto>();

                await using var cmd = new SqlCommand(
                    $"""
                     SELECT [MessageType], [SubscriberService], [EndpointName], [RegisteredAtUtc], [LastSeenAtUtc],
                            [BindingKey], [RoutingKeyPattern], [HeaderFiltersJson], [MatchAllHeaders]
                     FROM {tableName}
                     ORDER BY [MessageType] ASC, [EndpointName] ASC, [SubscriberService] ASC, [BindingKey] ASC;
                     """,
                    sqlTx.Connection,
                    sqlTx.Transaction);

                await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    rows.Add(new SubscriptionDto(
                        MessageType: reader.GetString(0),
                        SubscriberService: reader.GetString(1),
                        EndpointName: reader.GetString(2),
                        RegisteredAtUtc: new DateTimeOffset(DateTime.SpecifyKind(reader.GetDateTime(3), DateTimeKind.Utc)),
                        LastSeenAtUtc: new DateTimeOffset(DateTime.SpecifyKind(reader.GetDateTime(4), DateTimeKind.Utc)),
                        BindingKey: reader.GetString(5),
                        RoutingKeyPattern: reader.IsDBNull(6) ? null : reader.GetString(6),
                        HeaderFilters: ReadHeaderFiltersForListing(reader, 7),
                        MatchAllHeaders: reader.GetBoolean(8)));
                }

                return rows;
            },
            cancellationToken);
    }

    public Task<bool> DeleteSubscriptionAsync(
        string schemaName,
        string messageType,
        string subscriberService,
        string? bindingKey = null,
        CancellationToken cancellationToken = default)
    {
        string validSchema = SqlIdentifierValidator.ValidateSchemaName(schemaName);
        DefaultMessageTypeNameFormatter.ValidateUrn(messageType, requireCanonicalMessageFormat: false);
        string validServiceUri = SqlIdentifierValidator.ValidateServiceBrokerUri(subscriberService);
        if (bindingKey is { Length: > SubscriptionBindingKey.MaxLength })
        {
            throw new ServiceBrokerConfigurationException(
                $"Binding key length ({bindingKey.Length}) exceeds the maximum of {SubscriptionBindingKey.MaxLength} characters.");
        }

        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(validSchema, TopologyModel.SubscriptionsTableName);

        return _transactionFactory.ExecuteAutonomousAsync(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                await using var cmd = new SqlCommand(
                    $"""
                     DELETE FROM {tableName}
                     WHERE [MessageType]       = @messageType
                       AND [SubscriberService] = @subscriberService
                       AND (@bindingKey IS NULL OR [BindingKey] = @bindingKey);
                     """,
                    sqlTx.Connection,
                    sqlTx.Transaction);
                cmd.Parameters.Add(new SqlParameter("@messageType", SqlDbType.NVarChar, 256) { Value = messageType });
                cmd.Parameters.Add(new SqlParameter("@subscriberService", SqlDbType.NVarChar, 256) { Value = validServiceUri });
                cmd.Parameters.Add(new SqlParameter("@bindingKey", SqlDbType.NVarChar, SubscriptionBindingKey.MaxLength) { Value = (object?)bindingKey ?? DBNull.Value });

                int affected = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                return affected > 0;
            },
            cancellationToken);
    }

    public Task<int> DeleteSubscriptionsForServiceAsync(
        string schemaName,
        string subscriberService,
        CancellationToken cancellationToken = default)
    {
        string validSchema = SqlIdentifierValidator.ValidateSchemaName(schemaName);
        string validServiceUri = SqlIdentifierValidator.ValidateServiceBrokerUri(subscriberService);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(validSchema, TopologyModel.SubscriptionsTableName);

        return _transactionFactory.ExecuteAutonomousAsync(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                await using var cmd = new SqlCommand(
                    $"DELETE FROM {tableName} WHERE [SubscriberService] = @subscriberService;",
                    sqlTx.Connection,
                    sqlTx.Transaction);
                cmd.Parameters.Add(new SqlParameter("@subscriberService", SqlDbType.NVarChar, 256) { Value = validServiceUri });

                return await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            },
            cancellationToken);
    }

    public Task<IReadOnlyList<SubscriptionIndexEntry>> LoadSubscriptionIndexAsync(
        string schemaName,
        CancellationToken cancellationToken = default)
    {
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.SubscriptionsTableName);

        return _transactionFactory.ExecuteAutonomousAsync<IReadOnlyList<SubscriptionIndexEntry>>(
            (tx, ct) => LoadSubscriptionIndexCoreAsync(
                SqlBrokerTransactionContext.Unwrap(tx),
                tableName,
                releaseAppLockAfterRead: false,
                ct),
            cancellationToken);
    }

    public Task<IReadOnlyList<SubscriptionIndexEntry>> LoadSubscriptionIndexOnTransactionAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.SubscriptionsTableName);
        return LoadSubscriptionIndexCoreAsync(
            SqlBrokerTransactionContext.Unwrap(transaction),
            tableName,
            releaseAppLockAfterRead: true,
            cancellationToken);
    }

    private static async Task<IReadOnlyList<SubscriptionIndexEntry>> LoadSubscriptionIndexCoreAsync(
        SqlBrokerTransactionContext sqlTx,
        string tableName,
        bool releaseAppLockAfterRead,
        CancellationToken ct)
    {
        await SubscriptionRegistrationLock.AcquireForReadAsync(sqlTx, tableName, ct).ConfigureAwait(false);
        try
        {
            var entries = new List<SubscriptionIndexEntry>();

            await using var cmd = new SqlCommand(
                $"SELECT [MessageType], [SubscriberService], [BindingKey], [RoutingKeyPattern], [HeaderFiltersJson], [MatchAllHeaders] FROM {tableName};",
                sqlTx.Connection,
                sqlTx.Transaction);

            await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
            while (await reader.ReadAsync(ct).ConfigureAwait(false))
            {
                IReadOnlyDictionary<string, string>? headerFilters = null;
                Exception? corruptionException = null;
                if (!reader.IsDBNull(4))
                {
                    try
                    {
                        headerFilters = SubscriptionHeaderFiltersJson.Deserialize(reader.GetString(4));
                    }
                    catch (JsonException ex)
                    {
                        corruptionException = ex;
                    }
                }

                entries.Add(new SubscriptionIndexEntry(
                    MessageType: reader.GetString(0),
                    SubscriberService: reader.GetString(1),
                    BindingKey: reader.GetString(2),
                    RoutingKeyPattern: reader.IsDBNull(3) ? null : reader.GetString(3),
                    HeaderFilters: headerFilters,
                    HeaderMatchMode: reader.GetBoolean(5) ? HeaderMatchMode.All : HeaderMatchMode.Any,
                    CorruptionException: corruptionException));
            }

            return entries;
        }
        finally
        {
            if (releaseAppLockAfterRead)
            {
                await SubscriptionRegistrationLock.ReleaseAfterReadAsync(sqlTx, tableName, CancellationToken.None).ConfigureAwait(false);
            }
        }
    }

    private static async Task<int> DeleteStaleBindingsAsync(
        SqlBrokerTransactionContext sqlTx,
        string tableName,
        string subscriberService,
        string messageType,
        IReadOnlyList<SubscriptionBinding> currentBindings,
        CancellationToken cancellationToken)
    {
        await using var cmd = new SqlCommand(
            $"""
             DELETE FROM {tableName}
             WHERE [MessageType]       = @messageType
               AND [SubscriberService] = @subscriberService
               AND [BindingKey] NOT IN (SELECT [value] COLLATE DATABASE_DEFAULT FROM OPENJSON(@currentBindingKeys));
             """,
            sqlTx.Connection,
            sqlTx.Transaction);
        cmd.Parameters.Add(new SqlParameter("@messageType", SqlDbType.NVarChar, 256) { Value = messageType });
        cmd.Parameters.Add(new SqlParameter("@subscriberService", SqlDbType.NVarChar, 256) { Value = subscriberService });
        cmd.Parameters.Add(new SqlParameter("@currentBindingKeys", SqlDbType.NVarChar, -1)
        {
            Value = JsonSerializer.Serialize(currentBindings.Select(static b => b.BindingKey)),
        });

        return await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static async Task UpsertBindingAsync(
        SqlBrokerTransactionContext sqlTx,
        string tableName,
        string endpointName,
        string subscriberService,
        SubscriptionBinding binding,
        DateTime nowUtc,
        CancellationToken cancellationToken)
    {
        // The binding key covers the filter columns. They are written again anyway, which repairs a damaged row.
        await using var cmd = new SqlCommand(
            $"""
             UPDATE {tableName} WITH (UPDLOCK, HOLDLOCK)
             SET [EndpointName]  = @endpointName,
                 [LastSeenAtUtc] = @nowUtc,
                 [RoutingKeyPattern] = @routingKeyPattern,
                 [HeaderFiltersJson] = @headerFiltersJson,
                 [MatchAllHeaders] = @matchAllHeaders
             WHERE [MessageType]       = @messageType
               AND [SubscriberService] = @subscriberService
               AND [BindingKey]        = @bindingKey;

             IF @@ROWCOUNT = 0
             BEGIN
                 INSERT INTO {tableName}
                     ([MessageType], [SubscriberService], [EndpointName], [RegisteredAtUtc], [LastSeenAtUtc],
                      [BindingKey], [RoutingKeyPattern], [HeaderFiltersJson], [MatchAllHeaders])
                 VALUES
                     (@messageType, @subscriberService, @endpointName, @nowUtc, @nowUtc,
                      @bindingKey, @routingKeyPattern, @headerFiltersJson, @matchAllHeaders);
             END
             """,
            sqlTx.Connection,
            sqlTx.Transaction);

        cmd.Parameters.Add(new SqlParameter("@messageType", SqlDbType.NVarChar, 256) { Value = binding.MessageTypeUrn });
        cmd.Parameters.Add(new SqlParameter("@subscriberService", SqlDbType.NVarChar, 256) { Value = subscriberService });
        cmd.Parameters.Add(new SqlParameter("@endpointName", SqlDbType.NVarChar, 128) { Value = endpointName });
        cmd.Parameters.Add(new SqlParameter("@nowUtc", SqlDbType.DateTime2, 3) { Value = nowUtc });
        cmd.Parameters.Add(new SqlParameter("@bindingKey", SqlDbType.NVarChar, SubscriptionBindingKey.MaxLength) { Value = binding.BindingKey });
        cmd.Parameters.Add(new SqlParameter("@routingKeyPattern", SqlDbType.NVarChar, 256) { Value = (object?)binding.RoutingKeyPattern ?? DBNull.Value });
        cmd.Parameters.Add(new SqlParameter("@headerFiltersJson", SqlDbType.NVarChar, -1) { Value = (object?)SubscriptionHeaderFiltersJson.Serialize(binding.HeaderFilters) ?? DBNull.Value });
        cmd.Parameters.Add(new SqlParameter("@matchAllHeaders", SqlDbType.Bit) { Value = binding.HeaderMatchMode == HeaderMatchMode.All });

        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private IReadOnlyDictionary<string, string>? ReadHeaderFiltersForListing(SqlDataReader reader, int ordinal)
    {
        try
        {
            return SubscriptionHeaderFiltersJson.Deserialize(reader.IsDBNull(ordinal) ? null : reader.GetString(ordinal));
        }
        catch (JsonException ex)
        {
            // The row stays listed, with its binding key, so that it can be deleted.
            LogCorruptSubscriptionRow(_logger, reader.GetString(0), reader.GetString(1), reader.GetString(5), ex);
            return null;
        }
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.CorruptSubscriptionRowListingFallback,
        EventName = "CorruptSubscriptionRowListingFallback",
        Level = LogLevel.Error,
        Message = "The header filters of subscription row (MessageType='{MessageType}', SubscriberService='{SubscriberService}', BindingKey='{BindingKey}') cannot be read; listing it without them.")]
    private static partial void LogCorruptSubscriptionRow(ILogger logger, string messageType, string subscriberService, string bindingKey, Exception exception);
}
