using Microsoft.Extensions.Options;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Manages the durable <c>[sb].[Subscriptions]</c> registry with TTL-cached polymorphic subscriber lookup,
/// per-service deduplication, and idempotent startup upserts (<c>FR-026</c>, <c>FR-028</c>, <c>ADR-007</c>).
/// </summary>
public sealed class SubscriptionRegistry : ISubscriptionRegistry, IDisposable
{
    private readonly ISubscriptionStore _store;
    private readonly SqlServerTransportOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly SemaphoreSlim _cacheGate = new(1, 1);

    private volatile CachedSnapshot? _snapshot;

    /// <summary>
    /// Initializes a new instance of the <see cref="SubscriptionRegistry"/> class.
    /// </summary>
    public SubscriptionRegistry(
        ISubscriptionStore store,
        IOptions<SqlServerTransportOptions> options,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(options);

        _store = store;
        _options = options.Value;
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

        DateTime utcNow = _timeProvider.GetUtcNow().UtcDateTime;
        await _store
            .UpsertSubscriptionsAsync(validSchema, validEndpoint, validServiceUri, distinctUrns, utcNow, cancellationToken)
            .ConfigureAwait(false);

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
    public Task<IReadOnlyList<SubscriptionDto>> ListSubscriptionsAsync(
        string schemaName,
        CancellationToken cancellationToken = default)
    {
        string validSchema = SqlIdentifierValidator.ValidateSchemaName(schemaName);
        return _store.ListSubscriptionsAsync(validSchema, cancellationToken);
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

        bool deleted = await _store
            .DeleteSubscriptionAsync(validSchema, messageType, validServiceUri, cancellationToken)
            .ConfigureAwait(false);

        if (deleted)
        {
            InvalidateCache();
        }

        return deleted;
    }

    /// <summary>
    /// Permanently removes all subscription rows for <paramref name="subscriberService"/> and immediately
    /// invalidates the local cache.
    /// </summary>
    /// <returns>The number of subscription rows deleted.</returns>
    public async Task<int> DeleteSubscriptionsForServiceAsync(
        string schemaName,
        string subscriberService,
        CancellationToken cancellationToken = default)
    {
        string validSchema = SqlIdentifierValidator.ValidateSchemaName(schemaName);
        string validServiceUri = SqlIdentifierValidator.ValidateServiceBrokerUri(subscriberService);

        int deletedCount = await _store
            .DeleteSubscriptionsForServiceAsync(validSchema, validServiceUri, cancellationToken)
            .ConfigureAwait(false);

        InvalidateCache();
        return deletedCount;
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

            IReadOnlyList<(string MessageType, string SubscriberService)> pairs = await _store
                .LoadSubscriptionIndexAsync(schemaName, cancellationToken)
                .ConfigureAwait(false);

            var map = new Dictionary<string, List<string>>(StringComparer.Ordinal);
            foreach ((string messageType, string subscriberService) in pairs)
            {
                if (!map.TryGetValue(messageType, out List<string>? list))
                {
                    list = [];
                    map[messageType] = list;
                }

                list.Add(subscriberService);
            }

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
