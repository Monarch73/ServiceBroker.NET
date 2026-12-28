using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Manages the durable <c>[sb].[Subscriptions]</c> registry with TTL-cached polymorphic subscriber lookup,
/// topic and header routing, per-service deduplication, and idempotent startup upserts (<c>FR-026</c>, <c>FR-028</c>, <c>ADR-007</c>).
/// </summary>
public sealed partial class SubscriptionRegistry : ISubscriptionRegistry, ITransactionAwareSubscriptionRegistry, IDisposable
{
    private readonly ISubscriptionStore _store;
    private readonly SqlServerTransportOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger? _logger;
    private readonly SemaphoreSlim _cacheGate = new(1, 1);

    private volatile CachedSnapshot? _snapshot;

    /// <summary>
    /// Initializes a new instance of the <see cref="SubscriptionRegistry"/> class.
    /// </summary>
    public SubscriptionRegistry(
        ISubscriptionStore store,
        IOptions<SqlServerTransportOptions> options,
        TimeProvider? timeProvider = null,
        ILogger<SubscriptionRegistry>? logger = null)
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(options);

        _store = store;
        _options = options.Value;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _logger = logger;
    }

    /// <inheritdoc />
    public void ValidateBindingsForService(
        string subscriberServiceUri,
        IReadOnlyList<SubscriptionBinding> bindings)
    {
        ArgumentNullException.ThrowIfNull(bindings);
        string validServiceUri = SqlIdentifierValidator.ValidateServiceBrokerUri(subscriberServiceUri);
        SubscriptionKeySize.EnsureWithinLimit(bindings, validServiceUri);
    }

    /// <summary>
    /// Replaces the bindings of <paramref name="endpointName"/> for every message type in <paramref name="bindings"/> and
    /// invalidates the local cache immediately (<c>FR-026</c>). Subscriptions of other endpoints and of message types that
    /// are not listed are never deleted automatically (<c>ADR-007</c>).
    /// </summary>
    public async Task UpsertSubscriptionBindingsAsync(
        string schemaName,
        string subscriberServiceUri,
        string endpointName,
        IReadOnlyList<SubscriptionBinding> bindings,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(bindings);
        string validSchema = SqlIdentifierValidator.ValidateSchemaName(schemaName);
        string validServiceUri = SqlIdentifierValidator.ValidateServiceBrokerUri(subscriberServiceUri);
        string validEndpoint = SqlIdentifierValidator.ValidateEndpointName(endpointName);

        SubscriptionBinding[] distinctBindings = [.. bindings.Distinct()];
        if (distinctBindings.Length == 0)
        {
            return;
        }

        DateTime utcNow = _timeProvider.GetUtcNow().UtcDateTime;
        IReadOnlyList<ReplacedBindingCount> replaced = await _store
            .UpsertSubscriptionBindingsAsync(validSchema, validEndpoint, validServiceUri, distinctBindings, utcNow, cancellationToken)
            .ConfigureAwait(false);

        if (_logger is not null)
        {
            foreach (ReplacedBindingCount entry in replaced)
            {
                LogFilteredBindingsReplaced(_logger, validEndpoint, entry.MessageType, entry.RemovedCount);
            }
        }

        InvalidateCache();
    }

    /// <summary>
    /// Resolves all unique subscriber service URIs with a matching binding for any URN in <paramref name="messageTypes"/>,
    /// deduplicated per subscriber service so polymorphic hierarchies never double-deliver to the same endpoint (<c>FR-028</c>, <c>ADR-007</c>).
    /// </summary>
    /// <exception cref="CorruptSubscriptionException">Thrown when a stored binding of one of the message types is unusable.</exception>
    public Task<IReadOnlyList<string>> ResolveSubscriberServicesAsync(
        string schemaName,
        IReadOnlyList<string> messageTypes,
        Func<MessageRoutingContext> getRoutingContext,
        CancellationToken cancellationToken = default) =>
        ResolveSubscriberServicesCoreAsync(schemaName, messageTypes, getRoutingContext, fallbackTransaction: null, cancellationToken);

    /// <inheritdoc />
    Task<IReadOnlyList<string>> ITransactionAwareSubscriptionRegistry.ResolveSubscriberServicesAsync(
        string schemaName,
        IReadOnlyList<string> messageTypes,
        Func<MessageRoutingContext> getRoutingContext,
        IBrokerTransactionContext fallbackTransaction,
        CancellationToken cancellationToken) =>
        ResolveSubscriberServicesCoreAsync(schemaName, messageTypes, getRoutingContext, fallbackTransaction, cancellationToken);

    private async Task<IReadOnlyList<string>> ResolveSubscriberServicesCoreAsync(
        string schemaName,
        IReadOnlyList<string> messageTypes,
        Func<MessageRoutingContext> getRoutingContext,
        IBrokerTransactionContext? fallbackTransaction,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(messageTypes);
        ArgumentNullException.ThrowIfNull(getRoutingContext);
        if (messageTypes.Count == 0)
        {
            return [];
        }

        CachedSnapshot snapshot = await GetOrRefreshSnapshotAsync(schemaName, fallbackTransaction, cancellationToken).ConfigureAwait(false);
        return snapshot.Index.Resolve(messageTypes, getRoutingContext);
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
    /// Permanently removes one binding, or all bindings of a subscriber for a message type, from <c>[sb].[Subscriptions]</c>
    /// and invalidates the local cache (<c>FR-049</c>).
    /// </summary>
    /// <returns><see langword="true"/> if at least one row was deleted; otherwise <see langword="false"/>.</returns>
    public async Task<bool> DeleteSubscriptionAsync(
        string schemaName,
        string messageType,
        string subscriberService,
        string? bindingKey = null,
        CancellationToken cancellationToken = default)
    {
        string validSchema = SqlIdentifierValidator.ValidateSchemaName(schemaName);
        DefaultMessageTypeNameFormatter.ValidateUrn(messageType, requireCanonicalMessageFormat: false);
        string validServiceUri = SqlIdentifierValidator.ValidateServiceBrokerUri(subscriberService);

        bool deleted = await _store
            .DeleteSubscriptionAsync(validSchema, messageType, validServiceUri, bindingKey, cancellationToken)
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

    private async Task<CachedSnapshot> GetOrRefreshSnapshotAsync(
        string schemaName,
        IBrokerTransactionContext? fallbackTransaction,
        CancellationToken cancellationToken)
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

            IReadOnlyList<SubscriptionIndexEntry> entries;
            try
            {
                entries = await _store
                    .LoadSubscriptionIndexAsync(schemaName, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception ex) when (
                fallbackTransaction is not null
                && !cancellationToken.IsCancellationRequested
                && (ex is InvalidOperationException || SqlTransientErrorDetector.IsTransient(ex)))
            {
                if (_logger is not null)
                {
                    LogCallerTransactionFallback(_logger, schemaName, ex);
                }

                entries = await _store
                    .LoadSubscriptionIndexOnTransactionAsync(fallbackTransaction, schemaName, cancellationToken)
                    .ConfigureAwait(false);
            }

            var refreshed = new CachedSnapshot(SubscriptionIndex.Build(entries, ReportCorruptRow), now.Add(_options.SubscriptionCacheTtl));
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

    private void ReportCorruptRow(SubscriptionIndexEntry entry, Exception exception)
    {
        if (_logger is not null)
        {
            LogCorruptSubscriptionRow(_logger, entry.MessageType, entry.SubscriberService, entry.BindingKey, exception);
        }
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.CorruptSubscriptionRow,
        EventName = "CorruptSubscriptionRow",
        Level = LogLevel.Error,
        Message = "Subscription row (MessageType='{MessageType}', SubscriberService='{SubscriberService}', BindingKey='{BindingKey}') has unusable filter columns. Publishing this message type fails until the subscriber registers again or the row is deleted.")]
    private static partial void LogCorruptSubscriptionRow(ILogger logger, string messageType, string subscriberService, string bindingKey, Exception exception);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.FilteredBindingsReplacedByUnfiltered,
        EventName = "FilteredBindingsReplacedByUnfiltered",
        Level = LogLevel.Warning,
        Message = "Endpoint '{EndpointName}' registered '{MessageType}' without filters, which removed {RemovedCount} filtered binding(s); it now receives every event of this type. An instance with an older client may be running.")]
    private static partial void LogFilteredBindingsReplaced(ILogger logger, string endpointName, string messageType, int removedCount);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.SubscriptionRegistryCallerTransactionFallback,
        EventName = "SubscriptionRegistryCallerTransactionFallback",
        Level = LogLevel.Warning,
        Message = "Autonomous second connection was unavailable while refreshing subscription index for schema '{SchemaName}'; fell back to caller transaction and released the shared registration lock after reading.")]
    private static partial void LogCallerTransactionFallback(ILogger logger, string schemaName, Exception exception);

    private sealed record CachedSnapshot(SubscriptionIndex Index, DateTimeOffset ExpiresAtUtc);
}
