using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Executes 1-to-many Publish/Subscribe fan-out using <see cref="ISubscriptionRegistry"/>, per-subscriber 1-to-1
/// <see cref="IDialogPool"/> handles, and SQL Server native multi-handle multicast <c>SEND ON CONVERSATION (@h0, @h1, ...)</c>
/// with transparent broken-handle refresh and retry (<c>FR-025</c>, <c>FR-027</c>, <c>FR-028</c>, <c>ADR-007</c>).
/// </summary>
public sealed partial class MulticastPublishEndpoint
{
    private readonly IDialogPoolStore _dialogPoolStore;
    private readonly IServiceBrokerTransport _transport;
    private readonly ISubscriptionRegistry _subscriptionRegistry;
    private readonly IDialogPool _dialogPool;
    private readonly SqlServerTransportOptions _options;
    private readonly ILogger<MulticastPublishEndpoint>? _logger;

    private long _multicastSqlSendCount;
    private long _unsubscribedPublishCount;
    private long _brokenMulticastRecoveryCount;

    /// <summary>
    /// Initializes a new instance of the <see cref="MulticastPublishEndpoint"/> class.
    /// </summary>
    public MulticastPublishEndpoint(
        IDialogPoolStore dialogPoolStore,
        IServiceBrokerTransport transport,
        ISubscriptionRegistry subscriptionRegistry,
        IDialogPool dialogPool,
        IOptions<SqlServerTransportOptions> options,
        ILogger<MulticastPublishEndpoint>? logger = null)
    {
        ArgumentNullException.ThrowIfNull(dialogPoolStore);
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(subscriptionRegistry);
        ArgumentNullException.ThrowIfNull(dialogPool);
        ArgumentNullException.ThrowIfNull(options);

        _dialogPoolStore = dialogPoolStore;
        _transport = transport;
        _subscriptionRegistry = subscriptionRegistry;
        _dialogPool = dialogPool;
        _options = options.Value;
        _logger = logger;
    }

    /// <summary>Gets the cumulative number of SQL multicast/send statements executed across publishes.</summary>
    public long MulticastSqlSendCount => Volatile.Read(ref _multicastSqlSendCount);

    /// <summary>Gets the cumulative number of publishes that matched 0 subscribers (<c>FR-025</c>).</summary>
    public long UnsubscribedPublishCount => Volatile.Read(ref _unsubscribedPublishCount);

    /// <summary>Gets the cumulative number of broken multicast handle recoveries performed (<c>FR-027</c>).</summary>
    public long BrokenMulticastRecoveryCount => Volatile.Read(ref _brokenMulticastRecoveryCount);

    /// <summary>
    /// Publishes <paramref name="envelopeUtf8Bytes"/> on an existing <paramref name="transaction"/> to all unique subscribers
    /// matching <paramref name="messageTypes"/> using chunked native SQL multicast <c>SEND</c>.
    /// </summary>
    /// <returns>The number of unique subscriber endpoints delivered to (0 if unsubscribed).</returns>
    public async Task<int> PublishOnTransactionAsync(
        ITopologyModel model,
        IBrokerTransactionContext transaction,
        IReadOnlyList<string> messageTypes,
        ReadOnlyMemory<byte> envelopeUtf8Bytes,
        string? partitionKey = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(model);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(messageTypes);

        IReadOnlyList<string> subscribers = await _subscriptionRegistry
            .ResolveSubscriberServicesAsync(model.SchemaName, messageTypes, cancellationToken)
            .ConfigureAwait(false);

        if (subscribers.Count == 0)
        {
            Interlocked.Increment(ref _unsubscribedPublishCount);
            string primaryType = messageTypes.Count > 0 ? messageTypes[0] : ServiceBrokerServiceDefaults.UnknownMessageType;
            ServiceBrokerMetrics.RecordPublishUnsubscribed(primaryType);
            if (_logger is not null)
            {
                LogUnsubscribedPublish(_logger, primaryType);
            }

            return 0;
        }

        int chunkSize = Math.Clamp(
            _options.MaxMulticastBatchSize,
            ServiceBrokerServiceDefaults.MinMulticastBatchSize,
            ServiceBrokerServiceDefaults.MaxMulticastBatchSize);

        for (int offset = 0; offset < subscribers.Count; offset += chunkSize)
        {
            int count = Math.Min(chunkSize, subscribers.Count - offset);
            var targets = new TargetSlot[count];
            var handles = new Guid[count];

            for (int i = 0; i < count; i++)
            {
                string targetServiceUri = subscribers[offset + i];
                int slotIndex = _dialogPool.SelectSlot(partitionKey, targetServiceUri);
                CachedDialogSlot slot = await _dialogPool
                    .AcquireSlotAsync(model, targetServiceUri, slotIndex, cancellationToken: cancellationToken)
                    .ConfigureAwait(false);
                targets[i] = new TargetSlot(targetServiceUri, slotIndex, slot);
                handles[i] = slot.ConversationHandle;
            }

            try
            {
                await _transport.SendMulticastAsync(
                    transaction,
                    handles,
                    model.EnvelopeMessageTypeUri,
                    envelopeUtf8Bytes,
                    cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))
            {
                await RecoverBrokenHandlesAsync(model, targets, handles, cancellationToken).ConfigureAwait(false);
                Interlocked.Increment(ref _brokenMulticastRecoveryCount);

                await _transport.SendMulticastAsync(
                    transaction,
                    handles,
                    model.EnvelopeMessageTypeUri,
                    envelopeUtf8Bytes,
                    cancellationToken).ConfigureAwait(false);
            }

            Interlocked.Increment(ref _multicastSqlSendCount);
            for (int i = 0; i < count; i++)
            {
                targets[i].Slot.IncrementMessageCount();
            }
        }

        return subscribers.Count;
    }

    private async Task RecoverBrokenHandlesAsync(
        ITopologyModel model,
        TargetSlot[] targets,
        Guid[] handles,
        CancellationToken cancellationToken)
    {
        // Probe which handle(s) in the chunk are invalid/closed/errored and refresh ONLY broken slots autonomously (ADR-007)
        IReadOnlySet<Guid> healthyHandles = await _dialogPoolStore
            .GetHealthyConversationHandlesAsync(handles, cancellationToken)
            .ConfigureAwait(false);

        int refreshedCount = 0;
        for (int i = 0; i < handles.Length; i++)
        {
            if (!healthyHandles.Contains(handles[i]))
            {
                await ReplaceSlotAsync(model, targets, handles, i, cancellationToken).ConfigureAwait(false);
                refreshedCount++;
            }
        }

        // If probe returned all healthy (e.g., race or permission denied on DMV), refresh all handles in chunk defensively
        if (refreshedCount == 0)
        {
            for (int i = 0; i < handles.Length; i++)
            {
                await ReplaceSlotAsync(model, targets, handles, i, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private async Task ReplaceSlotAsync(
        ITopologyModel model,
        TargetSlot[] targets,
        Guid[] handles,
        int index,
        CancellationToken cancellationToken)
    {
        CachedDialogSlot replacement = await _dialogPool
            .RecoverBrokenSlotAsync(model, targets[index].ServiceUri, targets[index].SlotIndex, handles[index], cancellationToken: cancellationToken)
            .ConfigureAwait(false);
        targets[index] = targets[index] with { Slot = replacement };
        handles[index] = replacement.ConversationHandle;
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.UnsubscribedPublish,
        Level = LogLevel.Debug,
        Message = "Published event of type '{MessageType}' matched 0 subscribers; completing cleanly without SQL SEND.")]
    private static partial void LogUnsubscribedPublish(ILogger logger, string messageType);

    private readonly record struct TargetSlot(string ServiceUri, int SlotIndex, CachedDialogSlot Slot);
}
