using System.Collections.Concurrent;
using System.Globalization;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Protocol;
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
/// Publishes without a matching subscriber go to the configured alternate endpoint, if any.
/// </summary>
public sealed partial class MulticastPublishEndpoint
{
    private const int MaxTrackedMissingSubscribers = 1_024;
    private static readonly TimeSpan MissingSubscriberWarningCooldown = TimeSpan.FromMinutes(1);

    private readonly IDialogPoolStore _dialogPoolStore;
    private readonly IServiceBrokerTransport _transport;
    private readonly ISubscriptionRegistry _subscriptionRegistry;
    private readonly IDialogPool _dialogPool;
    private readonly SqlServerTransportOptions _options;
    private readonly IMessageSerializer _serializer;
    private readonly ILogger<MulticastPublishEndpoint>? _logger;
    private readonly TimeProvider _timeProvider;
    private readonly ConcurrentDictionary<string, long> _missingSubscriberLastWarnTimestamp = new(StringComparer.OrdinalIgnoreCase);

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
        IMessageSerializer serializer,
        ILogger<MulticastPublishEndpoint>? logger = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(dialogPoolStore);
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(subscriptionRegistry);
        ArgumentNullException.ThrowIfNull(dialogPool);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(serializer);

        _dialogPoolStore = dialogPoolStore;
        _transport = transport;
        _subscriptionRegistry = subscriptionRegistry;
        _dialogPool = dialogPool;
        _options = options.Value;
        _serializer = serializer;
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>Gets the cumulative number of SQL multicast/send statements executed across publishes.</summary>
    public long MulticastSqlSendCount => Volatile.Read(ref _multicastSqlSendCount);

    /// <summary>Gets the cumulative number of publishes that matched 0 subscribers and had no alternate endpoint (<c>FR-025</c>).</summary>
    public long UnsubscribedPublishCount => Volatile.Read(ref _unsubscribedPublishCount);

    /// <summary>Gets the cumulative number of broken multicast handle recoveries performed (<c>FR-027</c>).</summary>
    public long BrokenMulticastRecoveryCount => Volatile.Read(ref _brokenMulticastRecoveryCount);

    /// <summary>
    /// Publishes <paramref name="envelopeUtf8Bytes"/> on an existing <paramref name="transaction"/> to all unique subscribers
    /// whose bindings match, or to the configured alternate endpoint when none does. Routing key and headers are read
    /// from the envelope, which is deserialized only when a filtered binding or an alternate endpoint needs it.
    /// </summary>
    /// <param name="model">The current topology model.</param>
    /// <param name="transaction">The active broker transaction context.</param>
    /// <param name="messageTypes">The polymorphic logical message type URNs, most specific first.</param>
    /// <param name="envelopeUtf8Bytes">The serialized canonical JSON envelope bytes.</param>
    /// <param name="partitionKey">Optional ordering/partition key.</param>
    /// <param name="parsedEnvelope">Optional already deserialized form of <paramref name="envelopeUtf8Bytes"/>.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    /// <returns>The dispatch outcome.</returns>
    public async Task<PublishDispatchResult> PublishOnTransactionAsync(
        ITopologyModel model,
        IBrokerTransactionContext transaction,
        IReadOnlyList<string> messageTypes,
        ReadOnlyMemory<byte> envelopeUtf8Bytes,
        string? partitionKey = null,
        MessageEnvelope? parsedEnvelope = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(model);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(messageTypes);

        IReadOnlyList<string> subscribers = await ResolveSubscribersAsync(
            model,
            transaction,
            messageTypes,
            GetRoutingContext,
            cancellationToken).ConfigureAwait(false);

        if (subscribers.Count == 0)
        {
            return await HandleUnroutedAsync(model, transaction, messageTypes, GetEnvelope, partitionKey, cancellationToken)
                .ConfigureAwait(false);
        }

        int deliveredCount = await SendToSubscribersAsync(model, transaction, subscribers, envelopeUtf8Bytes, partitionKey, cancellationToken)
            .ConfigureAwait(false);
        return new PublishDispatchResult(deliveredCount, RoutedToAlternate: false);

        MessageEnvelope GetEnvelope() => parsedEnvelope ??= _serializer.DeserializeEnvelope(envelopeUtf8Bytes);

        MessageRoutingContext GetRoutingContext()
        {
            MessageEnvelope envelope = GetEnvelope();
            return new MessageRoutingContext(
                SubscriptionRouteMatcher.ResolveEffectiveRoutingKey(explicitRoutingKey: null, envelope),
                envelope.Headers);
        }
    }

    /// <summary>
    /// Resolves subscribers (or the configured alternate endpoint) for <paramref name="messageTypes"/> and appends
    /// a multicast-eligible publish (or alternate send) to <paramref name="builder"/> for canonical lock ordering.
    /// </summary>
    internal async Task PlanPublishOnTransactionAsync(
        ITopologyModel model,
        IBrokerTransactionContext transaction,
        CanonicalSendBatchBuilder builder,
        IReadOnlyList<string> messageTypes,
        ReadOnlyMemory<byte> envelopeUtf8Bytes,
        string? partitionKey = null,
        MessageEnvelope? parsedEnvelope = null,
        ReceivedBrokerMessage? ownerMessage = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(model);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(messageTypes);

        IReadOnlyList<string> subscribers = await ResolveSubscribersAsync(
            model,
            transaction,
            messageTypes,
            GetRoutingContext,
            cancellationToken).ConfigureAwait(false);

        if (subscribers.Count == 0)
        {
            PlanUnrouted(model, builder, messageTypes, GetEnvelope, partitionKey, ownerMessage);
            return;
        }

        var targets = new (string TargetServiceUri, int SlotIndex)[subscribers.Count];
        for (int i = 0; i < subscribers.Count; i++)
        {
            string targetServiceUri = subscribers[i];
            int slotIndex = builder.SelectSlot(_dialogPool, targetServiceUri, partitionKey);
            targets[i] = (targetServiceUri, slotIndex);
        }

        builder.AddMulticastPublish(
            targets,
            model.EnvelopeMessageTypeUri,
            envelopeUtf8Bytes,
            onSent: () => Interlocked.Increment(ref _multicastSqlSendCount),
            ownerMessage: ownerMessage,
            skipIfEndpointNotFound: true,
            onSkippedMissingEndpoint: LogMissingSubscriberRateLimited);

        MessageEnvelope GetEnvelope() => parsedEnvelope ??= _serializer.DeserializeEnvelope(envelopeUtf8Bytes);

        MessageRoutingContext GetRoutingContext()
        {
            MessageEnvelope envelope = GetEnvelope();
            return new MessageRoutingContext(
                SubscriptionRouteMatcher.ResolveEffectiveRoutingKey(explicitRoutingKey: null, envelope),
                envelope.Headers);
        }
    }

    /// <summary>
    /// Acquires and pre-locks all distinct dialog handles referenced by <paramref name="steps"/> in ascending
    /// <see cref="System.Data.SqlTypes.SqlGuid"/> conversation-handle order before the first <c>SEND</c>.
    /// Slot acquisitions run in deterministic <c>(TargetServiceUri, SlotIndex)</c> order to avoid
    /// <c>[sb].[DialogPool]</c> deadlocks during cold-slot fallback.
    /// </summary>
    internal async Task LockDialogsAsync(
        ITopologyModel model,
        IBrokerTransactionContext transaction,
        IReadOnlyList<CanonicalExecutionStep> steps,
        Action<ReceivedBrokerMessage?>? onExecutingOwner,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(model);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(steps);

        if (steps.Count == 0)
        {
            return;
        }

        int chunkSize = Math.Clamp(
            _options.MaxMulticastBatchSize,
            ServiceBrokerServiceDefaults.MinMulticastBatchSize,
            ServiceBrokerServiceDefaults.MaxMulticastBatchSize);

        // A single send or a single unchunked multicast SEND already locks in SQL Server's native SqlGuid order.
        if (steps.Count == 1 && steps[0].Targets.Length <= chunkSize)
        {
            return;
        }

        var distinctByKey = new Dictionary<DialogLockKey, DialogLockEntry>();
        for (int s = 0; s < steps.Count; s++)
        {
            CanonicalExecutionStep step = steps[s];
            for (int t = 0; t < step.Targets.Length; t++)
            {
                CanonicalDialogSend send = step.Targets[t];
                var key = new DialogLockKey(send.TargetServiceUri, send.SlotIndex);
                if (!distinctByKey.TryGetValue(key, out DialogLockEntry existing))
                {
                    distinctByKey[key] = new DialogLockEntry(
                        send.TargetServiceUri,
                        send.SlotIndex,
                        send.ContractUri,
                        send.OwnerMessage ?? step.OwnerMessage,
                        send.SkipIfEndpointNotFound,
                        send.OnSkippedMissingEndpoint,
                        send.FallbackTargetServiceUri,
                        send.OnFallbackUsed);
                }
                else
                {
                    string? contractUri = existing.ContractUri ?? send.ContractUri;
                    bool skipIfMissing = existing.SkipIfEndpointNotFound && send.SkipIfEndpointNotFound;
                    string? fallbackUri = existing.FallbackTargetServiceUri ?? send.FallbackTargetServiceUri;
                    Action<EndpointNotFoundException>? onFallback = existing.OnFallbackUsed ?? send.OnFallbackUsed;
                    distinctByKey[key] = existing with
                    {
                        ContractUri = contractUri,
                        SkipIfEndpointNotFound = skipIfMissing,
                        FallbackTargetServiceUri = fallbackUri,
                        OnFallbackUsed = onFallback,
                    };
                }
            }
        }

        if (distinctByKey.Count < 2)
        {
            return;
        }

        DialogLockEntry[] orderedEntries = [.. distinctByKey.Values];
        Array.Sort(orderedEntries, static (left, right) =>
        {
            int targetComparison = StringComparer.OrdinalIgnoreCase.Compare(left.TargetServiceUri, right.TargetServiceUri);
            return targetComparison != 0 ? targetComparison : left.SlotIndex.CompareTo(right.SlotIndex);
        });

        var handles = new List<Guid>(orderedEntries.Length);
        for (int i = 0; i < orderedEntries.Length; i++)
        {
            DialogLockEntry entry = orderedEntries[i];
            onExecutingOwner?.Invoke(entry.OwnerMessage);
            try
            {
                CachedDialogSlot slot = await _dialogPool
                    .AcquireSlotForTransactionAsync(
                        model,
                        transaction,
                        entry.TargetServiceUri,
                        entry.SlotIndex,
                        contractUri: entry.ContractUri,
                        cancellationToken: cancellationToken)
                    .ConfigureAwait(false);
                handles.Add(slot.ConversationHandle);
            }
            catch (EndpointNotFoundException ex) when (entry.FallbackTargetServiceUri is { } fallbackUri)
            {
                entry.OnFallbackUsed?.Invoke(ex);
                CachedDialogSlot fallbackSlot = await _dialogPool
                    .AcquireSlotForTransactionAsync(
                        model,
                        transaction,
                        fallbackUri,
                        entry.SlotIndex,
                        contractUri: entry.ContractUri,
                        cancellationToken: cancellationToken)
                    .ConfigureAwait(false);
                handles.Add(fallbackSlot.ConversationHandle);
            }
            catch (EndpointNotFoundException ex) when (entry.SkipIfEndpointNotFound)
            {
                entry.OnSkippedMissingEndpoint?.Invoke(ex);
            }
        }

        onExecutingOwner?.Invoke(null);
        if (handles.Count >= 2)
        {
            await _transport.LockConversationsAsync(transaction, handles, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Executes a pre-resolved multicast slice using native SQL Server
    /// <c>SEND ON CONVERSATION (@h0, @h1, ...)</c> chunking and transparent broken-handle recovery.
    /// </summary>
    internal async Task SendPlannedMulticastAsync(
        ITopologyModel model,
        IBrokerTransactionContext transaction,
        IReadOnlyList<CanonicalDialogSend> targets,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(model);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(targets);

        if (targets.Count == 0)
        {
            return;
        }

        string messageTypeUri = targets[0].MessageTypeUri;
        ReadOnlyMemory<byte> payload = targets[0].PayloadBytes;
        int chunkSize = Math.Clamp(
            _options.MaxMulticastBatchSize,
            ServiceBrokerServiceDefaults.MinMulticastBatchSize,
            ServiceBrokerServiceDefaults.MaxMulticastBatchSize);

        for (int offset = 0; offset < targets.Count; offset += chunkSize)
        {
            int count = Math.Min(chunkSize, targets.Count - offset);
            var chunkTargets = new List<TargetSlot>(count);
            var handles = new List<Guid>(count);

            for (int i = 0; i < count; i++)
            {
                CanonicalDialogSend item = targets[offset + i];
                try
                {
                    CachedDialogSlot slot = await _dialogPool
                        .AcquireSlotForTransactionAsync(model, transaction, item.TargetServiceUri, item.SlotIndex, cancellationToken: cancellationToken)
                        .ConfigureAwait(false);
                    chunkTargets.Add(new TargetSlot(item.TargetServiceUri, item.SlotIndex, slot));
                    handles.Add(slot.ConversationHandle);
                }
                catch (EndpointNotFoundException ex) when (item.SkipIfEndpointNotFound)
                {
                    item.OnSkippedMissingEndpoint?.Invoke(ex);
                }
            }

            if (handles.Count == 0)
            {
                continue;
            }

            await SendMulticastChunkWithRecoveryAsync(
                model,
                transaction,
                chunkTargets,
                handles,
                messageTypeUri,
                payload,
                cancellationToken).ConfigureAwait(false);
        }
    }

    private Task<IReadOnlyList<string>> ResolveSubscribersAsync(
        ITopologyModel model,
        IBrokerTransactionContext transaction,
        IReadOnlyList<string> messageTypes,
        Func<MessageRoutingContext> getRoutingContext,
        CancellationToken cancellationToken) =>
        _subscriptionRegistry is ITransactionAwareSubscriptionRegistry txAware
            ? txAware.ResolveSubscriberServicesAsync(model.SchemaName, messageTypes, getRoutingContext, transaction, cancellationToken)
            : _subscriptionRegistry.ResolveSubscriberServicesAsync(model.SchemaName, messageTypes, getRoutingContext, cancellationToken);

    private void PlanUnrouted(
        ITopologyModel model,
        CanonicalSendBatchBuilder builder,
        IReadOnlyList<string> messageTypes,
        Func<MessageEnvelope> getEnvelope,
        string? partitionKey,
        ReceivedBrokerMessage? ownerMessage)
    {
        string primaryType = messageTypes.Count > 0 ? messageTypes[0] : ServiceBrokerServiceDefaults.UnknownMessageType;
        if (ResolveAlternateEndpoint(messageTypes) is { } alternateEndpoint
            && TryPrepareAlternateEnvelope(model, alternateEndpoint, primaryType, getEnvelope(), out string targetServiceUri, out ReadOnlyMemory<byte> alternateBytes, out Guid messageId))
        {
            int slotIndex = builder.SelectSlot(_dialogPool, targetServiceUri, partitionKey);
            builder.AddSend(targetServiceUri, slotIndex, model.EnvelopeMessageTypeUri, alternateBytes, ownerMessage: ownerMessage);
            builder.AddPostCommitCallback(() =>
            {
                ServiceBrokerMetrics.RecordPublishAlternateRouted(alternateEndpoint, primaryType);
                if (_logger is not null)
                {
                    LogPublishRoutedToAlternate(_logger, messageId, primaryType, alternateEndpoint);
                }
            });
            return;
        }

        builder.AddPostCommitCallback(() =>
        {
            Interlocked.Increment(ref _unsubscribedPublishCount);
            ServiceBrokerMetrics.RecordPublishUnsubscribed(primaryType);
            if (_logger is not null)
            {
                LogUnsubscribedPublish(_logger, primaryType);
            }
        });
    }

    private bool TryPrepareAlternateEnvelope(
        ITopologyModel model,
        string alternateEndpoint,
        string messageType,
        MessageEnvelope envelope,
        out string targetServiceUri,
        out ReadOnlyMemory<byte> alternateBytes,
        out Guid messageId)
    {
        targetServiceUri = string.Empty;
        alternateBytes = ReadOnlyMemory<byte>.Empty;
        messageId = envelope.MessageId;

        if (!AlternateRoutingHops.TryAdvance(envelope.Headers, _options.MaxAlternateRoutingHops, out int nextHopCount))
        {
            if (_logger is not null)
            {
                LogAlternateRoutingLoopPrevented(_logger, envelope.MessageId, messageType, alternateEndpoint, _options.MaxAlternateRoutingHops);
            }

            return false;
        }

        targetServiceUri = TopologyModel.FormatEndpointServiceUri(model.ServicePrefix, alternateEndpoint);
        try
        {
            alternateBytes = _serializer.SerializeEnvelope(envelope with
            {
                DestinationService = targetServiceUri,
                Headers = new Dictionary<string, string>(envelope.Headers, StringComparer.OrdinalIgnoreCase)
                {
                    [ServiceBrokerHeaders.AlternateReason] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers,
                    [ServiceBrokerHeaders.AlternateEndpoint] = alternateEndpoint,
                    [ServiceBrokerHeaders.AlternateHops] = nextHopCount.ToString(CultureInfo.InvariantCulture),
                },
            });
            return true;
        }
        catch (Exception ex) when (
            ex is MessageTooLargeException or MessageSerializationException
            && DefaultMessageTypeNameFormatter.IsFaultEnvelope(envelope))
        {
            // A fault is published while dead-lettering its message. Nothing was sent yet, so dead-lettering can go on.
            if (_logger is not null)
            {
                LogFaultNotRoutedToAlternate(_logger, envelope.MessageId, messageType, alternateEndpoint, ex);
            }

            return false;
        }
    }

    private async Task<int> SendToSubscribersAsync(
        ITopologyModel model,
        IBrokerTransactionContext transaction,
        IReadOnlyList<string> subscribers,
        ReadOnlyMemory<byte> envelopeUtf8Bytes,
        string? partitionKey,
        CancellationToken cancellationToken)
    {
        int chunkSize = Math.Clamp(
            _options.MaxMulticastBatchSize,
            ServiceBrokerServiceDefaults.MinMulticastBatchSize,
            ServiceBrokerServiceDefaults.MaxMulticastBatchSize);

        var resolvedTargets = new (string TargetServiceUri, int SlotIndex)[subscribers.Count];
        for (int i = 0; i < subscribers.Count; i++)
        {
            string targetServiceUri = subscribers[i];
            resolvedTargets[i] = (targetServiceUri, _dialogPool.SelectSlot(partitionKey, targetServiceUri));
        }

        if (resolvedTargets.Length > 1)
        {
            Array.Sort(resolvedTargets, static (left, right) =>
            {
                int targetComparison = StringComparer.OrdinalIgnoreCase.Compare(left.TargetServiceUri, right.TargetServiceUri);
                return targetComparison != 0 ? targetComparison : left.SlotIndex.CompareTo(right.SlotIndex);
            });
        }

        var allTargets = new List<TargetSlot>(resolvedTargets.Length);
        var allHandles = new List<Guid>(resolvedTargets.Length);
        for (int i = 0; i < resolvedTargets.Length; i++)
        {
            (string targetServiceUri, int slotIndex) = resolvedTargets[i];
            try
            {
                CachedDialogSlot slot = await _dialogPool
                    .AcquireSlotForTransactionAsync(model, transaction, targetServiceUri, slotIndex, cancellationToken: cancellationToken)
                    .ConfigureAwait(false);
                allTargets.Add(new TargetSlot(targetServiceUri, slotIndex, slot));
                allHandles.Add(slot.ConversationHandle);
            }
            catch (EndpointNotFoundException ex)
            {
                LogMissingSubscriberRateLimited(targetServiceUri, ex);
            }
        }

        if (allTargets.Count == 0)
        {
            return 0;
        }

        // Multi-chunk publishes issue multiple multicast SENDs; pre-lock all handles in ascending SqlGuid order first
        // so a later chunk cannot acquire a smaller handle after an earlier chunk locked a larger handle.
        if (allTargets.Count > chunkSize)
        {
            await _transport.LockConversationsAsync(transaction, allHandles, cancellationToken).ConfigureAwait(false);
        }

        int deliveredCount = 0;
        for (int offset = 0; offset < allTargets.Count; offset += chunkSize)
        {
            int count = Math.Min(chunkSize, allTargets.Count - offset);
            List<TargetSlot> chunkTargets = count == allTargets.Count ? allTargets : allTargets.GetRange(offset, count);
            List<Guid> chunkHandles = count == allHandles.Count ? allHandles : allHandles.GetRange(offset, count);

            await SendMulticastChunkWithRecoveryAsync(
                model,
                transaction,
                chunkTargets,
                chunkHandles,
                model.EnvelopeMessageTypeUri,
                envelopeUtf8Bytes,
                cancellationToken).ConfigureAwait(false);
            deliveredCount += chunkHandles.Count;
        }

        return deliveredCount;
    }

    private async Task SendMulticastChunkWithRecoveryAsync(
        ITopologyModel model,
        IBrokerTransactionContext transaction,
        List<TargetSlot> targets,
        List<Guid> handles,
        string messageTypeUri,
        ReadOnlyMemory<byte> envelopeUtf8Bytes,
        CancellationToken cancellationToken)
    {
        try
        {
            await _transport.SendMulticastAsync(
                transaction,
                handles,
                messageTypeUri,
                envelopeUtf8Bytes,
                cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))
        {
            await RecoverBrokenHandlesAsync(model, transaction, targets, handles, cancellationToken).ConfigureAwait(false);
            Interlocked.Increment(ref _brokenMulticastRecoveryCount);

            if (handles.Count == 0)
            {
                return;
            }

            await _transport.SendMulticastAsync(
                transaction,
                handles,
                messageTypeUri,
                envelopeUtf8Bytes,
                cancellationToken).ConfigureAwait(false);
        }

        Interlocked.Increment(ref _multicastSqlSendCount);
        for (int i = 0; i < targets.Count; i++)
        {
            targets[i].Slot.IncrementMessageCount();
        }
    }

    private async Task<PublishDispatchResult> HandleUnroutedAsync(
        ITopologyModel model,
        IBrokerTransactionContext transaction,
        IReadOnlyList<string> messageTypes,
        Func<MessageEnvelope> getEnvelope,
        string? partitionKey,
        CancellationToken cancellationToken)
    {
        string primaryType = messageTypes.Count > 0 ? messageTypes[0] : ServiceBrokerServiceDefaults.UnknownMessageType;
        if (ResolveAlternateEndpoint(messageTypes) is { } alternateEndpoint
            && await TrySendToAlternateEndpointAsync(
                model, transaction, alternateEndpoint, primaryType, getEnvelope(), partitionKey, cancellationToken).ConfigureAwait(false))
        {
            return new PublishDispatchResult(0, RoutedToAlternate: true, alternateEndpoint);
        }

        Interlocked.Increment(ref _unsubscribedPublishCount);
        ServiceBrokerMetrics.RecordPublishUnsubscribed(primaryType);
        if (_logger is not null)
        {
            LogUnsubscribedPublish(_logger, primaryType);
        }

        return new PublishDispatchResult(0, RoutedToAlternate: false);
    }

    private string? ResolveAlternateEndpoint(IReadOnlyList<string> messageTypes)
    {
        foreach (string messageType in messageTypes)
        {
            if (_options.AlternateEndpointsByMessageType.TryGetValue(messageType, out string? alternateEndpoint))
            {
                return alternateEndpoint;
            }
        }

        return string.IsNullOrWhiteSpace(_options.AlternateEndpoint) ? null : _options.AlternateEndpoint;
    }

    private async Task<bool> TrySendToAlternateEndpointAsync(
        ITopologyModel model,
        IBrokerTransactionContext transaction,
        string alternateEndpoint,
        string messageType,
        MessageEnvelope envelope,
        string? partitionKey,
        CancellationToken cancellationToken)
    {
        if (!TryPrepareAlternateEnvelope(model, alternateEndpoint, messageType, envelope, out string targetServiceUri, out ReadOnlyMemory<byte> alternateBytes, out Guid messageId))
        {
            return false;
        }

        await _dialogPool.SendWithRecoveryAsync(
            model,
            transaction,
            targetServiceUri,
            _dialogPool.SelectSlot(partitionKey, targetServiceUri),
            model.EnvelopeMessageTypeUri,
            alternateBytes,
            cancellationToken: cancellationToken).ConfigureAwait(false);

        ServiceBrokerMetrics.RecordPublishAlternateRouted(alternateEndpoint, messageType);
        if (_logger is not null)
        {
            LogPublishRoutedToAlternate(_logger, messageId, messageType, alternateEndpoint);
        }

        return true;
    }

    private async Task RecoverBrokenHandlesAsync(
        ITopologyModel model,
        IBrokerTransactionContext transaction,
        List<TargetSlot> targets,
        List<Guid> handles,
        CancellationToken cancellationToken)
    {
        // Probe which handle(s) in the chunk are invalid/closed/errored and refresh ONLY broken slots autonomously (ADR-007)
        IReadOnlySet<Guid> healthyHandles = await _dialogPoolStore
            .GetHealthyConversationHandlesAsync(handles, cancellationToken)
            .ConfigureAwait(false);

        int refreshedCount = 0;
        var removedIndices = new List<int>();
        for (int i = 0; i < handles.Count; i++)
        {
            if (!healthyHandles.Contains(handles[i]))
            {
                if (!await TryReplaceSlotAsync(model, transaction, targets, handles, i, cancellationToken).ConfigureAwait(false))
                {
                    removedIndices.Add(i);
                }

                refreshedCount++;
            }
        }

        // If probe returned all healthy (e.g., race or permission denied on DMV), refresh all handles in chunk defensively
        if (refreshedCount == 0)
        {
            for (int i = 0; i < handles.Count; i++)
            {
                if (!await TryReplaceSlotAsync(model, transaction, targets, handles, i, cancellationToken).ConfigureAwait(false))
                {
                    removedIndices.Add(i);
                }
            }
        }

        for (int i = removedIndices.Count - 1; i >= 0; i--)
        {
            int removeAt = removedIndices[i];
            targets.RemoveAt(removeAt);
            handles.RemoveAt(removeAt);
        }
    }

    private async Task<bool> TryReplaceSlotAsync(
        ITopologyModel model,
        IBrokerTransactionContext transaction,
        List<TargetSlot> targets,
        List<Guid> handles,
        int index,
        CancellationToken cancellationToken)
    {
        try
        {
            CachedDialogSlot replacement = await _dialogPool
                .RecoverBrokenSlotForTransactionAsync(model, transaction, targets[index].ServiceUri, targets[index].SlotIndex, handles[index], cancellationToken: cancellationToken)
                .ConfigureAwait(false);
            targets[index] = targets[index] with { Slot = replacement };
            handles[index] = replacement.ConversationHandle;
            return true;
        }
        catch (EndpointNotFoundException ex)
        {
            LogMissingSubscriberRateLimited(targets[index].ServiceUri, ex);
            return false;
        }
    }

    private void LogMissingSubscriberRateLimited(string targetServiceUri, EndpointNotFoundException ex)
    {
        if (_logger is null || !_logger.IsEnabled(LogLevel.Warning))
        {
            return;
        }

        long nowTs = _timeProvider.GetTimestamp();
        if (_missingSubscriberLastWarnTimestamp.Count > MaxTrackedMissingSubscribers)
        {
            _missingSubscriberLastWarnTimestamp.Clear();
        }

        while (true)
        {
            if (_missingSubscriberLastWarnTimestamp.TryGetValue(targetServiceUri, out long lastTs))
            {
                if (_timeProvider.GetElapsedTime(lastTs, nowTs) < MissingSubscriberWarningCooldown)
                {
                    return;
                }

                if (_missingSubscriberLastWarnTimestamp.TryUpdate(targetServiceUri, nowTs, lastTs))
                {
                    break;
                }
            }
            else if (_missingSubscriberLastWarnTimestamp.TryAdd(targetServiceUri, nowTs))
            {
                break;
            }
        }

        LogSubscriberEndpointNotFound(_logger, ex.EndpointName, targetServiceUri);
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.UnsubscribedPublish,
        Level = LogLevel.Debug,
        Message = "Published event of type '{MessageType}' matched 0 subscribers; completing cleanly without SQL SEND.")]
    private static partial void LogUnsubscribedPublish(ILogger logger, string messageType);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.PublishRoutedToAlternate,
        EventName = "PublishRoutedToAlternate",
        Level = LogLevel.Information,
        Message = "Event {MessageId} of type '{MessageType}' matched 0 subscribers and was routed to alternate endpoint '{AlternateEndpoint}'.")]
    private static partial void LogPublishRoutedToAlternate(ILogger logger, Guid messageId, string messageType, string alternateEndpoint);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.AlternateRoutingLoopPrevented,
        EventName = "AlternateRoutingLoopPrevented",
        Level = LogLevel.Warning,
        Message = "Event {MessageId} of type '{MessageType}' reached the maximum alternate routing hop limit ({MaxHops}) and matched 0 subscribers again; not routing it to '{AlternateEndpoint}'.")]
    private static partial void LogAlternateRoutingLoopPrevented(ILogger logger, Guid messageId, string messageType, string alternateEndpoint, int maxHops);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.FaultNotRoutedToAlternate,
        EventName = "FaultNotRoutedToAlternate",
        Level = LogLevel.Warning,
        Message = "Fault event {MessageId} of type '{MessageType}' matched 0 subscribers and is too large, or has too many headers, for alternate endpoint '{AlternateEndpoint}'; dropping the fault event.")]
    private static partial void LogFaultNotRoutedToAlternate(ILogger logger, Guid messageId, string messageType, string alternateEndpoint, Exception exception);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.PublishSubscriberEndpointNotFound,
        EventName = "PublishSubscriberEndpointNotFound",
        Level = LogLevel.Warning,
        Message = "Skipped missing subscriber endpoint '{EndpointName}' ('{ServiceUri}') during publish fan-out; subscription row retained. (Rate-limited to 1 warning/min per subscriber.)")]
    private static partial void LogSubscriberEndpointNotFound(ILogger logger, string endpointName, string serviceUri);

    private readonly record struct TargetSlot(string ServiceUri, int SlotIndex, CachedDialogSlot Slot);

    private readonly record struct DialogLockKey(string TargetServiceUri, int SlotIndex) : IEquatable<DialogLockKey>
    {
        public bool Equals(DialogLockKey other) =>
            SlotIndex == other.SlotIndex
            && string.Equals(TargetServiceUri, other.TargetServiceUri, StringComparison.OrdinalIgnoreCase);

        public override int GetHashCode() =>
            HashCode.Combine(StringComparer.OrdinalIgnoreCase.GetHashCode(TargetServiceUri), SlotIndex);
    }

    private readonly record struct DialogLockEntry(
        string TargetServiceUri,
        int SlotIndex,
        string? ContractUri,
        ReceivedBrokerMessage? OwnerMessage,
        bool SkipIfEndpointNotFound = false,
        Action<EndpointNotFoundException>? OnSkippedMissingEndpoint = null,
        string? FallbackTargetServiceUri = null,
        Action<EndpointNotFoundException>? OnFallbackUsed = null);
}
