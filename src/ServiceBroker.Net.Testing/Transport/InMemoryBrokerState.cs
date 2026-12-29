using System.Collections.Concurrent;
using System.Globalization;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Testing.Transport;

internal sealed class InMemoryBrokerState : IAsyncDisposable
{
    private const string DefaultFaultMessage = "Consumer faulted message.";
    private const string DefaultPoisonMessage = "Delivery exceeded poison rollback threshold and was quarantined.";
    private const string DefaultDiscardFaultMessage = "Delivery was discarded without producing a response.";
    private const int MinDelayedRedeliverySeconds = 1;

    private readonly TestHarnessOptions _options;
    private readonly string _clientInstanceId;
    private readonly InMemorySizeValidator _sizeValidator;
    private readonly InMemoryEnvelopeCodec _codec;
    private readonly IInMemoryBrokerObserver _observer;
    private readonly TimeProvider _timeProvider;
    private readonly InMemoryDelayedRedeliveryScheduler _delayedScheduler;
    private readonly InMemoryMessageScheduler _messageScheduler;
    private readonly InMemoryRecurringScheduler _recurringScheduler;
    private readonly ConcurrentDictionary<string, InMemoryEndpointQueue> _queues = new(StringComparer.OrdinalIgnoreCase);
    private readonly ConcurrentDictionary<Guid, InMemoryPendingRequest> _pendingRequests = new();

    private long _nextDeliveryId;
    private long _nextSequenceNumber;
    private int _disposed;

    public InMemoryBrokerState(
        TestHarnessOptions options,
        ServiceBrokerClientOptions clientOptions,
        IMessageSerializer serializer,
        TimeProvider timeProvider,
        IInMemoryBrokerObserver observer)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(clientOptions);
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentNullException.ThrowIfNull(observer);

        ValidateAlternateEndpoints(options);

        _options = options;
        _clientInstanceId = clientOptions.ClientInstanceId;
        _sizeValidator = new InMemorySizeValidator(options, clientOptions);
        _codec = new InMemoryEnvelopeCodec(serializer);
        _timeProvider = timeProvider;
        _observer = observer;
        _delayedScheduler = new InMemoryDelayedRedeliveryScheduler(timeProvider);
        _messageScheduler = new InMemoryMessageScheduler(timeProvider);
        _recurringScheduler = new InMemoryRecurringScheduler(
            timeProvider,
            serializer,
            options.RecurringMisfireGracePeriod,
            DispatchRecurringMessage);
    }

    public TimeProvider TimeProvider => _timeProvider;

    public int PendingScheduledCount => _messageScheduler.PendingCount;

    public int ActiveRecurringScheduleCount => _recurringScheduler.ActiveCount;

    public void RegisterEndpoint(ClientEndpointRegistration endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);

        InMemoryEndpointQueue queue = GetOrCreateActiveQueue(endpoint.EndpointName);
        queue.Register(endpoint, _clientInstanceId);
    }

    public bool UnregisterEndpoint(ClientEndpointRegistration endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);

        if (!_queues.TryRemove(endpoint.EndpointName, out InMemoryEndpointQueue? queue))
        {
            return false;
        }

        queue.Dispose();
        _ = queue.DetachActiveStream(suppressOrphanTimer: true);
        return true;
    }

    public bool HasRegisteredEndpoint(string endpointName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);

        if (!_queues.TryGetValue(endpointName, out InMemoryEndpointQueue? queue))
        {
            return false;
        }

        if (TryReapIfExpired(queue))
        {
            return false;
        }

        return queue.IsRegistered;
    }

    public InMemoryConsumeStream OpenConsumeStream(ClientEndpointRegistration endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);

        if (endpoint.AllowPipelinedBatchDelivery && endpoint.EffectiveInitialCredits > _options.MaxClientCreditsPerStream)
        {
            throw new ServiceBrokerConfigurationException(
                $"Endpoint '{endpoint.EndpointName}' requested {endpoint.EffectiveInitialCredits} initial credits for pipelined batch delivery, which exceeds TestHarnessOptions.MaxClientCreditsPerStream ({_options.MaxClientCreditsPerStream}).");
        }

        InMemoryEndpointQueue queue = GetOrCreateActiveQueue(endpoint.EndpointName);
        queue.Register(endpoint, _clientInstanceId);

        var stream = new InMemoryConsumeStream(this, queue);
        queue.AttachStream(stream, endpoint.EffectiveInitialCredits);
        return stream;
    }

    public void Send(OutgoingTransportMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);
        _sizeValidator.ValidateMessageSize(message.EnvelopeJsonUtf8.Length);
        EnqueueSentMessage(message, isBatch: false, fromConsumerAck: false);
    }

    public void SendBatch(IReadOnlyList<OutgoingTransportMessage> messages)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count == 0)
        {
            return;
        }

        _sizeValidator.ValidateBatchSizes(messages);
        for (int i = 0; i < messages.Count; i++)
        {
            EnqueueSentMessage(messages[i], isBatch: true, fromConsumerAck: false);
        }
    }

    public int Publish(OutgoingTransportMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);
        _sizeValidator.ValidateMessageSize(message.EnvelopeJsonUtf8.Length);
        return EnqueuePublishedMessage(message, fromConsumerAck: false);
    }

    public void PublishBatch(IReadOnlyList<OutgoingTransportMessage> messages)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count == 0)
        {
            return;
        }

        _sizeValidator.ValidateBatchSizes(messages);
        for (int i = 0; i < messages.Count; i++)
        {
            EnqueuePublishedMessage(messages[i], fromConsumerAck: false);
        }
    }

    public ScheduledTransportResult ScheduleMessage(ScheduledTransportMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);
        _sizeValidator.ValidateMessageSize(message.Message.EnvelopeJsonUtf8.Length);
        return ScheduleNormalized(message, fromConsumerAck: false);
    }

    public bool CancelScheduledMessage(Guid tokenId) =>
        _messageScheduler.TryCancel(tokenId);

    public RecurringScheduleTransportHandle UpsertRecurringSchedule(RecurringScheduleTransportRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        _sizeValidator.ValidateMessageSize(request.Message.EnvelopeJsonUtf8.Length);
        return _recurringScheduler.Upsert(request);
    }

    public RecurringScheduleTransportActionResult PauseRecurringSchedule(string scheduleKey) =>
        _recurringScheduler.Pause(scheduleKey);

    public RecurringScheduleTransportActionResult ResumeRecurringSchedule(string scheduleKey) =>
        _recurringScheduler.Resume(scheduleKey);

    public RecurringScheduleTransportTriggerResult TriggerRecurringSchedule(string scheduleKey) =>
        _recurringScheduler.TriggerNow(scheduleKey);

    public bool DeleteRecurringSchedule(string scheduleKey) =>
        _recurringScheduler.Delete(scheduleKey);

    public InMemoryPendingRequest EnqueueRequest(
        string? destinationEndpoint,
        Guid requestMessageId,
        ReadOnlyMemory<byte> requestEnvelopeJsonUtf8)
    {
        _sizeValidator.ValidateMessageSize(requestEnvelopeJsonUtf8.Length);

        MessageEnvelope? envelope = _codec.TryDeserialize(requestEnvelopeJsonUtf8);
        string resolvedEndpoint = ResolveRequestEndpoint(destinationEndpoint, envelope);
        EnsureEndpointRegisteredIfRequired(resolvedEndpoint);
        string? partitionKey = InMemoryEnvelopeCodec.ExtractPartitionKey(envelope);

        var pending = new InMemoryPendingRequest(requestMessageId);
        _pendingRequests[requestMessageId] = pending;

        InMemoryEndpointQueue queue = GetOrCreateQueue(resolvedEndpoint);
        InMemoryQueuedDelivery delivery = CreateDelivery(
            queue.ServiceName,
            requestEnvelopeJsonUtf8,
            partitionKey,
            conversationId: envelope?.ConversationId,
            redeliveryAttempt: 0,
            expectsResponse: true,
            pendingRequest: pending);

        var sentMessage = new OutgoingTransportMessage(
            resolvedEndpoint,
            partitionKey,
            envelope?.MessageTypes ?? [],
            requestEnvelopeJsonUtf8);
        _observer.OnSent(new InMemorySentObservation(
            sentMessage,
            envelope,
            IsBatch: false,
            IsRequest: true,
            FromConsumerAck: false));

        queue.Enqueue(delivery);
        return pending;
    }

    public void RemovePendingRequest(Guid requestMessageId) =>
        _pendingRequests.TryRemove(requestMessageId, out _);

    public void ExtendLease(string endpointName, string deliveryId)
    {
        if (!_queues.TryGetValue(endpointName, out InMemoryEndpointQueue? queue))
        {
            return;
        }

        DateTimeOffset? newExpiry = queue.ExtendLease(deliveryId, _options.DeliveryLeaseDuration, out InMemoryConsumeStream? stream);
        if (newExpiry is { } expiry && stream is not null)
        {
            stream.TryEnqueueLeaseExtended(deliveryId, expiry);
        }
    }

    public Task SettleDeliveryAsync(
        string endpointName,
        DeliverySettlementRequest settlement,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        ArgumentNullException.ThrowIfNull(settlement);
        cancellationToken.ThrowIfCancellationRequested();

        if (!_queues.TryGetValue(endpointName, out InMemoryEndpointQueue? queue))
        {
            return Task.CompletedTask;
        }

        if (!queue.TryTakeInFlight(settlement.DeliveryId, out InMemoryQueuedDelivery? delivery) || delivery is null)
        {
            return Task.CompletedTask;
        }

        try
        {
            MessageEnvelope? parsedEnvelope = _codec.TryDeserialize(delivery.EnvelopeJsonUtf8);
            if (settlement.IsAck)
            {
                ProcessAck(delivery, settlement);
            }
            else
            {
                ProcessNack(queue, delivery, parsedEnvelope, settlement);
            }

            _observer.OnDeliverySettled(endpointName, delivery.ToReceivedClientDelivery(), parsedEnvelope, settlement);
        }
        finally
        {
            queue.TryDispatchAvailable();
        }

        return Task.CompletedTask;
    }

    public int GetPendingDeliveryCount(string endpointName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        if (!_queues.TryGetValue(endpointName, out InMemoryEndpointQueue? queue) || TryReapIfExpired(queue))
        {
            return 0;
        }

        return queue.PendingCount;
    }

    public bool HasActiveDeliveries()
    {
        foreach (InMemoryEndpointQueue queue in _queues.Values)
        {
            if (queue.ActiveDeliveryCount > 0)
            {
                return true;
            }
        }

        return false;
    }

    public Task InjectRawEnvelopeAsync(
        string endpointName,
        ReadOnlyMemory<byte> rawEnvelopeJsonUtf8,
        string? partitionKey = null,
        bool expectsResponse = false,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        cancellationToken.ThrowIfCancellationRequested();

        MessageEnvelope? parsed = _codec.TryDeserialize(rawEnvelopeJsonUtf8);
        string? effectivePartitionKey = string.IsNullOrWhiteSpace(partitionKey)
            ? InMemoryEnvelopeCodec.ExtractPartitionKey(parsed)
            : partitionKey;

        InMemoryEndpointQueue queue = GetOrCreateQueue(endpointName);
        InMemoryQueuedDelivery delivery = CreateDelivery(
            queue.ServiceName,
            rawEnvelopeJsonUtf8,
            effectivePartitionKey,
            conversationId: parsed?.ConversationId,
            redeliveryAttempt: InMemoryEnvelopeCodec.ParseRedeliveryCount(parsed),
            expectsResponse: expectsResponse,
            pendingRequest: null);

        queue.Enqueue(delivery);
        return Task.CompletedTask;
    }

    public Task<bool> SimulateDeliveryAbandonAsync(
        string deliveryId,
        string? exceptionMessage = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId);
        cancellationToken.ThrowIfCancellationRequested();

        foreach (InMemoryEndpointQueue queue in _queues.Values)
        {
            if (!queue.TryTakeInFlight(deliveryId, out InMemoryQueuedDelivery? delivery) || delivery is null)
            {
                continue;
            }

            delivery.AbandonCount++;
            int endpointThreshold = queue.Endpoint?.PoisonRollbackThreshold ?? 0;
            int effectiveThreshold = endpointThreshold > 0
                ? endpointThreshold
                : Math.Max(1, _options.DefaultPoisonRollbackThreshold);

            if (_options.SimulatePoisonGuard && delivery.AbandonCount >= effectiveThreshold)
            {
                MessageEnvelope? parsedEnvelope = _codec.TryDeserialize(delivery.EnvelopeJsonUtf8);
                FaultMetadata fault = InMemoryEnvelopeCodec.CreateFaultMetadata(
                    exceptionType: null,
                    faultMessage: exceptionMessage,
                    fallbackMessage: DefaultPoisonMessage,
                    stackTrace: null,
                    retryAttempts: 0,
                    redeliveryAttempts: delivery.RedeliveryAttempt);

                RecordDeadLetter(queue, delivery, parsedEnvelope, DeadLetterReason.PoisonMessageQuarantined, fault);
                CompletePendingRequestAsFaultIfPresent(
                    queue,
                    delivery,
                    parsedEnvelope,
                    fault.ExceptionType,
                    fault.Message,
                    errorCode: DeadLetterReason.PoisonMessageQuarantined.ToString());
                queue.CompleteAbandon(requeueDelivery: null);
            }
            else
            {
                queue.CompleteAbandon(delivery);
            }

            return Task.FromResult(true);
        }

        return Task.FromResult(false);
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        await _recurringScheduler.DisposeAsync().ConfigureAwait(false);
        await _messageScheduler.DisposeAsync().ConfigureAwait(false);
        await _delayedScheduler.DisposeAsync().ConfigureAwait(false);

        foreach (KeyValuePair<Guid, InMemoryPendingRequest> pair in _pendingRequests)
        {
            if (_pendingRequests.TryRemove(pair.Key, out InMemoryPendingRequest? pending))
            {
                pending.TrySetCanceled(CancellationToken.None);
            }
        }

        foreach (InMemoryEndpointQueue queue in _queues.Values)
        {
            queue.Dispose();
            InMemoryConsumeStream? stream = queue.DetachActiveStream(suppressOrphanTimer: true);
            if (stream is not null)
            {
                await stream.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    private void ProcessAck(InMemoryQueuedDelivery delivery, DeliverySettlementRequest settlement)
    {
        IReadOnlyList<OutgoingTransportMessage>? sends = settlement.DownstreamSends;
        IReadOnlyList<OutgoingTransportMessage>? publishes = settlement.DownstreamPublishes;
        IReadOnlyList<ScheduledTransportMessage>? schedules = settlement.DownstreamSchedules;

        if (sends is { Count: > 0 })
        {
            _sizeValidator.ValidateBatchSizes(sends);
        }

        if (publishes is { Count: > 0 })
        {
            _sizeValidator.ValidateBatchSizes(publishes);
        }

        if (schedules is { Count: > 0 })
        {
            _sizeValidator.ValidateBatchSizes([.. schedules.Select(static s => s.Message)]);
        }

        if (sends is { Count: > 0 })
        {
            for (int i = 0; i < sends.Count; i++)
            {
                EnqueueSentMessage(sends[i], isBatch: sends.Count > 1, fromConsumerAck: true);
            }
        }

        if (publishes is { Count: > 0 })
        {
            for (int i = 0; i < publishes.Count; i++)
            {
                EnqueuePublishedMessage(publishes[i], fromConsumerAck: true);
            }
        }

        if (schedules is { Count: > 0 })
        {
            for (int i = 0; i < schedules.Count; i++)
            {
                _ = ScheduleNormalized(schedules[i], fromConsumerAck: true);
            }
        }

        if (settlement.ResponseEnvelopeBytes is { IsEmpty: false } responseBytes
            && delivery.PendingRequest is { } pending)
        {
            _pendingRequests.TryRemove(pending.RequestMessageId, out _);
            pending.TrySetResponse(new BrokerRequestTransportResponse(IsFault: false, responseBytes));
        }
    }

    private void ProcessNack(
        InMemoryEndpointQueue queue,
        InMemoryQueuedDelivery delivery,
        MessageEnvelope? parsedEnvelope,
        DeliverySettlementRequest settlement)
    {
        switch (settlement.NackAction)
        {
            case ClientNackAction.Discard:
                CompletePendingRequestAsFaultIfPresent(
                    queue,
                    delivery,
                    parsedEnvelope,
                    exceptionType: typeof(InvalidOperationException).FullName,
                    faultMessage: DefaultDiscardFaultMessage,
                    errorCode: nameof(ClientNackAction.Discard));
                return;

            case ClientNackAction.RequestFault when delivery.ExpectsResponse && delivery.PendingRequest is not null:
                CompletePendingRequestAsFaultIfPresent(
                    queue,
                    delivery,
                    parsedEnvelope,
                    settlement.ExceptionType,
                    settlement.FaultMessage,
                    settlement.FaultErrorCode);
                return;

            case ClientNackAction.DelayedRedelivery when parsedEnvelope is not null:
                ScheduleDelayedRedelivery(queue, delivery, parsedEnvelope, settlement);
                return;

            default:
                IReadOnlyList<OutgoingTransportMessage>? faultPublishes = settlement.FaultPublishes;
                if (faultPublishes is { Count: > 0 })
                {
                    ValidateFaultPublishes(parsedEnvelope, faultPublishes);
                }

                DeadLetterReason reason = settlement.DeadLetterReason
                    ?? (parsedEnvelope is not null ? DeadLetterReason.RetryExhausted : DeadLetterReason.DeserializationFailed);
                FaultMetadata fault = InMemoryEnvelopeCodec.CreateFaultMetadata(
                    settlement.ExceptionType,
                    settlement.FaultMessage,
                    DefaultFaultMessage,
                    settlement.StackTrace,
                    settlement.RetryAttempts,
                    delivery.RedeliveryAttempt);

                RecordDeadLetter(queue, delivery, parsedEnvelope, reason, fault);

                if (faultPublishes is { Count: > 0 })
                {
                    for (int i = 0; i < faultPublishes.Count; i++)
                    {
                        EnqueuePublishedMessage(faultPublishes[i], fromConsumerAck: false);
                    }
                }

                CompletePendingRequestAsFaultIfPresent(
                    queue,
                    delivery,
                    parsedEnvelope,
                    fault.ExceptionType,
                    fault.Message,
                    reason.ToString());
                return;
        }
    }

    private void CompletePendingRequestAsFaultIfPresent(
        InMemoryEndpointQueue queue,
        InMemoryQueuedDelivery delivery,
        MessageEnvelope? requestEnvelope,
        string? exceptionType,
        string? faultMessage,
        string? errorCode)
    {
        if (delivery.PendingRequest is not { } pending)
        {
            return;
        }

        ReadOnlyMemory<byte> faultBytes = _codec.BuildRequestFaultEnvelopeBytes(
            pending.RequestMessageId,
            queue.ServiceName,
            requestEnvelope,
            _timeProvider.GetUtcNow(),
            exceptionType,
            faultMessage,
            errorCode);

        _pendingRequests.TryRemove(pending.RequestMessageId, out _);
        pending.TrySetResponse(new BrokerRequestTransportResponse(IsFault: true, faultBytes));
    }

    private void ScheduleDelayedRedelivery(
        InMemoryEndpointQueue queue,
        InMemoryQueuedDelivery delivery,
        MessageEnvelope parsedEnvelope,
        DeliverySettlementRequest settlement)
    {
        int currentAttempt = Math.Max(InMemoryEnvelopeCodec.ParseRedeliveryCount(parsedEnvelope), delivery.RedeliveryAttempt);
        int nextAttempt = currentAttempt + 1;

        var updatedHeaders = new Dictionary<string, string>(parsedEnvelope.Headers, StringComparer.OrdinalIgnoreCase)
        {
            [ServiceBrokerHeaders.RedeliveryCount] = nextAttempt.ToString(CultureInfo.InvariantCulture),
            [ServiceBrokerHeaders.RetryCount] = settlement.RetryAttempts.ToString(CultureInfo.InvariantCulture),
        };

        MessageEnvelope updatedEnvelope = parsedEnvelope with { Headers = updatedHeaders };
        ReadOnlyMemory<byte> updatedBytes = _codec.Serialize(updatedEnvelope);
        int clampedDelaySeconds = Math.Max(MinDelayedRedeliverySeconds, settlement.DelaySeconds);
        TimeSpan delay = TimeSpan.FromSeconds(clampedDelaySeconds);

        string serviceName = queue.ServiceName;
        string? partitionKey = delivery.PartitionKey ?? InMemoryEnvelopeCodec.ExtractPartitionKey(updatedEnvelope);
        Guid conversationGroupId = delivery.ConversationGroupId;
        Guid conversationHandle = delivery.ConversationHandle;
        bool expectsResponse = delivery.ExpectsResponse;
        InMemoryPendingRequest? pendingRequest = delivery.PendingRequest;

        _delayedScheduler.Schedule(delay, () =>
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                return;
            }

            InMemoryQueuedDelivery redelivery = CreateDelivery(
                serviceName,
                updatedBytes,
                partitionKey,
                conversationId: conversationGroupId,
                conversationHandleOverride: conversationHandle,
                redeliveryAttempt: nextAttempt,
                expectsResponse: expectsResponse,
                pendingRequest: pendingRequest);

            queue.Enqueue(redelivery);
        });
    }

    private void ValidateFaultPublishes(
        MessageEnvelope? parsedEnvelope,
        IReadOnlyList<OutgoingTransportMessage> faultPublishes)
    {
        _sizeValidator.ValidateBatchSizes(faultPublishes);

        if (parsedEnvelope is null)
        {
            throw new InvalidOperationException("Cannot publish Fault<T> events when the original delivery envelope cannot be parsed.");
        }

        if (DefaultMessageTypeNameFormatter.IsFaultEnvelope(parsedEnvelope))
        {
            throw new InvalidOperationException("Fault-of-fault emission is prohibited.");
        }

        if (!DefaultMessageTypeNameFormatter.TryDeriveAllowedFaultUrns(parsedEnvelope, out HashSet<string> allowedFaultUrns))
        {
            throw new InvalidOperationException("Original envelope contains invalid message type URNs for fault derivation.");
        }

        for (int i = 0; i < faultPublishes.Count; i++)
        {
            OutgoingTransportMessage item = faultPublishes[i];
            MessageEnvelope faultEnvelope = _codec.TryDeserialize(item.EnvelopeJsonUtf8)
                ?? throw new InvalidOperationException("Fault publish item failed MessageEnvelope deserialization.");

            if (!faultEnvelope.Headers.TryGetValue(ServiceBrokerHeaders.MessageKind, out string? kind)
                || !string.Equals(kind, ServiceBrokerHeaders.MessageKinds.Fault, StringComparison.OrdinalIgnoreCase))
            {
                throw new InvalidOperationException("Fault publish envelope is missing sb-message-kind='fault' header.");
            }

            if (!DefaultMessageTypeNameFormatter.IsFaultUrn(faultEnvelope.MessageType))
            {
                throw new InvalidOperationException($"Fault publish MessageType '{faultEnvelope.MessageType}' is not a fault URN.");
            }

            if (!allowedFaultUrns.Contains(faultEnvelope.MessageType))
            {
                throw new InvalidOperationException($"Fault publish MessageType '{faultEnvelope.MessageType}' is not derived from the original delivery.");
            }

            foreach (string urn in item.MessageTypes)
            {
                if (!allowedFaultUrns.Contains(urn))
                {
                    throw new InvalidOperationException($"Fault publish URN '{urn}' is not derived from the original delivery.");
                }
            }

            foreach (string urn in faultEnvelope.MessageTypes)
            {
                if (!allowedFaultUrns.Contains(urn))
                {
                    throw new InvalidOperationException($"Fault publish URN '{urn}' is not derived from the original delivery.");
                }
            }
        }
    }

    private void RecordDeadLetter(
        InMemoryEndpointQueue queue,
        InMemoryQueuedDelivery delivery,
        MessageEnvelope? parsedEnvelope,
        DeadLetterReason reason,
        FaultMetadata fault)
    {
        if (queue.IsTemporary && !queue.EnableDeadLetterQueue)
        {
            return;
        }

        DateTimeOffset now = _timeProvider.GetUtcNow();
        MessageEnvelope? enrichedEnvelope = parsedEnvelope is null
            ? null
            : InMemoryEnvelopeCodec.EnrichEnvelopeWithFaultHeaders(parsedEnvelope, queue.EndpointName, fault, now);

        string? rawBodyBase64 = parsedEnvelope is null && !delivery.EnvelopeJsonUtf8.IsEmpty
            ? Convert.ToBase64String(delivery.EnvelopeJsonUtf8.Span)
            : null;

        var dlqEnvelope = new DeadLetterEnvelope(
            DlqVersion: DeadLetterEnvelope.CurrentVersion,
            DeadLetteredAt: now,
            Reason: reason,
            OriginalEndpoint: queue.EndpointName,
            OriginalService: queue.ServiceName,
            OriginalConversationHandle: delivery.ConversationHandle,
            OriginalMessageSequenceNumber: delivery.MessageSequenceNumber,
            Fault: fault,
            OriginalEnvelope: enrichedEnvelope,
            RawBodyBase64: rawBodyBase64);

        _observer.OnDeadLettered(dlqEnvelope, enrichedEnvelope);
    }

    private ScheduledTransportResult ScheduleNormalized(ScheduledTransportMessage message, bool fromConsumerAck)
    {
        MessageEnvelope? envelope = _codec.TryDeserialize(message.Message.EnvelopeJsonUtf8);
        Guid tokenId = message.TokenId == Guid.Empty ? Guid.CreateVersion7() : message.TokenId;
        DateTimeOffset scheduledUtc = message.ScheduledEnqueueTimeUtc.ToUniversalTime();
        ScheduledTransportMessage normalized = message.TokenId == tokenId && message.ScheduledEnqueueTimeUtc == scheduledUtc
            ? message
            : message with { TokenId = tokenId, ScheduledEnqueueTimeUtc = scheduledUtc };

        // Register the timer before notifying observers so PendingScheduledCount is already updated
        // when callers awaiting harness.Scheduled resume.
        _messageScheduler.Schedule(normalized, fromConsumerAck, DispatchScheduledMessage);
        _observer.OnScheduled(normalized, envelope, fromConsumerAck);

        return new ScheduledTransportResult(
            tokenId,
            envelope?.MessageId ?? Guid.Empty,
            scheduledUtc);
    }

    private void DispatchScheduledMessage(ScheduledTransportMessage item, bool fromConsumerAck)
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        if (item.OperationKind == ScheduledTransportOperationKind.Send)
        {
            EnqueueSentMessage(item.Message, isBatch: false, fromConsumerAck);
        }
        else
        {
            EnqueuePublishedMessage(item.Message, fromConsumerAck);
        }
    }

    private void DispatchRecurringMessage(OutgoingTransportMessage message, ScheduledTransportOperationKind operationKind)
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        if (operationKind == ScheduledTransportOperationKind.Send)
        {
            EnqueueSentMessage(message, isBatch: false, fromConsumerAck: false);
        }
        else
        {
            EnqueuePublishedMessage(message, fromConsumerAck: false);
        }
    }

    private void EnqueueSentMessage(OutgoingTransportMessage message, bool isBatch, bool fromConsumerAck)
    {
        EnsureEndpointRegisteredIfRequired(message.EndpointName);
        MessageEnvelope? envelope = _codec.TryDeserialize(message.EnvelopeJsonUtf8);
        string? partitionKey = InMemoryEnvelopeCodec.NormalizePartitionKey(message.PartitionKey)
            ?? InMemoryEnvelopeCodec.ExtractPartitionKey(envelope);
        InMemoryEndpointQueue queue = GetOrCreateQueue(message.EndpointName);

        InMemoryQueuedDelivery delivery = CreateDelivery(
            queue.ServiceName,
            message.EnvelopeJsonUtf8,
            partitionKey,
            conversationId: envelope?.ConversationId,
            redeliveryAttempt: InMemoryEnvelopeCodec.ParseRedeliveryCount(envelope),
            expectsResponse: false,
            pendingRequest: null);

        _observer.OnSent(new InMemorySentObservation(
            message,
            envelope,
            IsBatch: isBatch,
            IsRequest: false,
            FromConsumerAck: fromConsumerAck));
        queue.Enqueue(delivery);
    }

    private int EnqueuePublishedMessage(OutgoingTransportMessage message, bool fromConsumerAck)
    {
        MessageEnvelope? envelope = _codec.TryDeserialize(message.EnvelopeJsonUtf8);
        IReadOnlyList<string> messageTypes = message.MessageTypes.Count > 0
            ? message.MessageTypes
            : envelope is not null
                ? [envelope.MessageType]
                : [];

        string? partitionKey = InMemoryEnvelopeCodec.NormalizePartitionKey(message.PartitionKey)
            ?? InMemoryEnvelopeCodec.ExtractPartitionKey(envelope);
        string? effectiveRoutingKey = SubscriptionRouteMatcher.ResolveEffectiveRoutingKey(message.RoutingKey, envelope);
        List<InMemoryEndpointQueue> matchedQueues = [];

        foreach (InMemoryEndpointQueue queue in _queues.Values)
        {
            if (TryReapIfExpired(queue))
            {
                continue;
            }

            if (queue.MatchesAnyBinding(messageTypes, effectiveRoutingKey, envelope?.Headers))
            {
                matchedQueues.Add(queue);
            }
        }

        _observer.OnPublished(message, envelope, matchedQueues.Count, fromConsumerAck);

        if (matchedQueues.Count == 0)
        {
            TryEnqueueOnAlternateEndpoint(messageTypes, envelope, effectiveRoutingKey, partitionKey);
            return 0;
        }

        foreach (InMemoryEndpointQueue queue in matchedQueues)
        {
            InMemoryQueuedDelivery delivery = CreateDelivery(
                queue.ServiceName,
                message.EnvelopeJsonUtf8,
                partitionKey,
                conversationId: envelope?.ConversationId,
                redeliveryAttempt: InMemoryEnvelopeCodec.ParseRedeliveryCount(envelope),
                expectsResponse: false,
                pendingRequest: null);

            queue.Enqueue(delivery);
        }

        return matchedQueues.Count;
    }

    private void TryEnqueueOnAlternateEndpoint(
        IReadOnlyList<string> messageTypes,
        MessageEnvelope? envelope,
        string? effectiveRoutingKey,
        string? partitionKey)
    {
        if (envelope is null || ResolveAlternateEndpoint(messageTypes) is not { } alternateEndpoint)
        {
            return;
        }

        if (!AlternateRoutingHops.TryAdvance(envelope.Headers, _options.MaxAlternateRoutingHops, out int nextHopCount))
        {
            return;
        }

        if (_options.RequireRegisteredEndpoints && !HasRegisteredEndpoint(alternateEndpoint))
        {
            if (DefaultMessageTypeNameFormatter.IsFaultEnvelope(envelope))
            {
                return;
            }

            throw new EndpointNotFoundException(alternateEndpoint);
        }
        InMemoryEndpointQueue alternateQueue = GetOrCreateQueue(alternateEndpoint);
        var headers = new Dictionary<string, string>(envelope.Headers, StringComparer.OrdinalIgnoreCase)
        {
            [ServiceBrokerHeaders.AlternateReason] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers,
            [ServiceBrokerHeaders.AlternateEndpoint] = alternateEndpoint,
            [ServiceBrokerHeaders.AlternateHops] = nextHopCount.ToString(CultureInfo.InvariantCulture),
        };

        if (effectiveRoutingKey is not null)
        {
            headers[ServiceBrokerHeaders.RoutingKey] = effectiveRoutingKey;
        }

        MessageEnvelope alternateEnvelope = envelope with
        {
            DestinationService = alternateQueue.ServiceName,
            RoutingKey = envelope.RoutingKey ?? effectiveRoutingKey,
            Headers = headers,
        };

        ReadOnlyMemory<byte> alternateBytes;
        try
        {
            alternateBytes = _codec.Serialize(alternateEnvelope);
            _sizeValidator.ValidateMessageSize(alternateBytes.Length);
        }
        catch (Exception ex) when (
            ex is MessageTooLargeException or MessageSerializationException
            && DefaultMessageTypeNameFormatter.IsFaultEnvelope(envelope))
        {
            return;
        }

        InMemoryQueuedDelivery delivery = CreateDelivery(
            alternateQueue.ServiceName,
            alternateBytes,
            partitionKey,
            conversationId: alternateEnvelope.ConversationId,
            redeliveryAttempt: InMemoryEnvelopeCodec.ParseRedeliveryCount(alternateEnvelope),
            expectsResponse: false,
            pendingRequest: null);

        alternateQueue.Enqueue(delivery);
    }

    private string? ResolveAlternateEndpoint(IReadOnlyList<string> messageTypes)
    {
        for (int i = 0; i < messageTypes.Count; i++)
        {
            if (_options.AlternateEndpointsByMessageType.TryGetValue(messageTypes[i], out string? alternateEndpoint))
            {
                return alternateEndpoint;
            }
        }

        return string.IsNullOrWhiteSpace(_options.AlternateEndpoint) ? null : _options.AlternateEndpoint;
    }

    private static void ValidateAlternateEndpoints(TestHarnessOptions options)
    {
        if (!string.IsNullOrWhiteSpace(options.AlternateEndpoint))
        {
            ValidateDurableAlternateEndpoint(options.AlternateEndpoint);
        }

        if (options.MaxAlternateRoutingHops is < AlternateRoutingHops.MinMaxHops or > AlternateRoutingHops.MaxAllowedHops)
        {
            throw new ServiceBrokerConfigurationException(
                $"MaxAlternateRoutingHops must be between {AlternateRoutingHops.MinMaxHops} and {AlternateRoutingHops.MaxAllowedHops} (configured: {options.MaxAlternateRoutingHops}).");
        }

        foreach ((string messageTypeUrn, string endpointName) in options.AlternateEndpointsByMessageType)
        {
            DefaultMessageTypeNameFormatter.ValidateUrn(messageTypeUrn, requireCanonicalMessageFormat: false);
            ValidateDurableAlternateEndpoint(endpointName);
        }
    }

    private static void ValidateDurableAlternateEndpoint(string? endpointName)
    {
        ClientConfigurationValidator.ValidateEndpointName(endpointName);
        if (TemporaryEndpointSlugGenerator.HasTemporaryPrefix(endpointName!))
        {
            throw new ServiceBrokerConfigurationException(
                $"Endpoint '{endpointName}' is a temporary endpoint. Alternate endpoints must be durable.");
        }
    }

    private string ResolveRequestEndpoint(string? destinationEndpoint, MessageEnvelope? envelope)
    {
        if (!string.IsNullOrWhiteSpace(destinationEndpoint))
        {
            return destinationEndpoint;
        }

        IReadOnlyList<string> candidateTypes = envelope is null
            ? []
            : envelope.MessageTypes.Count > 0
                ? envelope.MessageTypes
                : [envelope.MessageType];
        string? effectiveRoutingKey = SubscriptionRouteMatcher.ResolveEffectiveRoutingKey(explicitRoutingKey: null, envelope);

        foreach (InMemoryEndpointQueue queue in _queues.Values)
        {
            if (queue.MatchesAnyBinding(candidateTypes, effectiveRoutingKey, envelope?.Headers))
            {
                return queue.EndpointName;
            }
        }

        string typeName = envelope?.MessageType ?? "(unknown)";
        throw new ServiceBrokerConfigurationException(
            $"No registered endpoint is subscribed to request message type '{typeName}'.");
    }

    private void EnsureEndpointRegisteredIfRequired(string endpointName)
    {
        if (_options.RequireRegisteredEndpoints && !HasRegisteredEndpoint(endpointName))
        {
            throw new EndpointNotFoundException(endpointName);
        }
    }

    private InMemoryEndpointQueue GetOrCreateActiveQueue(string endpointName)
    {
        if (_queues.TryGetValue(endpointName, out InMemoryEndpointQueue? existing))
        {
            if (!TryReapIfExpired(existing))
            {
                return existing;
            }
        }

        return GetOrCreateQueue(endpointName);
    }

    private InMemoryEndpointQueue GetOrCreateQueue(string endpointName) =>
        _queues.GetOrAdd(
            endpointName,
            name => new InMemoryEndpointQueue(
                name,
                $"{InMemoryBrokerConventions.ServiceUriPrefix}{name}",
                _timeProvider,
                _options.DeliveryLeaseDuration,
                ReapQueueIfExpired));

    private bool TryReapIfExpired(InMemoryEndpointQueue queue)
    {
        if (!queue.IsExpired(_timeProvider.GetUtcNow()))
        {
            return false;
        }

        if (_queues.TryRemove(KeyValuePair.Create(queue.EndpointName, queue)))
        {
            queue.Dispose();
        }

        return true;
    }

    private void ReapQueueIfExpired(InMemoryEndpointQueue queue) =>
        _ = TryReapIfExpired(queue);

    private InMemoryQueuedDelivery CreateDelivery(
        string serviceName,
        ReadOnlyMemory<byte> envelopeJsonUtf8,
        string? partitionKey,
        Guid? conversationId,
        int redeliveryAttempt,
        bool expectsResponse,
        InMemoryPendingRequest? pendingRequest,
        Guid? conversationHandleOverride = null)
    {
        long id = Interlocked.Increment(ref _nextDeliveryId);
        long sequence = Interlocked.Increment(ref _nextSequenceNumber);
        Guid conversationHandle = conversationHandleOverride ?? Guid.CreateVersion7();
        Guid conversationGroupId = conversationId is { } convId && convId != Guid.Empty
            ? convId
            : conversationHandle;

        return new InMemoryQueuedDelivery
        {
            DeliveryId = id.ToString(CultureInfo.InvariantCulture),
            EnvelopeJsonUtf8 = envelopeJsonUtf8,
            PartitionKey = partitionKey,
            ConversationGroupId = conversationGroupId,
            ConversationHandle = conversationHandle,
            MessageSequenceNumber = sequence,
            ServiceName = serviceName,
            ContractName = InMemoryBrokerConventions.MessageContractUri,
            RedeliveryAttempt = redeliveryAttempt,
            ExpectsResponse = expectsResponse,
            PendingRequest = pendingRequest,
        };
    }
}
