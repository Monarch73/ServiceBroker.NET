using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Testing.Observation;

internal sealed class InMemoryBrokerObserver : IInMemoryBrokerObserver
{
    private readonly ClientConfigurationSnapshot _config;
    private readonly MessageTypeRegistry _registry;
    private readonly IMessageSerializer _serializer;
    private readonly TimeProvider _timeProvider;
    private readonly SentMessageList _sent;
    private readonly PublishedMessageList _published;
    private readonly ScheduledMessageList _scheduled;
    private readonly ConsumedMessageList _consumed;
    private readonly FaultedMessageList _faulted;
    private readonly DeadLetteredMessageList _deadLettered;
    private readonly bool _hasObserverFilter;
    private int _detached;

    public InMemoryBrokerObserver(
        ClientConfigurationSnapshot config,
        MessageTypeRegistry registry,
        IMessageSerializer serializer,
        TimeProvider timeProvider,
        SentMessageList sent,
        PublishedMessageList published,
        ScheduledMessageList scheduled,
        ConsumedMessageList consumed,
        FaultedMessageList faulted,
        DeadLetteredMessageList deadLettered)
    {
        ArgumentNullException.ThrowIfNull(config);
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentNullException.ThrowIfNull(sent);
        ArgumentNullException.ThrowIfNull(published);
        ArgumentNullException.ThrowIfNull(scheduled);
        ArgumentNullException.ThrowIfNull(consumed);
        ArgumentNullException.ThrowIfNull(faulted);
        ArgumentNullException.ThrowIfNull(deadLettered);

        _config = config;
        _registry = registry;
        _serializer = serializer;
        _timeProvider = timeProvider;
        _sent = sent;
        _published = published;
        _scheduled = scheduled;
        _consumed = consumed;
        _faulted = faulted;
        _deadLettered = deadLettered;
        _hasObserverFilter = config.GlobalConsumeFilterTypes.Contains(typeof(HarnessConsumeObserverFilter));
    }

    public void Detach() => Interlocked.Exchange(ref _detached, 1);

    public void OnSent(in InMemorySentObservation observation)
    {
        if (Volatile.Read(ref _detached) != 0)
        {
            return;
        }

        object? payload = InMemoryEnvelopeDeserializer.TryDeserializePayload(observation.Envelope, _registry, _serializer);
        IReadOnlyList<string> messageTypes = ResolveMessageTypes(observation.Message.MessageTypes, observation.Envelope);

        _sent.Add(new SentMessageRecord(
            observation.Envelope?.MessageId,
            observation.Message.EndpointName,
            observation.Envelope?.MessageType,
            messageTypes,
            observation.Message.PartitionKey,
            payload,
            observation.Envelope,
            _timeProvider.GetUtcNow(),
            observation.IsBatch,
            observation.IsRequest,
            observation.FromConsumerAck));
    }

    public void OnPublished(
        OutgoingTransportMessage message,
        MessageEnvelope? envelope,
        int subscriberCount,
        bool fromConsumerAck)
    {
        if (Volatile.Read(ref _detached) != 0)
        {
            return;
        }

        object? payload = InMemoryEnvelopeDeserializer.TryDeserializePayload(envelope, _registry, _serializer);
        IReadOnlyList<string> messageTypes = ResolveMessageTypes(message.MessageTypes, envelope);

        _published.Add(new PublishedMessageRecord(
            envelope?.MessageId,
            envelope?.MessageType,
            messageTypes,
            message.PartitionKey,
            payload,
            envelope,
            _timeProvider.GetUtcNow(),
            subscriberCount,
            fromConsumerAck));
    }

    public void OnScheduled(
        ScheduledTransportMessage message,
        MessageEnvelope? envelope,
        bool fromConsumerAck)
    {
        if (Volatile.Read(ref _detached) != 0)
        {
            return;
        }

        object? payload = InMemoryEnvelopeDeserializer.TryDeserializePayload(envelope, _registry, _serializer);
        IReadOnlyList<string> messageTypes = ResolveMessageTypes(message.Message.MessageTypes, envelope);
        string? endpointName = message.OperationKind == ScheduledTransportOperationKind.Send
            ? message.Message.EndpointName
            : null;

        _scheduled.Add(new ScheduledMessageRecord(
            message.TokenId,
            envelope?.MessageId,
            endpointName,
            envelope?.MessageType,
            messageTypes,
            message.Message.PartitionKey,
            payload,
            envelope,
            message.ScheduledEnqueueTimeUtc.ToUniversalTime(),
            _timeProvider.GetUtcNow(),
            fromConsumerAck));
    }

    public void OnDeadLettered(DeadLetterEnvelope deadLetterEnvelope, MessageEnvelope? enrichedEnvelope)
    {
        if (Volatile.Read(ref _detached) != 0)
        {
            return;
        }

        _deadLettered.Add(new DeadLetteredMessageRecord(
            deadLetterEnvelope.OriginalEndpoint,
            deadLetterEnvelope.Reason,
            deadLetterEnvelope,
            deadLetterEnvelope.DeadLetteredAt));
    }

    public void OnDeliverySettled(
        string endpointName,
        ReceivedClientDelivery delivery,
        MessageEnvelope? envelope,
        DeliverySettlementRequest settlement)
    {
        if (_hasObserverFilter || Volatile.Read(ref _detached) != 0)
        {
            return;
        }

        object? payload = InMemoryEnvelopeDeserializer.TryDeserializePayload(envelope, _registry, _serializer);
        IReadOnlyList<string> messageTypes = envelope is null ? [] : ResolveMessageTypes([], envelope);
        IReadOnlyList<Type> consumerTypes = ConsumerBindingResolver.ResolveConsumerTypes(
            _config,
            endpointName,
            dispatchedMessageType: null,
            messageTypes);
        DateTimeOffset timestamp = _timeProvider.GetUtcNow();

        if (settlement.IsAck)
        {
            _consumed.Add(new ConsumedMessageRecord(
                delivery.DeliveryId,
                endpointName,
                envelope?.MessageId,
                envelope?.MessageType,
                messageTypes,
                payload,
                envelope,
                consumerTypes,
                delivery.BrokerInfo.RetryAttempt,
                delivery.BrokerInfo.RedeliveryAttempt,
                timestamp));
            return;
        }

        if (settlement.NackAction == ClientNackAction.Discard)
        {
            return;
        }

        string message = string.IsNullOrWhiteSpace(settlement.FaultMessage)
            ? "Delivery faulted."
            : settlement.FaultMessage;
        if (!string.IsNullOrWhiteSpace(settlement.ExceptionType))
        {
            message = $"{settlement.ExceptionType}: {message}";
        }

        _faulted.Add(new FaultedMessageRecord(
            delivery.DeliveryId,
            endpointName,
            envelope?.MessageId,
            envelope?.MessageType,
            messageTypes,
            payload,
            envelope,
            consumerTypes,
            new InvalidOperationException(message),
            settlement.RetryAttempts,
            delivery.BrokerInfo.RedeliveryAttempt,
            timestamp));
    }

    private static IReadOnlyList<string> ResolveMessageTypes(
        IReadOnlyList<string> transportMessageTypes,
        MessageEnvelope? envelope)
    {
        if (transportMessageTypes.Count > 0)
        {
            return transportMessageTypes;
        }

        if (envelope is null)
        {
            return [];
        }

        return envelope.MessageTypes.Count > 0
            ? envelope.MessageTypes
            : [envelope.MessageType];
    }
}
