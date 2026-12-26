using System.Collections.Concurrent;
using System.Text.Json;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Testing.Observation;

internal sealed class HarnessConsumeObserverFilter : IConsumeFilter
{
    private static readonly ConcurrentDictionary<Type, Type?> DispatchedMessageTypeCache = new();
    private static readonly JsonElement EmptyPayload = CreateEmptyPayload();

    private readonly ClientConfigurationSnapshot _config;
    private readonly IMessageSerializer _serializer;
    private readonly ConsumedMessageList _consumed;
    private readonly FaultedMessageList _faulted;
    private readonly TimeProvider _timeProvider;

    public HarnessConsumeObserverFilter(
        ClientConfigurationSnapshot config,
        IMessageSerializer serializer,
        ConsumedMessageList consumed,
        FaultedMessageList faulted,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(config);
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentNullException.ThrowIfNull(consumed);
        ArgumentNullException.ThrowIfNull(faulted);

        _config = config;
        _serializer = serializer;
        _consumed = consumed;
        _faulted = faulted;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    public async Task InvokeAsync(
        ConsumeContext context,
        Func<ConsumeContext, CancellationToken, Task> next,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(next);

        string endpointName = InMemoryBrokerConventions.ExtractEndpointName(context.BrokerInfo.ServiceName);
        object? message = context is ConsumeContext<object> typedContext ? typedContext.Message : null;
        Type? dispatchedMessageType = ResolveDispatchedMessageType(context.GetType());
        bool isBatch = dispatchedMessageType is not null
            && DefaultMessageTypeNameFormatter.IsClosedGenericBatchType(dispatchedMessageType);
        IReadOnlyList<Type> consumerTypes = ConsumerBindingResolver.ResolveConsumerTypes(
            _config,
            endpointName,
            dispatchedMessageType,
            context.MessageTypes);
        // Never attempt JSON serialization of Batch<T> (it implements IReadOnlyList<ConsumeContext<T>>).
        MessageEnvelope envelope = ReconstructEnvelope(context, isBatch ? null : message);

        try
        {
            await next(context, cancellationToken).ConfigureAwait(false);

            DateTimeOffset timestamp = _timeProvider.GetUtcNow();
            _consumed.Add(new ConsumedMessageRecord(
                context.BrokerInfo.DeliveryId,
                endpointName,
                context.MessageId,
                context.MessageType,
                context.MessageTypes,
                message,
                envelope,
                consumerTypes,
                context.BrokerInfo.RetryAttempt,
                context.BrokerInfo.RedeliveryAttempt,
                timestamp));

            if (isBatch && message is IReadOnlyList<ConsumeContext<object>> consumedItems)
            {
                for (int i = 0; i < consumedItems.Count; i++)
                {
                    ConsumeContext<object> itemContext = consumedItems[i];
                    _consumed.Add(new ConsumedMessageRecord(
                        itemContext.BrokerInfo.DeliveryId,
                        endpointName,
                        itemContext.MessageId,
                        itemContext.MessageType,
                        itemContext.MessageTypes,
                        itemContext.Message,
                        ReconstructEnvelope(itemContext, itemContext.Message),
                        consumerTypes,
                        itemContext.BrokerInfo.RetryAttempt,
                        itemContext.BrokerInfo.RedeliveryAttempt,
                        timestamp));
                }
            }
        }
        catch (Exception ex)
        {
            DateTimeOffset timestamp = _timeProvider.GetUtcNow();
            _faulted.Add(new FaultedMessageRecord(
                context.BrokerInfo.DeliveryId,
                endpointName,
                context.MessageId,
                context.MessageType,
                context.MessageTypes,
                message,
                envelope,
                consumerTypes,
                ex,
                context.BrokerInfo.RetryAttempt,
                context.BrokerInfo.RedeliveryAttempt,
                timestamp));

            if (isBatch && message is IReadOnlyList<ConsumeContext<object>> faultedItems)
            {
                for (int i = 0; i < faultedItems.Count; i++)
                {
                    ConsumeContext<object> itemContext = faultedItems[i];
                    _faulted.Add(new FaultedMessageRecord(
                        itemContext.BrokerInfo.DeliveryId,
                        endpointName,
                        itemContext.MessageId,
                        itemContext.MessageType,
                        itemContext.MessageTypes,
                        itemContext.Message,
                        ReconstructEnvelope(itemContext, itemContext.Message),
                        consumerTypes,
                        ex,
                        itemContext.BrokerInfo.RetryAttempt,
                        itemContext.BrokerInfo.RedeliveryAttempt,
                        timestamp));
                }
            }

            throw;
        }
    }

    private MessageEnvelope ReconstructEnvelope(ConsumeContext context, object? message)
    {
        JsonElement payload = EmptyPayload;
        if (message is not null)
        {
            try
            {
                payload = _serializer.SerializePayload(message, message.GetType());
            }
            catch (Exception ex) when (ex is JsonException or NotSupportedException or InvalidOperationException)
            {
                payload = EmptyPayload;
            }
        }

        return new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = context.MessageId,
            MessageType = context.MessageType,
            MessageTypes = context.MessageTypes,
            SchemaVersion = context.SchemaVersion,
            CorrelationId = context.CorrelationId,
            CausationId = context.CausationId,
            ConversationId = context.ConversationId,
            SentAt = context.SentAt,
            ExpiresAt = context.ExpiresAt,
            SourceService = context.SourceService,
            DestinationService = context.DestinationService,
            ResponseService = context.ResponseService,
            ContentType = _serializer.ContentType,
            Headers = context.Headers,
            Payload = payload,
        };
    }

    private static Type? ResolveDispatchedMessageType(Type contextType) =>
        DispatchedMessageTypeCache.GetOrAdd(contextType, static type =>
        {
            foreach (Type iface in type.GetInterfaces())
            {
                if (iface.IsGenericType && iface.GetGenericTypeDefinition() == typeof(ConsumeContext<>))
                {
                    return iface.GetGenericArguments()[0];
                }
            }

            return null;
        });

    private static JsonElement CreateEmptyPayload()
    {
        using var document = JsonDocument.Parse("{}");
        return document.RootElement.Clone();
    }
}
