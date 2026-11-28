using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Dispatches delivered envelopes to matching <see cref="IConsumer{TMessage}"/> instances inside a fresh
/// per-message <see cref="AsyncServiceScope"/> with FIFO <see cref="IConsumeFilter"/> execution (<c>FR-015</c>, <c>FR-016</c>, <c>FR-019</c>).
/// </summary>
internal sealed partial class MessageDispatcher
{
    private static readonly MethodInfo DispatchTypedMethod =
        typeof(MessageDispatcher).GetMethod(nameof(DispatchTypedAsync), BindingFlags.Instance | BindingFlags.NonPublic)!;

    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ClientConfigurationSnapshot _config;
    private readonly MessageTypeRegistry _registry;
    private readonly IMessageSerializer _serializer;
    private readonly MessageUpcasterPipeline _upcasterPipeline;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<MessageDispatcher> _logger;

    public MessageDispatcher(
        IServiceScopeFactory scopeFactory,
        ClientConfigurationSnapshot config,
        MessageTypeRegistry registry,
        IMessageSerializer serializer,
        MessageUpcasterPipeline upcasterPipeline,
        ILogger<MessageDispatcher> logger,
        TimeProvider? timeProvider = null)
    {
        _scopeFactory = scopeFactory;
        _config = config;
        _registry = registry;
        _serializer = serializer;
        _upcasterPipeline = upcasterPipeline;
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    public async Task<DeliverySettlementRequest> DispatchAsync(
        ClientEndpointRegistration endpoint,
        ReceivedClientDelivery delivery,
        CancellationToken cancellationToken)
    {
        MessageEnvelope envelope;
        try
        {
            envelope = _serializer.DeserializeEnvelope(delivery.EnvelopeJsonUtf8);
            envelope = _upcasterPipeline.UpcastIfNeeded(envelope);
        }
        catch (Exception ex) when (ex is MessageSerializationException or MessageTooLargeException)
        {
            return new DeliverySettlementRequest(
                delivery.DeliveryId,
                IsAck: false,
                NackAction: ClientNackAction.DeadLetter,
                DeadLetterReason: DeadLetterReason.DeserializationFailed,
                ExceptionType: ex.GetType().FullName,
                FaultMessage: TruncateMessage(ex.Message));
        }

        // Resolve matching bindings across envelope.MessageTypes
        List<ConsumerMessageBinding> matchedBindings = endpoint.ConsumerBindings
            .Where(b => envelope.MessageTypes.Contains(b.MessageTypeUrn, StringComparer.Ordinal)
                || string.Equals(envelope.MessageType, b.MessageTypeUrn, StringComparison.Ordinal))
            .ToList();

        if (matchedBindings.Count == 0)
        {
            if (endpoint.UnhandledMessagePolicy == UnhandledMessagePolicy.LogAndDiscard)
            {
                LogUnhandledMessage(_logger, endpoint.EndpointName, envelope.MessageId, envelope.MessageType);
                return new DeliverySettlementRequest(delivery.DeliveryId, IsAck: false, NackAction: ClientNackAction.Discard);
            }

            if (endpoint.UnhandledMessagePolicy == UnhandledMessagePolicy.Discard)
            {
                return new DeliverySettlementRequest(delivery.DeliveryId, IsAck: false, NackAction: ClientNackAction.Discard);
            }

            return new DeliverySettlementRequest(
                delivery.DeliveryId,
                IsAck: false,
                NackAction: ClientNackAction.DeadLetter,
                DeadLetterReason: DeadLetterReason.UnhandledMessageType,
                ExceptionType: typeof(InvalidOperationException).FullName,
                FaultMessage: $"No consumer registered on endpoint '{endpoint.EndpointName}' for message type '{envelope.MessageType}'.");
        }

        var bufferedSends = new List<OutgoingTransportMessage>();
        var bufferedPublishes = new List<OutgoingTransportMessage>();
        var responseSlot = new BufferedResponseSlot();
        List<Type> combinedFilters = [.. _config.GlobalConsumeFilterTypes, .. endpoint.EndpointConsumeFilterTypes];

        await using AsyncServiceScope scope = _scopeFactory.CreateAsyncScope();
        try
        {
            foreach (IGrouping<Type, ConsumerMessageBinding> byMessageType in matchedBindings.GroupBy(static b => b.MessageType))
            {
                MethodInfo closedMethod = DispatchTypedMethod.MakeGenericMethod(byMessageType.Key);
                var task = (Task)closedMethod.Invoke(
                    this,
                    [
                        scope.ServiceProvider,
                        envelope,
                        delivery.BrokerInfo,
                        byMessageType.Select(static b => b.ConsumerType).ToArray(),
                        combinedFilters,
                        bufferedSends,
                        bufferedPublishes,
                        responseSlot,
                        delivery.ExpectsResponse,
                        cancellationToken,
                    ])!;

                await task.ConfigureAwait(false);
            }

            return new DeliverySettlementRequest(
                delivery.DeliveryId,
                IsAck: true,
                DownstreamSends: bufferedSends,
                DownstreamPublishes: bufferedPublishes,
                ResponseEnvelopeBytes: responseSlot.EnvelopeBytes);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Discard buffered sends/publishes/response and propagate cancellation so Service rolls back cleanly
            bufferedSends.Clear();
            bufferedPublishes.Clear();
            responseSlot.Clear();
            throw;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            bufferedSends.Clear();
            bufferedPublishes.Clear();
            responseSlot.Clear();

            if (delivery.ExpectsResponse)
            {
                return new DeliverySettlementRequest(
                    delivery.DeliveryId,
                    IsAck: false,
                    NackAction: ClientNackAction.RequestFault,
                    ExceptionType: ex.GetType().FullName,
                    FaultMessage: TruncateMessage(ex.Message),
                    StackTrace: _config.Options.IncludeExceptionDetailsInFaults ? ex.StackTrace : null);
            }

            return new DeliverySettlementRequest(
                delivery.DeliveryId,
                IsAck: false,
                NackAction: ClientNackAction.DeadLetter,
                DeadLetterReason: DeadLetterReason.NonRetryableException,
                ExceptionType: ex.GetType().FullName,
                FaultMessage: TruncateMessage(ex.Message),
                StackTrace: _config.Options.IncludeStackTraceInDeadLetters ? ex.StackTrace : null);
        }
    }

    private async Task DispatchTypedAsync<TMessage>(
        IServiceProvider scopedProvider,
        MessageEnvelope envelope,
        ServiceBrokerReceiveInfo brokerInfo,
        IReadOnlyList<Type> consumerTypes,
        IReadOnlyList<Type> filterTypes,
        List<OutgoingTransportMessage> bufferedSends,
        List<OutgoingTransportMessage> bufferedPublishes,
        BufferedResponseSlot responseSlot,
        bool expectsResponse,
        CancellationToken cancellationToken)
        where TMessage : class
    {
        // Support polymorphic interface & base-class dispatch (FR-028): deserialize concrete registered CLR type when assignable
        Type deserializationType = typeof(TMessage);
        if (_registry.TryGetClrType(envelope.MessageType, out Type? concreteType)
            && concreteType is not null
            && !concreteType.IsInterface
            && !concreteType.IsAbstract
            && typeof(TMessage).IsAssignableFrom(concreteType))
        {
            deserializationType = concreteType;
        }

        var payload = (TMessage)_serializer.DeserializePayload(envelope.Payload, deserializationType);
        var consumeContext = new ClientConsumeContext<TMessage>(
            payload,
            envelope,
            brokerInfo,
            scopedProvider,
            _config,
            _registry,
            _serializer,
            _timeProvider,
            bufferedSends,
            bufferedPublishes,
            responseSlot,
            expectsResponse,
            cancellationToken);

        ConsumeContextAccessor accessor = scopedProvider.GetRequiredService<ConsumeContextAccessor>();
        accessor.Current = consumeContext;

        await FilterPipelineExecutor.ExecuteConsumeFiltersAsync(
            scopedProvider,
            filterTypes,
            consumeContext,
            async (_, ct) =>
            {
                foreach (Type consumerType in consumerTypes)
                {
                    var consumer = (IConsumer<TMessage>)scopedProvider.GetRequiredService(consumerType);
                    await consumer.ConsumeAsync(consumeContext, ct).ConfigureAwait(false);
                }
            },
            cancellationToken).ConfigureAwait(false);
    }

    private static string TruncateMessage(string message) =>
        message.Length <= 2_048 ? message : message[..2_048];

    [LoggerMessage(
        EventId = 2010,
        Level = LogLevel.Warning,
        Message = "No consumer registered on endpoint '{EndpointName}' for message {MessageId} of type '{MessageType}'; discarding per UnhandledMessagePolicy.")]
    private static partial void LogUnhandledMessage(ILogger logger, string endpointName, Guid messageId, string messageType);
}
