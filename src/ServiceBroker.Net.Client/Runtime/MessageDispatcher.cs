using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Dispatches delivered envelopes to matching <see cref="IConsumer{TMessage}"/> instances inside a fresh
/// per-attempt <see cref="AsyncServiceScope"/> with FIFO <see cref="IConsumeFilter"/> execution, Tier 1 immediate
/// in-process retries (<c>FR-036</c>), and Tier 2/4 <c>NACK</c> routing (<c>FR-037</c>, <c>FR-038</c>).
/// </summary>
internal sealed partial class MessageDispatcher
{
    private delegate Task DispatchTypedDelegate(
        MessageDispatcher dispatcher,
        IServiceProvider scopedProvider,
        MessageEnvelope envelope,
        ServiceBrokerReceiveInfo brokerInfo,
        IReadOnlyList<Type> consumerTypes,
        IReadOnlyList<Type> filterTypes,
        List<OutgoingTransportMessage> bufferedSends,
        List<OutgoingTransportMessage> bufferedPublishes,
        BufferedResponseSlot responseSlot,
        Lock bufferLock,
        bool expectsResponse,
        CancellationToken cancellationToken);

    private static readonly ConcurrentDictionary<Type, DispatchTypedDelegate> DispatchDelegateCache = new();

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
        long startTimestamp = _timeProvider.GetTimestamp();
        ServiceBrokerMetrics.RecordMessageReceived(endpoint.EndpointName, ServiceBrokerDiagnostics.Components.Client);

        MessageEnvelope envelope;
        try
        {
            envelope = _serializer.DeserializeEnvelope(delivery.EnvelopeJsonUtf8);
            envelope = _upcasterPipeline.UpcastIfNeeded(envelope);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException and not OperationCanceledException)
        {
            ServiceBrokerMetrics.RecordMessageConsumed(
                endpoint.EndpointName,
                ServiceBrokerDiagnostics.Outcomes.DeadLetter,
                _timeProvider.GetElapsedTime(startTimestamp).TotalMilliseconds);
            return new DeliverySettlementRequest(
                delivery.DeliveryId,
                IsAck: false,
                NackAction: ClientNackAction.DeadLetter,
                DeadLetterReason: DeadLetterReason.DeserializationFailed,
                ExceptionType: ex.GetType().FullName,
                FaultMessage: TruncateMessage(SensitiveDataRedactor.ScrubSecrets(ex.Message)));
        }

        using Activity? consumeActivity = ServiceBrokerDiagnostics.StartClientConsumeActivity(
            endpoint.EndpointName,
            envelope,
            delivery.BrokerInfo,
            delivery.EnvelopeJsonUtf8.Length);

        // Enforce per-message TTL expiration before invoking any consumer (FR-044)
        if (envelope.ExpiresAt is { } expiresAt && expiresAt <= _timeProvider.GetUtcNow())
        {
            if (endpoint.ExpiredMessagePolicy == ExpiredMessagePolicy.MoveToDeadLetter)
            {
                consumeActivity?.SetTag(ServiceBrokerDiagnostics.Tags.ServiceBrokerDlqReason, DeadLetterReason.MessageExpired.ToString());
                ServiceBrokerMetrics.RecordMessageConsumed(
                    endpoint.EndpointName,
                    ServiceBrokerDiagnostics.Outcomes.ExpiredDeadLetter,
                    _timeProvider.GetElapsedTime(startTimestamp).TotalMilliseconds);

                return new DeliverySettlementRequest(
                    delivery.DeliveryId,
                    IsAck: false,
                    NackAction: ClientNackAction.DeadLetter,
                    DeadLetterReason: DeadLetterReason.MessageExpired,
                    ExceptionType: typeof(TimeoutException).FullName,
                    FaultMessage: $"Message '{envelope.MessageId}' expired at {expiresAt:O} UTC prior to consumption.");
            }

            LogExpiredMessageDiscarded(_logger, endpoint.EndpointName, envelope.MessageId, envelope.MessageType, expiresAt);
            ServiceBrokerMetrics.RecordMessageConsumed(
                endpoint.EndpointName,
                ServiceBrokerDiagnostics.Outcomes.ExpiredDiscard,
                _timeProvider.GetElapsedTime(startTimestamp).TotalMilliseconds);

            return new DeliverySettlementRequest(
                delivery.DeliveryId,
                IsAck: false,
                NackAction: ClientNackAction.Discard);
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
                ServiceBrokerMetrics.RecordMessageConsumed(
                    endpoint.EndpointName,
                    ServiceBrokerDiagnostics.Outcomes.Discard,
                    _timeProvider.GetElapsedTime(startTimestamp).TotalMilliseconds);
                return new DeliverySettlementRequest(delivery.DeliveryId, IsAck: false, NackAction: ClientNackAction.Discard);
            }

            if (endpoint.UnhandledMessagePolicy == UnhandledMessagePolicy.Discard)
            {
                ServiceBrokerMetrics.RecordMessageConsumed(
                    endpoint.EndpointName,
                    ServiceBrokerDiagnostics.Outcomes.Discard,
                    _timeProvider.GetElapsedTime(startTimestamp).TotalMilliseconds);
                return new DeliverySettlementRequest(delivery.DeliveryId, IsAck: false, NackAction: ClientNackAction.Discard);
            }

            ServiceBrokerMetrics.RecordMessageConsumed(
                endpoint.EndpointName,
                ServiceBrokerDiagnostics.Outcomes.DeadLetter,
                _timeProvider.GetElapsedTime(startTimestamp).TotalMilliseconds);
            return new DeliverySettlementRequest(
                delivery.DeliveryId,
                IsAck: false,
                NackAction: ClientNackAction.DeadLetter,
                DeadLetterReason: DeadLetterReason.UnhandledMessageType,
                ExceptionType: typeof(InvalidOperationException).FullName,
                FaultMessage: $"No consumer registered on endpoint '{endpoint.EndpointName}' for message type '{envelope.MessageType}'.");
        }

        int currentRedeliveryAttempt = ResolveRedeliveryAttempt(envelope, delivery.BrokerInfo);
        List<Type> combinedFilters = [.. _config.GlobalConsumeFilterTypes, .. endpoint.EndpointConsumeFilterTypes];
        RetryPolicyDefinition immediatePolicy = endpoint.ImmediateRetryPolicy;
        RetryPolicyDefinition delayedPolicy = endpoint.DelayedRedeliveryPolicy;

        int retryAttempt = 0;

        while (true)
        {
            var bufferedSends = new List<OutgoingTransportMessage>();
            var bufferedPublishes = new List<OutgoingTransportMessage>();
            var responseSlot = new BufferedResponseSlot();
            var bufferLock = new Lock();

            ServiceBrokerReceiveInfo attemptBrokerInfo = delivery.BrokerInfo with
            {
                RetryAttempt = retryAttempt,
                RedeliveryAttempt = currentRedeliveryAttempt,
            };

            await using AsyncServiceScope scope = _scopeFactory.CreateAsyncScope();
            try
            {
                foreach (IGrouping<Type, ConsumerMessageBinding> byMessageType in matchedBindings.GroupBy(static b => b.MessageType))
                {
                    DispatchTypedDelegate dispatch = DispatchDelegateCache.GetOrAdd(
                        byMessageType.Key,
                        static messageType => DispatchTypedMethod.MakeGenericMethod(messageType).CreateDelegate<DispatchTypedDelegate>());

                    await dispatch(
                        this,
                        scope.ServiceProvider,
                        envelope,
                        attemptBrokerInfo,
                        byMessageType.Select(static b => b.ConsumerType).ToArray(),
                        combinedFilters,
                        bufferedSends,
                        bufferedPublishes,
                        responseSlot,
                        bufferLock,
                        delivery.ExpectsResponse,
                        cancellationToken).ConfigureAwait(false);
                }

                ServiceBrokerMetrics.RecordMessageConsumed(
                    endpoint.EndpointName,
                    ServiceBrokerDiagnostics.Outcomes.Ack,
                    _timeProvider.GetElapsedTime(startTimestamp).TotalMilliseconds);

                return new DeliverySettlementRequest(
                    delivery.DeliveryId,
                    IsAck: true,
                    DownstreamSends: bufferedSends,
                    DownstreamPublishes: bufferedPublishes,
                    ResponseEnvelopeBytes: responseSlot.EnvelopeBytes);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                // Discard buffered messages and propagate cancellation so Service rolls back cleanly
                bufferedSends.Clear();
                bufferedPublishes.Clear();
                responseSlot.Clear();
                throw;
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // Discard all buffered downstream sends/publishes/responses from failed attempt (FR-036)
                bufferedSends.Clear();
                bufferedPublishes.Clear();
                responseSlot.Clear();

                Exception unwrapped = UnwrapInvocationException(ex);
                bool isDeserializationFailure = unwrapped is MessageSerializationException;

                // Tier 1: Immediate in-process retry within active broker delivery lease
                if (!isDeserializationFailure
                    && immediatePolicy.ShouldRetry(unwrapped)
                    && immediatePolicy.TryGetDelay(retryAttempt, out TimeSpan immediateDelay))
                {
                    retryAttempt++;
                    consumeActivity?.SetTag(ServiceBrokerDiagnostics.Tags.ServiceBrokerRetryAttempt, retryAttempt);
                    ServiceBrokerMetrics.RecordMessageRetried(endpoint.EndpointName, ServiceBrokerDiagnostics.RetryTiers.Immediate);
                    LogImmediateRetryScheduled(
                        _logger,
                        endpoint.EndpointName,
                        envelope.MessageId,
                        retryAttempt,
                        (int)immediateDelay.TotalMilliseconds,
                        unwrapped.GetType().Name);

                    if (immediateDelay > TimeSpan.Zero)
                    {
                        await Task.Delay(immediateDelay, _timeProvider, cancellationToken).ConfigureAwait(false);
                    }

                    continue;
                }

                ServiceBrokerDiagnostics.RecordException(consumeActivity, unwrapped);

                // Request/Response fault fast-path (FR-031)
                if (delivery.ExpectsResponse)
                {
                    ServiceBrokerMetrics.RecordMessageConsumed(
                        endpoint.EndpointName,
                        ServiceBrokerDiagnostics.Outcomes.Fault,
                        _timeProvider.GetElapsedTime(startTimestamp).TotalMilliseconds);

                    return new DeliverySettlementRequest(
                        delivery.DeliveryId,
                        IsAck: false,
                        NackAction: ClientNackAction.RequestFault,
                        ExceptionType: unwrapped.GetType().FullName,
                        FaultMessage: TruncateMessage(SensitiveDataRedactor.ScrubSecrets(unwrapped.Message)),
                        StackTrace: _config.Options.IncludeExceptionDetailsInFaults && unwrapped.StackTrace is not null
                            ? SensitiveDataRedactor.ScrubSecrets(unwrapped.StackTrace)
                            : null,
                        RetryAttempts: retryAttempt);
                }

                // Tier 2: Native SQL Server BEGIN CONVERSATION TIMER delayed redelivery (FR-037)
                if (!isDeserializationFailure
                    && delayedPolicy.ShouldRetry(unwrapped)
                    && delayedPolicy.TryGetDelay(currentRedeliveryAttempt, out TimeSpan delayedWait))
                {
                    int delaySeconds = Math.Max(ServiceBrokerClientDefaults.MinDelayedRedeliverySeconds, (int)Math.Ceiling(delayedWait.TotalSeconds));
                    ServiceBrokerMetrics.RecordMessageConsumed(
                        endpoint.EndpointName,
                        ServiceBrokerDiagnostics.Outcomes.DelayedRedelivery,
                        _timeProvider.GetElapsedTime(startTimestamp).TotalMilliseconds);

                    return new DeliverySettlementRequest(
                        delivery.DeliveryId,
                        IsAck: false,
                        NackAction: ClientNackAction.DelayedRedelivery,
                        ExceptionType: unwrapped.GetType().FullName,
                        FaultMessage: TruncateMessage(SensitiveDataRedactor.ScrubSecrets(unwrapped.Message)),
                        RetryAttempts: retryAttempt,
                        DelaySeconds: delaySeconds);
                }

                // Tier 4: Terminal Dead-Letter Queue routing (FR-038)
                DeadLetterReason reason;
                if (isDeserializationFailure)
                {
                    reason = DeadLetterReason.DeserializationFailed;
                }
                else
                {
                    bool isRetryableByAnyPolicy = immediatePolicy.ShouldRetry(unwrapped) || delayedPolicy.ShouldRetry(unwrapped);
                    reason = isRetryableByAnyPolicy && (retryAttempt > 0 || currentRedeliveryAttempt > 0)
                        ? DeadLetterReason.RetryExhausted
                        : DeadLetterReason.NonRetryableException;
                }

                consumeActivity?.SetTag(ServiceBrokerDiagnostics.Tags.ServiceBrokerDlqReason, reason.ToString());
                ServiceBrokerMetrics.RecordMessageConsumed(
                    endpoint.EndpointName,
                    ServiceBrokerDiagnostics.Outcomes.DeadLetter,
                    _timeProvider.GetElapsedTime(startTimestamp).TotalMilliseconds);

                return new DeliverySettlementRequest(
                    delivery.DeliveryId,
                    IsAck: false,
                    NackAction: ClientNackAction.DeadLetter,
                    DeadLetterReason: reason,
                    ExceptionType: unwrapped.GetType().FullName,
                    FaultMessage: TruncateMessage(SensitiveDataRedactor.ScrubSecrets(unwrapped.Message)),
                    StackTrace: _config.Options.IncludeStackTraceInDeadLetters && unwrapped.StackTrace is not null
                        ? SensitiveDataRedactor.ScrubSecrets(unwrapped.StackTrace)
                        : null,
                    RetryAttempts: retryAttempt);
            }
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
        Lock bufferLock,
        bool expectsResponse,
        CancellationToken cancellationToken)
        where TMessage : class
    {
        // Support polymorphic interface & base-class dispatch (FR-028): deserialize concrete registered CLR type when assignable
        TMessage payload = PolymorphicPayloadDeserializer.Deserialize<TMessage>(envelope, _registry, _serializer);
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
            cancellationToken,
            bufferLock);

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

    private static int ResolveRedeliveryAttempt(MessageEnvelope envelope, ServiceBrokerReceiveInfo brokerInfo)
    {
        if (envelope.Headers.TryGetValue(ServiceBrokerHeaders.RedeliveryCount, out string? raw)
            && int.TryParse(raw, NumberStyles.Integer, CultureInfo.InvariantCulture, out int headerCount)
            && headerCount >= 0)
        {
            return Math.Max(headerCount, brokerInfo.RedeliveryAttempt);
        }

        return brokerInfo.RedeliveryAttempt;
    }

    private static Exception UnwrapInvocationException(Exception ex) =>
        ex is TargetInvocationException { InnerException: { } inner } ? inner : ex;

    private static string TruncateMessage(string message) =>
        message.Length <= FaultMetadata.MaxFaultMessageLength ? message : message[..FaultMetadata.MaxFaultMessageLength];

    [LoggerMessage(
        EventId = 2001,
        EventName = "ImmediateRetryScheduled",
        Level = LogLevel.Warning,
        Message = "Consumer on endpoint '{EndpointName}' failed message {MessageId} ({ExceptionType}); scheduling immediate retry attempt {Attempt} in {DelayMs} ms.")]
    private static partial void LogImmediateRetryScheduled(ILogger logger, string endpointName, Guid messageId, int attempt, int delayMs, string exceptionType);

    [LoggerMessage(
        EventId = 2010,
        Level = LogLevel.Warning,
        Message = "No consumer registered on endpoint '{EndpointName}' for message {MessageId} of type '{MessageType}'; discarding per UnhandledMessagePolicy.")]
    private static partial void LogUnhandledMessage(ILogger logger, string endpointName, Guid messageId, string messageType);

    [LoggerMessage(
        EventId = 2011,
        EventName = "MessageExpiredDiscarded",
        Level = LogLevel.Warning,
        Message = "Message {MessageId} of type '{MessageType}' on endpoint '{EndpointName}' expired at {ExpiresAtUtc:O} and was discarded per ExpiredMessagePolicy.")]
    private static partial void LogExpiredMessageDiscarded(ILogger logger, string endpointName, Guid messageId, string messageType, DateTimeOffset expiresAtUtc);
}
