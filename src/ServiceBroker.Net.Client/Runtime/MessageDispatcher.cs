using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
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
        AttemptDispatchContext context,
        CancellationToken cancellationToken);

    private readonly record struct AttemptDispatchContext(
        MessageEnvelope Envelope,
        ServiceBrokerReceiveInfo BrokerInfo,
        IReadOnlyList<Type> ConsumerTypes,
        IReadOnlyList<Type> FilterTypes,
        AtomicOutgoingBuffer OutgoingBuffer,
        bool ExpectsResponse);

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

    public Task<DeliverySettlementRequest> DispatchAsync(
        ClientEndpointRegistration endpoint,
        ReceivedClientDelivery delivery,
        CancellationToken cancellationToken)
    {
        long startTimestamp = _timeProvider.GetTimestamp();
        ServiceBrokerMetrics.RecordMessageReceived(endpoint.EndpointName, ServiceBrokerDiagnostics.Components.Client);

        if (!TryDeserializeEnvelope(
                endpoint,
                delivery,
                startTimestamp,
                out MessageEnvelope? envelope,
                out DeliverySettlementRequest? deserializationFailure))
        {
            return Task.FromResult(deserializationFailure);
        }

        Activity? consumeActivity = ServiceBrokerDiagnostics.StartClientConsumeActivity(
            endpoint.EndpointName,
            envelope,
            delivery.BrokerInfo,
            delivery.EnvelopeJsonUtf8.Length);

        try
        {
            if (EvaluateExpiredMessage(endpoint, delivery, envelope, consumeActivity, startTimestamp) is { } expiredSettlement)
            {
                consumeActivity?.Dispose();
                return Task.FromResult(expiredSettlement);
            }

            if (EvaluateUnhandledMessage(endpoint, delivery, envelope, startTimestamp, out List<ConsumerMessageBinding> matchedBindings) is { } unhandledSettlement)
            {
                consumeActivity?.Dispose();
                return Task.FromResult(unhandledSettlement);
            }

            return ExecuteAttemptWithRetriesAsync(
                endpoint,
                delivery,
                envelope,
                matchedBindings,
                consumeActivity,
                startTimestamp,
                cancellationToken);
        }
        catch
        {
            consumeActivity?.Dispose();
            throw;
        }
    }

    private bool TryDeserializeEnvelope(
        ClientEndpointRegistration endpoint,
        ReceivedClientDelivery delivery,
        long startTimestamp,
        [NotNullWhen(true)] out MessageEnvelope? envelope,
        [NotNullWhen(false)] out DeliverySettlementRequest? failureSettlement)
    {
        try
        {
            MessageEnvelope deserialized = _serializer.DeserializeEnvelope(delivery.EnvelopeJsonUtf8);
            envelope = _upcasterPipeline.UpcastIfNeeded(deserialized);
            failureSettlement = null;
            return true;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException and not OperationCanceledException)
        {
            ServiceBrokerMetrics.RecordMessageConsumed(
                endpoint.EndpointName,
                ServiceBrokerDiagnostics.Outcomes.DeadLetter,
                _timeProvider.GetElapsedTime(startTimestamp).TotalMilliseconds);

            envelope = null;
            failureSettlement = DeliveryFailureSettlementFactory.CreateEnvelopeDeserializationFailure(delivery.DeliveryId, ex);
            return false;
        }
    }

    private DeliverySettlementRequest? EvaluateExpiredMessage(
        ClientEndpointRegistration endpoint,
        ReceivedClientDelivery delivery,
        MessageEnvelope envelope,
        Activity? consumeActivity,
        long startTimestamp)
    {
        // Enforce per-message TTL expiration before invoking any consumer (FR-044)
        if (envelope.ExpiresAt is not { } expiresAt || expiresAt > _timeProvider.GetUtcNow())
        {
            return null;
        }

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

    private DeliverySettlementRequest? EvaluateUnhandledMessage(
        ClientEndpointRegistration endpoint,
        ReceivedClientDelivery delivery,
        MessageEnvelope envelope,
        long startTimestamp,
        out List<ConsumerMessageBinding> matchedBindings)
    {
        matchedBindings = endpoint.ConsumerBindings
            .Where(b => envelope.MessageTypes.Contains(b.MessageTypeUrn, StringComparer.Ordinal)
                || string.Equals(envelope.MessageType, b.MessageTypeUrn, StringComparison.Ordinal))
            .ToList();

        if (matchedBindings.Count > 0)
        {
            return null;
        }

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

    private async Task<DeliverySettlementRequest> ExecuteAttemptWithRetriesAsync(
        ClientEndpointRegistration endpoint,
        ReceivedClientDelivery delivery,
        MessageEnvelope envelope,
        List<ConsumerMessageBinding> matchedBindings,
        Activity? consumeActivity,
        long startTimestamp,
        CancellationToken cancellationToken)
    {
        using Activity? activityScope = consumeActivity;

        int currentRedeliveryAttempt = ResolveRedeliveryAttempt(envelope, delivery.BrokerInfo);
        IReadOnlyList<Type> combinedFilters = CombineConsumeFilters(endpoint);
        Type[]? singleConsumerTypes = matchedBindings.Count == 1 ? [matchedBindings[0].ConsumerType] : null;
        (Type MessageType, Type[] ConsumerTypes)[]? consumerGroups = singleConsumerTypes is null
            ? GroupConsumersByMessageType(matchedBindings)
            : null;
        RetryPolicyDefinition immediatePolicy = endpoint.ImmediateRetryPolicy;
        RetryPolicyDefinition delayedPolicy = endpoint.DelayedRedeliveryPolicy;

        int retryAttempt = 0;

        while (true)
        {
            var outgoingBuffer = new AtomicOutgoingBuffer(_config.Options.MaxBatchPayloadBytes);

            ServiceBrokerReceiveInfo attemptBrokerInfo = delivery.BrokerInfo with
            {
                RetryAttempt = retryAttempt,
                RedeliveryAttempt = currentRedeliveryAttempt,
            };

            await using AsyncServiceScope scope = _scopeFactory.CreateAsyncScope();
            try
            {
                if (singleConsumerTypes is not null)
                {
                    await DispatchMessageGroupAsync(
                        scope.ServiceProvider,
                        envelope,
                        attemptBrokerInfo,
                        matchedBindings[0].MessageType,
                        singleConsumerTypes,
                        combinedFilters,
                        outgoingBuffer,
                        delivery.ExpectsResponse,
                        cancellationToken).ConfigureAwait(false);
                }
                else if (consumerGroups is not null)
                {
                    foreach ((Type messageType, Type[] consumerTypes) in consumerGroups)
                    {
                        await DispatchMessageGroupAsync(
                            scope.ServiceProvider,
                            envelope,
                            attemptBrokerInfo,
                            messageType,
                            consumerTypes,
                            combinedFilters,
                            outgoingBuffer,
                            delivery.ExpectsResponse,
                            cancellationToken).ConfigureAwait(false);
                    }
                }

                ServiceBrokerMetrics.RecordMessageConsumed(
                    endpoint.EndpointName,
                    ServiceBrokerDiagnostics.Outcomes.Ack,
                    _timeProvider.GetElapsedTime(startTimestamp).TotalMilliseconds);

                return outgoingBuffer.CreateAckSettlement(delivery.DeliveryId);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                // Discard buffered messages and propagate cancellation so Service rolls back cleanly
                outgoingBuffer.Clear();
                throw;
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // Discard all buffered downstream sends/publishes/responses from failed attempt (FR-036)
                outgoingBuffer.Clear();

                Exception unwrapped = UnwrapInvocationException(ex);

                // Tier 1: Immediate in-process retry within active broker delivery lease
                if (unwrapped is not MessageSerializationException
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
                        (long)immediateDelay.TotalMilliseconds,
                        unwrapped.GetType().Name);

                    if (immediateDelay > TimeSpan.Zero)
                    {
                        await Task.Delay(immediateDelay, _timeProvider, cancellationToken).ConfigureAwait(false);
                    }

                    continue;
                }

                ServiceBrokerDiagnostics.RecordException(consumeActivity, unwrapped);

                (DeliverySettlementRequest settlement, string metricOutcome) = DeliveryFailureSettlementFactory.CreateTerminalFailure(
                    delivery.DeliveryId,
                    delivery.ExpectsResponse,
                    unwrapped,
                    immediatePolicy,
                    delayedPolicy,
                    retryAttempt,
                    currentRedeliveryAttempt,
                    _config.Options);

                if (settlement.NackAction == ClientNackAction.DeadLetter && settlement.DeadLetterReason is { } dlqReason)
                {
                    consumeActivity?.SetTag(ServiceBrokerDiagnostics.Tags.ServiceBrokerDlqReason, dlqReason.ToString());
                }

                ServiceBrokerMetrics.RecordMessageConsumed(
                    endpoint.EndpointName,
                    metricOutcome,
                    _timeProvider.GetElapsedTime(startTimestamp).TotalMilliseconds);

                return settlement;
            }
        }
    }

    private async Task DispatchTypedAsync<TMessage>(
        IServiceProvider scopedProvider,
        AttemptDispatchContext context,
        CancellationToken cancellationToken)
        where TMessage : class
    {
        // Support polymorphic interface & base-class dispatch (FR-028): deserialize concrete registered CLR type when assignable
        TMessage payload = PolymorphicPayloadDeserializer.Deserialize<TMessage>(context.Envelope, _registry, _serializer);
        var consumeContext = new ClientConsumeContext<TMessage>(
            payload,
            context.Envelope,
            context.BrokerInfo,
            scopedProvider,
            _config,
            _registry,
            _serializer,
            _timeProvider,
            context.OutgoingBuffer,
            context.ExpectsResponse,
            cancellationToken);

        ConsumeContextAccessor accessor = scopedProvider.GetRequiredService<ConsumeContextAccessor>();
        ConsumeContext? previous = accessor.Current;
        accessor.Current = consumeContext;
        try
        {
            await FilterPipelineExecutor.ExecuteConsumeFiltersAsync(
                scopedProvider,
                context.FilterTypes,
                consumeContext,
                async (_, ct) =>
                {
                    foreach (Type consumerType in context.ConsumerTypes)
                    {
                        var consumer = (IConsumer<TMessage>)scopedProvider.GetRequiredService(consumerType);
                        await consumer.ConsumeAsync(consumeContext, ct).ConfigureAwait(false);
                    }
                },
                cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            accessor.Current = previous;
        }
    }

    private Task DispatchMessageGroupAsync(
        IServiceProvider scopedProvider,
        MessageEnvelope envelope,
        ServiceBrokerReceiveInfo brokerInfo,
        Type messageType,
        Type[] consumerTypes,
        IReadOnlyList<Type> filterTypes,
        AtomicOutgoingBuffer outgoingBuffer,
        bool expectsResponse,
        CancellationToken cancellationToken)
    {
        DispatchTypedDelegate dispatch = DispatchDelegateCache.GetOrAdd(
            messageType,
            static type => DispatchTypedMethod.MakeGenericMethod(type).CreateDelegate<DispatchTypedDelegate>());

        var context = new AttemptDispatchContext(
            envelope,
            brokerInfo,
            consumerTypes,
            filterTypes,
            outgoingBuffer,
            expectsResponse);

        return dispatch(this, scopedProvider, context, cancellationToken);
    }

    private IReadOnlyList<Type> CombineConsumeFilters(ClientEndpointRegistration endpoint)
    {
        IReadOnlyList<Type> globalFilters = _config.GlobalConsumeFilterTypes;
        IReadOnlyList<Type> endpointFilters = endpoint.EndpointConsumeFilterTypes;
        if (endpointFilters.Count == 0)
        {
            return globalFilters;
        }

        if (globalFilters.Count == 0)
        {
            return endpointFilters;
        }

        return [.. globalFilters, .. endpointFilters];
    }

    private static (Type MessageType, Type[] ConsumerTypes)[] GroupConsumersByMessageType(
        List<ConsumerMessageBinding> matchedBindings)
    {
        var byMessageType = new Dictionary<Type, List<Type>>();
        foreach (ConsumerMessageBinding binding in matchedBindings)
        {
            if (!byMessageType.TryGetValue(binding.MessageType, out List<Type>? consumers))
            {
                consumers = [];
                byMessageType[binding.MessageType] = consumers;
            }

            consumers.Add(binding.ConsumerType);
        }

        var groups = new (Type MessageType, Type[] ConsumerTypes)[byMessageType.Count];
        int index = 0;
        foreach ((Type messageType, List<Type> consumers) in byMessageType)
        {
            groups[index++] = (messageType, [.. consumers]);
        }

        return groups;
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

    [LoggerMessage(
        EventId = 2001,
        EventName = "ImmediateRetryScheduled",
        Level = LogLevel.Warning,
        Message = "Consumer on endpoint '{EndpointName}' failed message {MessageId} ({ExceptionType}); scheduling immediate retry attempt {Attempt} in {DelayMs} ms.")]
    private static partial void LogImmediateRetryScheduled(ILogger logger, string endpointName, Guid messageId, int attempt, long delayMs, string exceptionType);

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
