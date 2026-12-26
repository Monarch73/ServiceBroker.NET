using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Resilience;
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

    private sealed class CapturedFaultPayload
    {
        public object? Payload { get; set; }
        public Type? PayloadType { get; set; }
    }

    private readonly record struct AttemptDispatchContext(
        string EndpointName,
        MessageEnvelope Envelope,
        ServiceBrokerReceiveInfo BrokerInfo,
        IReadOnlyList<Type> ConsumerTypes,
        IReadOnlyList<Type> FilterTypes,
        AtomicOutgoingBuffer OutgoingBuffer,
        bool ExpectsResponse,
        CircuitBreakerGate? CircuitBreaker,
        CapturedFaultPayload CapturedPayload);

    private readonly record struct RetryExecutionPlan(
        int CurrentRedeliveryAttempt,
        IReadOnlyList<Type> CombinedFilters,
        Type? SingleMessageType,
        Type[]? SingleConsumerTypes,
        (Type MessageType, Type[] ConsumerTypes)[]? ConsumerGroups,
        RetryPolicyDefinition ImmediatePolicy,
        RetryPolicyDefinition DelayedPolicy);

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
    private readonly OutgoingMessagePipeline _outgoingPipeline;
    private readonly EndpointResilienceRegistry? _resilienceRegistry;
    private readonly BrokerObserverHub? _observerHub;
    private readonly FaultEventFactory _faultEventFactory;

    public MessageDispatcher(
        IServiceScopeFactory scopeFactory,
        ClientConfigurationSnapshot config,
        MessageTypeRegistry registry,
        IMessageSerializer serializer,
        MessageUpcasterPipeline upcasterPipeline,
        ILogger<MessageDispatcher> logger,
        TimeProvider? timeProvider = null,
        OutgoingMessagePipeline? outgoingPipeline = null,
        EndpointResilienceRegistry? resilienceRegistry = null,
        BrokerObserverHub? observerHub = null,
        FaultEventFactory? faultEventFactory = null)
    {
        ArgumentNullException.ThrowIfNull(scopeFactory);
        ArgumentNullException.ThrowIfNull(config);
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentNullException.ThrowIfNull(upcasterPipeline);
        ArgumentNullException.ThrowIfNull(logger);

        _scopeFactory = scopeFactory;
        _config = config;
        _registry = registry;
        _serializer = serializer;
        _upcasterPipeline = upcasterPipeline;
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _outgoingPipeline = outgoingPipeline ?? new OutgoingMessagePipeline(scopeFactory, config, registry, serializer, _timeProvider, observerHub);
        _resilienceRegistry = resilienceRegistry;
        _observerHub = observerHub;
        _faultEventFactory = faultEventFactory ?? new FaultEventFactory(
            config,
            registry,
            serializer,
            Microsoft.Extensions.Logging.Abstractions.NullLogger<FaultEventFactory>.Instance,
            _timeProvider,
            observerHub);
    }

    public async Task<DeliverySettlementRequest> DispatchAsync(
        ClientEndpointRegistration endpoint,
        ReceivedClientDelivery delivery,
        CancellationToken cancellationToken)
    {
        DeliveryDispatchResult result = await DispatchWithOutcomeAsync(endpoint, delivery, cancellationToken).ConfigureAwait(false);
        return result.Settlement;
    }

    public Task<DeliveryDispatchResult> DispatchWithOutcomeAsync(
        ClientEndpointRegistration endpoint,
        ReceivedClientDelivery delivery,
        CancellationToken cancellationToken,
        CancellationToken stopAcceptingToken = default)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        ArgumentNullException.ThrowIfNull(delivery);

        if (_observerHub is { HasReceiveObservers: true } hub)
        {
            return DispatchWithReceiveObserverAsync(endpoint, delivery, hub, cancellationToken, stopAcceptingToken);
        }

        return DispatchCoreAsync(endpoint, delivery, receiveObserver: null, receiveContext: null, cancellationToken, stopAcceptingToken);
    }

    private async Task<DeliveryDispatchResult> DispatchWithReceiveObserverAsync(
        ClientEndpointRegistration endpoint,
        ReceivedClientDelivery delivery,
        BrokerObserverHub receiveObserver,
        CancellationToken cancellationToken,
        CancellationToken stopAcceptingToken)
    {
        var receiveContext = new ReceiveContext
        {
            EndpointName = endpoint.EndpointName,
            BrokerInfo = delivery.BrokerInfo,
            Body = delivery.EnvelopeJsonUtf8,
            Envelope = null,
            ExpectsResponse = delivery.ExpectsResponse,
            ReceivedAt = _timeProvider.GetUtcNow(),
            Elapsed = TimeSpan.Zero,
            CancellationToken = cancellationToken,
        };

        await receiveObserver.PreReceiveAsync(receiveContext, cancellationToken).ConfigureAwait(false);
        return await DispatchCoreAsync(endpoint, delivery, receiveObserver, receiveContext, cancellationToken, stopAcceptingToken)
            .ConfigureAwait(false);
    }

    private async Task<DeliveryDispatchResult> DispatchCoreAsync(
        ClientEndpointRegistration endpoint,
        ReceivedClientDelivery delivery,
        BrokerObserverHub? receiveObserver,
        ReceiveContext? receiveContext,
        CancellationToken cancellationToken,
        CancellationToken stopAcceptingToken)
    {
        long startTimestamp = _timeProvider.GetTimestamp();
        ServiceBrokerMetrics.RecordMessageReceived(endpoint.MetricEndpointName, ServiceBrokerDiagnostics.Components.Client);

        if (!TryDeserializeEnvelope(
                endpoint,
                delivery,
                startTimestamp,
                out MessageEnvelope? envelope,
                out DeliverySettlementRequest? deserializationFailure,
                out Exception? deserializationException))
        {
            if (receiveObserver is not null && receiveContext is not null)
            {
                ReceiveContext faultContext = receiveContext with
                {
                    Envelope = null,
                    Elapsed = _timeProvider.GetElapsedTime(startTimestamp),
                };
                await receiveObserver.ReceiveFaultAsync(faultContext, deserializationException, cancellationToken).ConfigureAwait(false);
            }

            return new DeliveryDispatchResult(deserializationFailure, ResilienceOutcome.Ignored);
        }

        ReceiveContext? enrichedReceiveContext = receiveContext is not null
            ? receiveContext with { Envelope = envelope }
            : null;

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
                if (receiveObserver is not null && enrichedReceiveContext is not null)
                {
                    await receiveObserver.PostReceiveAsync(
                        enrichedReceiveContext with { Elapsed = _timeProvider.GetElapsedTime(startTimestamp) },
                        cancellationToken).ConfigureAwait(false);
                }

                return new DeliveryDispatchResult(expiredSettlement, ResilienceOutcome.Ignored);
            }

            if (!TryMatchBindings(
                    endpoint,
                    envelope,
                    out ConsumerMessageBinding? singleBinding,
                    out List<ConsumerMessageBinding>? multipleBindings))
            {
                consumeActivity?.Dispose();
                DeliverySettlementRequest unhandledSettlement = SettleUnhandledMessage(endpoint, delivery, envelope, startTimestamp);
                if (receiveObserver is not null && enrichedReceiveContext is not null)
                {
                    await receiveObserver.PostReceiveAsync(
                        enrichedReceiveContext with { Elapsed = _timeProvider.GetElapsedTime(startTimestamp) },
                        cancellationToken).ConfigureAwait(false);
                }

                return new DeliveryDispatchResult(unhandledSettlement, ResilienceOutcome.Ignored);
            }

            EndpointResiliencePipeline resiliencePipeline = _resilienceRegistry?.GetForEndpoint(endpoint.EndpointName)
                ?? EndpointResiliencePipeline.Empty;

            (DeliveryDispatchResult result, Exception? terminalException) = await ExecuteAttemptWithRetriesAsync(
                endpoint,
                delivery,
                envelope,
                singleBinding,
                multipleBindings,
                resiliencePipeline,
                consumeActivity,
                startTimestamp,
                cancellationToken,
                stopAcceptingToken).ConfigureAwait(false);

            if (receiveObserver is not null && enrichedReceiveContext is not null)
            {
                ReceiveContext completedContext = enrichedReceiveContext with
                {
                    Elapsed = _timeProvider.GetElapsedTime(startTimestamp),
                };

                if (terminalException is not null)
                {
                    await receiveObserver.ReceiveFaultAsync(completedContext, terminalException, cancellationToken).ConfigureAwait(false);
                }
                else
                {
                    await receiveObserver.PostReceiveAsync(completedContext, cancellationToken).ConfigureAwait(false);
                }
            }

            return result;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested || stopAcceptingToken.IsCancellationRequested)
        {
            consumeActivity?.Dispose();
            throw;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            consumeActivity?.Dispose();
            if (receiveObserver is not null && enrichedReceiveContext is not null)
            {
                await receiveObserver.ReceiveFaultAsync(
                    enrichedReceiveContext with { Elapsed = _timeProvider.GetElapsedTime(startTimestamp) },
                    ex,
                    cancellationToken).ConfigureAwait(false);
            }

            throw;
        }
    }

    private bool TryDeserializeEnvelope(
        ClientEndpointRegistration endpoint,
        ReceivedClientDelivery delivery,
        long startTimestamp,
        [NotNullWhen(true)] out MessageEnvelope? envelope,
        [NotNullWhen(false)] out DeliverySettlementRequest? failureSettlement,
        [NotNullWhen(false)] out Exception? failureException)
    {
        try
        {
            MessageEnvelope deserialized = _serializer.DeserializeEnvelope(delivery.EnvelopeJsonUtf8);
            envelope = _upcasterPipeline.UpcastIfNeeded(deserialized);
            failureSettlement = null;
            failureException = null;
            return true;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException and not OperationCanceledException)
        {
            ServiceBrokerMetrics.RecordMessageConsumed(
                endpoint.MetricEndpointName,
                ServiceBrokerDiagnostics.Outcomes.DeadLetter,
                _timeProvider.GetElapsedTime(startTimestamp).TotalMilliseconds);

            envelope = null;
            failureSettlement = DeliverySettlementFactory.CreateEnvelopeDeserializationFailure(delivery.DeliveryId, ex);
            failureException = ex;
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

        (DeliverySettlementRequest settlement, string metricOutcome) = DeliverySettlementFactory.CreateExpiredMessage(
            delivery.DeliveryId,
            envelope.MessageId,
            expiresAt,
            endpoint.ExpiredMessagePolicy);

        if (endpoint.ExpiredMessagePolicy == ExpiredMessagePolicy.MoveToDeadLetter)
        {
            consumeActivity?.SetTag(ServiceBrokerDiagnostics.Tags.ServiceBrokerDlqReason, DeadLetterReason.MessageExpired.ToString());
        }
        else
        {
            LogExpiredMessageDiscarded(_logger, endpoint.EndpointName, envelope.MessageId, envelope.MessageType, expiresAt);
        }

        ServiceBrokerMetrics.RecordMessageConsumed(
            endpoint.MetricEndpointName,
            metricOutcome,
            _timeProvider.GetElapsedTime(startTimestamp).TotalMilliseconds);

        return settlement;
    }

    private static bool TryMatchBindings(
        ClientEndpointRegistration endpoint,
        MessageEnvelope envelope,
        [NotNullWhen(true)] out ConsumerMessageBinding? singleBinding,
        out List<ConsumerMessageBinding>? multipleBindings)
    {
        singleBinding = null;
        multipleBindings = null;

        IReadOnlyList<ConsumerMessageBinding> bindings = endpoint.ConsumerBindings;
        for (int i = 0; i < bindings.Count; i++)
        {
            ConsumerMessageBinding binding = bindings[i];
            if (!MessageEnvelopeMatcher.MatchesMessageType(envelope, binding.MessageTypeUrn))
            {
                continue;
            }

            if (singleBinding is null)
            {
                singleBinding = binding;
            }
            else
            {
                multipleBindings ??= [singleBinding];
                multipleBindings.Add(binding);
            }
        }

        return singleBinding is not null;
    }

    private DeliverySettlementRequest SettleUnhandledMessage(
        ClientEndpointRegistration endpoint,
        ReceivedClientDelivery delivery,
        MessageEnvelope envelope,
        long startTimestamp)
    {
        if (endpoint.UnhandledMessagePolicy == UnhandledMessagePolicy.LogAndDiscard)
        {
            LogUnhandledMessage(_logger, endpoint.EndpointName, envelope.MessageId, envelope.MessageType);
        }

        (DeliverySettlementRequest settlement, string metricOutcome) = DeliverySettlementFactory.CreateUnhandledMessage(
            delivery.DeliveryId,
            endpoint.EndpointName,
            envelope.MessageType,
            endpoint.UnhandledMessagePolicy);

        ServiceBrokerMetrics.RecordMessageConsumed(
            endpoint.MetricEndpointName,
            metricOutcome,
            _timeProvider.GetElapsedTime(startTimestamp).TotalMilliseconds);

        return settlement;
    }

    private async Task<(DeliveryDispatchResult Result, Exception? TerminalException)> ExecuteAttemptWithRetriesAsync(
        ClientEndpointRegistration endpoint,
        ReceivedClientDelivery delivery,
        MessageEnvelope envelope,
        ConsumerMessageBinding singleBinding,
        List<ConsumerMessageBinding>? multipleBindings,
        EndpointResiliencePipeline resiliencePipeline,
        Activity? consumeActivity,
        long startTimestamp,
        CancellationToken cancellationToken,
        CancellationToken stopAcceptingToken)
    {
        using Activity? activityScope = consumeActivity;

        RetryExecutionPlan plan = BuildRetryExecutionPlan(
            endpoint,
            envelope,
            delivery.BrokerInfo,
            singleBinding,
            multipleBindings);

        int retryAttempt = 0;

        while (true)
        {
            // Layer 4: acquire rate-limit permit BEFORE creating AsyncServiceScope (no held DB tx)
            // and INSIDE Tier 1 immediate retry loop; skip when CircuitBreaker is already Open so
            // fast-failed messages do not consume permits. Cancel immediately on stopAcceptingToken
            // so deliveries not yet inside a consumer do not stall graceful shutdown.
            if (resiliencePipeline.RateLimiter is { } rateLimiter
                && !(resiliencePipeline.CircuitBreaker?.IsCurrentlyOpen() ?? false))
            {
                if (stopAcceptingToken.CanBeCanceled)
                {
                    using var acquireCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, stopAcceptingToken);
                    await rateLimiter.AcquireAsync(acquireCts.Token).ConfigureAwait(false);
                }
                else
                {
                    await rateLimiter.AcquireAsync(cancellationToken).ConfigureAwait(false);
                }
            }

            var capturedPayload = new CapturedFaultPayload();
            try
            {
                DeliverySettlementRequest ack = await ExecuteSingleAttemptAsync(
                    endpoint,
                    delivery,
                    envelope,
                    plan,
                    resiliencePipeline.CircuitBreaker,
                    retryAttempt,
                    startTimestamp,
                    capturedPayload,
                    cancellationToken).ConfigureAwait(false);

                return (new DeliveryDispatchResult(ack, ResilienceOutcome.Success), TerminalException: null);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                Exception unwrapped = UnwrapInvocationException(ex);

                if (await TryScheduleImmediateRetryAsync(
                        endpoint,
                        envelope.MessageId,
                        unwrapped,
                        plan.ImmediatePolicy,
                        consumeActivity,
                        retryAttempt,
                        cancellationToken).ConfigureAwait(false))
                {
                    retryAttempt++;
                    continue;
                }

                DeliveryDispatchResult terminalResult = await SettleTerminalFailureAsync(
                    endpoint,
                    delivery,
                    envelope,
                    unwrapped,
                    plan,
                    resiliencePipeline.KillSwitch,
                    consumeActivity,
                    retryAttempt,
                    startTimestamp,
                    capturedPayload,
                    cancellationToken).ConfigureAwait(false);

                return (terminalResult, unwrapped);
            }
        }
    }

    private RetryExecutionPlan BuildRetryExecutionPlan(
        ClientEndpointRegistration endpoint,
        MessageEnvelope envelope,
        ServiceBrokerReceiveInfo brokerInfo,
        ConsumerMessageBinding singleBinding,
        List<ConsumerMessageBinding>? multipleBindings)
    {
        int currentRedeliveryAttempt = ResolveRedeliveryAttempt(envelope, brokerInfo);
        IReadOnlyList<Type> combinedFilters = CombineConsumeFilters(endpoint);

        if (multipleBindings is null)
        {
            return new RetryExecutionPlan(
                currentRedeliveryAttempt,
                combinedFilters,
                singleBinding.MessageType,
                [singleBinding.ConsumerType],
                ConsumerGroups: null,
                endpoint.ImmediateRetryPolicy,
                endpoint.DelayedRedeliveryPolicy);
        }

        return new RetryExecutionPlan(
            currentRedeliveryAttempt,
            combinedFilters,
            SingleMessageType: null,
            SingleConsumerTypes: null,
            GroupConsumersByMessageType(multipleBindings),
            endpoint.ImmediateRetryPolicy,
            endpoint.DelayedRedeliveryPolicy);
    }

    private async ValueTask<DeliverySettlementRequest> ExecuteSingleAttemptAsync(
        ClientEndpointRegistration endpoint,
        ReceivedClientDelivery delivery,
        MessageEnvelope envelope,
        RetryExecutionPlan plan,
        CircuitBreakerGate? circuitBreaker,
        int retryAttempt,
        long startTimestamp,
        CapturedFaultPayload capturedPayload,
        CancellationToken cancellationToken)
    {
        var outgoingBuffer = new AtomicOutgoingBuffer(_config.Options.MaxBatchPayloadBytes);

        ServiceBrokerReceiveInfo attemptBrokerInfo =
            retryAttempt == delivery.BrokerInfo.RetryAttempt
            && plan.CurrentRedeliveryAttempt == delivery.BrokerInfo.RedeliveryAttempt
                ? delivery.BrokerInfo
                : delivery.BrokerInfo with
                {
                    RetryAttempt = retryAttempt,
                    RedeliveryAttempt = plan.CurrentRedeliveryAttempt,
                };

        await using AsyncServiceScope scope = _scopeFactory.CreateAsyncScope();
        try
        {
            await InvokeConsumerGroupsAsync(
                endpoint.EndpointName,
                scope.ServiceProvider,
                envelope,
                attemptBrokerInfo,
                in plan,
                outgoingBuffer,
                delivery.ExpectsResponse,
                circuitBreaker,
                capturedPayload,
                cancellationToken).ConfigureAwait(false);

            ServiceBrokerMetrics.RecordMessageConsumed(
                endpoint.MetricEndpointName,
                ServiceBrokerDiagnostics.Outcomes.Ack,
                _timeProvider.GetElapsedTime(startTimestamp).TotalMilliseconds);

            return outgoingBuffer.CreateAckSettlement(delivery.DeliveryId);
        }
        catch
        {
            // Discard all buffered downstream sends/publishes/responses from failed or canceled attempts (FR-036)
            outgoingBuffer.Clear();
            throw;
        }
    }

    private Task InvokeConsumerGroupsAsync(
        string endpointName,
        IServiceProvider scopedProvider,
        MessageEnvelope envelope,
        ServiceBrokerReceiveInfo attemptBrokerInfo,
        in RetryExecutionPlan plan,
        AtomicOutgoingBuffer outgoingBuffer,
        bool expectsResponse,
        CircuitBreakerGate? circuitBreaker,
        CapturedFaultPayload capturedPayload,
        CancellationToken cancellationToken)
    {
        if (plan.SingleConsumerTypes is not null && plan.SingleMessageType is not null)
        {
            return DispatchMessageGroupAsync(
                endpointName,
                scopedProvider,
                envelope,
                attemptBrokerInfo,
                plan.SingleMessageType,
                plan.SingleConsumerTypes,
                plan.CombinedFilters,
                outgoingBuffer,
                expectsResponse,
                circuitBreaker,
                capturedPayload,
                cancellationToken);
        }

        if (plan.ConsumerGroups is not null)
        {
            return InvokeMultipleConsumerGroupsAsync(
                endpointName,
                scopedProvider,
                envelope,
                attemptBrokerInfo,
                plan.ConsumerGroups,
                plan.CombinedFilters,
                outgoingBuffer,
                expectsResponse,
                circuitBreaker,
                capturedPayload,
                cancellationToken);
        }

        return Task.CompletedTask;
    }

    private async Task InvokeMultipleConsumerGroupsAsync(
        string endpointName,
        IServiceProvider scopedProvider,
        MessageEnvelope envelope,
        ServiceBrokerReceiveInfo attemptBrokerInfo,
        (Type MessageType, Type[] ConsumerTypes)[] consumerGroups,
        IReadOnlyList<Type> combinedFilters,
        AtomicOutgoingBuffer outgoingBuffer,
        bool expectsResponse,
        CircuitBreakerGate? circuitBreaker,
        CapturedFaultPayload capturedPayload,
        CancellationToken cancellationToken)
    {
        foreach ((Type messageType, Type[] consumerTypes) in consumerGroups)
        {
            await DispatchMessageGroupAsync(
                endpointName,
                scopedProvider,
                envelope,
                attemptBrokerInfo,
                messageType,
                consumerTypes,
                combinedFilters,
                outgoingBuffer,
                expectsResponse,
                circuitBreaker,
                capturedPayload,
                cancellationToken).ConfigureAwait(false);
        }
    }

    private async ValueTask<bool> TryScheduleImmediateRetryAsync(
        ClientEndpointRegistration endpoint,
        Guid messageId,
        Exception unwrapped,
        RetryPolicyDefinition immediatePolicy,
        Activity? consumeActivity,
        int retryAttempt,
        CancellationToken cancellationToken)
    {
        // Tier 1: Immediate in-process retry within active broker delivery lease
        if (unwrapped is MessageSerializationException
            || !immediatePolicy.ShouldRetry(unwrapped)
            || !immediatePolicy.TryGetDelay(retryAttempt, out TimeSpan immediateDelay))
        {
            return false;
        }

        int nextAttempt = retryAttempt + 1;
        consumeActivity?.SetTag(ServiceBrokerDiagnostics.Tags.ServiceBrokerRetryAttempt, nextAttempt);
        ServiceBrokerMetrics.RecordMessageRetried(endpoint.MetricEndpointName, ServiceBrokerDiagnostics.RetryTiers.Immediate);
        LogImmediateRetryScheduled(
            _logger,
            endpoint.EndpointName,
            messageId,
            nextAttempt,
            (long)immediateDelay.TotalMilliseconds,
            unwrapped.GetType().Name);

        if (immediateDelay > TimeSpan.Zero)
        {
            await Task.Delay(immediateDelay, _timeProvider, cancellationToken).ConfigureAwait(false);
        }

        return true;
    }

    private async Task<DeliveryDispatchResult> SettleTerminalFailureAsync(
        ClientEndpointRegistration endpoint,
        ReceivedClientDelivery delivery,
        MessageEnvelope envelope,
        Exception unwrapped,
        RetryExecutionPlan plan,
        KillSwitchCoordinator? killSwitch,
        Activity? consumeActivity,
        int retryAttempt,
        long startTimestamp,
        CapturedFaultPayload capturedPayload,
        CancellationToken cancellationToken)
    {
        ServiceBrokerDiagnostics.RecordException(consumeActivity, unwrapped);

        (DeliverySettlementRequest settlement, string metricOutcome) = DeliverySettlementFactory.CreateTerminalFailure(
            delivery.DeliveryId,
            delivery.ExpectsResponse,
            unwrapped,
            plan.ImmediatePolicy,
            plan.DelayedPolicy,
            retryAttempt,
            plan.CurrentRedeliveryAttempt,
            _config.Options);

        if (endpoint.PublishFaults
            && settlement.NackAction == ClientNackAction.DeadLetter
            && !delivery.ExpectsResponse
            && unwrapped is not MessageSerializationException
            && capturedPayload.Payload is not null
            && capturedPayload.PayloadType is not null)
        {
            IReadOnlyList<OutgoingTransportMessage>? faultPublishes = await _faultEventFactory
                .TryCreateFaultPublishesAsync(
                    endpoint.EndpointName,
                    envelope,
                    capturedPayload.Payload,
                    capturedPayload.PayloadType,
                    unwrapped,
                    cancellationToken)
                .ConfigureAwait(false);

            if (faultPublishes is { Count: > 0 })
            {
                settlement = settlement with { FaultPublishes = faultPublishes };
            }
        }

        if (settlement.NackAction == ClientNackAction.DeadLetter && settlement.DeadLetterReason is { } dlqReason)
        {
            consumeActivity?.SetTag(ServiceBrokerDiagnostics.Tags.ServiceBrokerDlqReason, dlqReason.ToString());
        }

        ServiceBrokerMetrics.RecordMessageConsumed(
            endpoint.MetricEndpointName,
            metricOutcome,
            _timeProvider.GetElapsedTime(startTimestamp).TotalMilliseconds);

        ResilienceOutcome outcome = unwrapped is not MessageSerializationException
            && killSwitch is not null
            && killSwitch.ShouldTrackFailure(unwrapped)
                ? ResilienceOutcome.TrackedFailure
                : ResilienceOutcome.Ignored;

        return new DeliveryDispatchResult(settlement, outcome);
    }

    private async Task DispatchTypedAsync<TMessage>(
        IServiceProvider scopedProvider,
        AttemptDispatchContext context,
        CancellationToken cancellationToken)
        where TMessage : class
    {
        // Support polymorphic interface & base-class dispatch (FR-028): deserialize concrete registered CLR type when assignable
        TMessage payload = PolymorphicPayloadDeserializer.Deserialize<TMessage>(context.Envelope, _registry, _serializer);
        context.CapturedPayload.Payload ??= payload;
        context.CapturedPayload.PayloadType ??= payload.GetType();
        var consumeContext = new ClientConsumeContext<TMessage>(
            payload,
            context.Envelope,
            context.BrokerInfo,
            scopedProvider,
            _outgoingPipeline,
            context.OutgoingBuffer,
            context.ExpectsResponse,
            cancellationToken);

        ConsumeContextAccessor accessor = scopedProvider.GetRequiredService<ConsumeContextAccessor>();
        ConsumeContext? previous = accessor.Current;
        string? previousEndpointName = accessor.CurrentEndpointName;
        accessor.Current = consumeContext;
        accessor.CurrentEndpointName = context.EndpointName;
        try
        {
            if (_observerHub is { HasConsumeObservers: true } consumeObserver)
            {
                await consumeObserver.PreConsumeAsync(consumeContext, cancellationToken).ConfigureAwait(false);
            }

            await FilterPipelineExecutor.ExecuteConsumeFiltersAsync(
                scopedProvider,
                context.FilterTypes,
                consumeContext,
                async (ctx, ct) =>
                {
                    ConsumeContext<TMessage> effectiveContext = ctx as ConsumeContext<TMessage> ?? consumeContext;
                    // Layer 7: run CircuitBreakerGate inside consume filters so observers/EF Core Inbox observe CircuitBreakerOpenException
                    if (context.CircuitBreaker is { } circuitBreaker)
                    {
                        await circuitBreaker.ExecuteAsync(
                            (scopedProvider, context.ConsumerTypes, effectiveContext),
                            static async (state, innerCt) =>
                            {
                                foreach (Type consumerType in state.ConsumerTypes)
                                {
                                    var consumer = (IConsumer<TMessage>)state.scopedProvider.GetRequiredService(consumerType);
                                    await consumer.ConsumeAsync(state.effectiveContext, innerCt).ConfigureAwait(false);
                                }
                            },
                            ct).ConfigureAwait(false);
                    }
                    else
                    {
                        foreach (Type consumerType in context.ConsumerTypes)
                        {
                            var consumer = (IConsumer<TMessage>)scopedProvider.GetRequiredService(consumerType);
                            await consumer.ConsumeAsync(effectiveContext, ct).ConfigureAwait(false);
                        }
                    }
                },
                cancellationToken).ConfigureAwait(false);

            if (_observerHub is { HasConsumeObservers: true } postConsumeObserver)
            {
                await postConsumeObserver.PostConsumeAsync(consumeContext, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            if (_observerHub is { HasConsumeObservers: true } faultConsumeObserver)
            {
                await faultConsumeObserver.ConsumeFaultAsync(consumeContext, UnwrapInvocationException(ex), cancellationToken)
                    .ConfigureAwait(false);
            }

            throw;
        }
        finally
        {
            accessor.Current = previous;
            accessor.CurrentEndpointName = previousEndpointName;
        }
    }

    private Task DispatchMessageGroupAsync(
        string endpointName,
        IServiceProvider scopedProvider,
        MessageEnvelope envelope,
        ServiceBrokerReceiveInfo brokerInfo,
        Type messageType,
        Type[] consumerTypes,
        IReadOnlyList<Type> filterTypes,
        AtomicOutgoingBuffer outgoingBuffer,
        bool expectsResponse,
        CircuitBreakerGate? circuitBreaker,
        CapturedFaultPayload capturedPayload,
        CancellationToken cancellationToken)
    {
        DispatchTypedDelegate dispatch = DispatchDelegateCache.GetOrAdd(
            messageType,
            static type => DispatchTypedMethod.MakeGenericMethod(type).CreateDelegate<DispatchTypedDelegate>());

        var context = new AttemptDispatchContext(
            endpointName,
            envelope,
            brokerInfo,
            consumerTypes,
            filterTypes,
            outgoingBuffer,
            expectsResponse,
            circuitBreaker,
            capturedPayload);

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
