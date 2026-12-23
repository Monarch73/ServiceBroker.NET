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
        string EndpointName,
        MessageEnvelope Envelope,
        ServiceBrokerReceiveInfo BrokerInfo,
        IReadOnlyList<Type> ConsumerTypes,
        IReadOnlyList<Type> FilterTypes,
        AtomicOutgoingBuffer OutgoingBuffer,
        bool ExpectsResponse);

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

    public MessageDispatcher(
        IServiceScopeFactory scopeFactory,
        ClientConfigurationSnapshot config,
        MessageTypeRegistry registry,
        IMessageSerializer serializer,
        MessageUpcasterPipeline upcasterPipeline,
        ILogger<MessageDispatcher> logger,
        TimeProvider? timeProvider = null,
        OutgoingMessagePipeline? outgoingPipeline = null)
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
        _outgoingPipeline = outgoingPipeline ?? new OutgoingMessagePipeline(scopeFactory, config, registry, serializer, _timeProvider);
    }

    public Task<DeliverySettlementRequest> DispatchAsync(
        ClientEndpointRegistration endpoint,
        ReceivedClientDelivery delivery,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        ArgumentNullException.ThrowIfNull(delivery);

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

            if (!TryMatchBindings(
                    endpoint,
                    envelope,
                    out ConsumerMessageBinding? singleBinding,
                    out List<ConsumerMessageBinding>? multipleBindings))
            {
                consumeActivity?.Dispose();
                return Task.FromResult(SettleUnhandledMessage(endpoint, delivery, envelope, startTimestamp));
            }

            return ExecuteAttemptWithRetriesAsync(
                endpoint,
                delivery,
                envelope,
                singleBinding,
                multipleBindings,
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
            failureSettlement = DeliverySettlementFactory.CreateEnvelopeDeserializationFailure(delivery.DeliveryId, ex);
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
            endpoint.EndpointName,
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
            endpoint.EndpointName,
            metricOutcome,
            _timeProvider.GetElapsedTime(startTimestamp).TotalMilliseconds);

        return settlement;
    }

    private async Task<DeliverySettlementRequest> ExecuteAttemptWithRetriesAsync(
        ClientEndpointRegistration endpoint,
        ReceivedClientDelivery delivery,
        MessageEnvelope envelope,
        ConsumerMessageBinding singleBinding,
        List<ConsumerMessageBinding>? multipleBindings,
        Activity? consumeActivity,
        long startTimestamp,
        CancellationToken cancellationToken)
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
            try
            {
                return await ExecuteSingleAttemptAsync(
                    endpoint,
                    delivery,
                    envelope,
                    plan,
                    retryAttempt,
                    startTimestamp,
                    cancellationToken).ConfigureAwait(false);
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

                return SettleTerminalFailure(
                    endpoint,
                    delivery,
                    unwrapped,
                    in plan,
                    consumeActivity,
                    retryAttempt,
                    startTimestamp);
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
        int retryAttempt,
        long startTimestamp,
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
                cancellationToken).ConfigureAwait(false);

            ServiceBrokerMetrics.RecordMessageConsumed(
                endpoint.EndpointName,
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
        ServiceBrokerMetrics.RecordMessageRetried(endpoint.EndpointName, ServiceBrokerDiagnostics.RetryTiers.Immediate);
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

    private DeliverySettlementRequest SettleTerminalFailure(
        ClientEndpointRegistration endpoint,
        ReceivedClientDelivery delivery,
        Exception unwrapped,
        in RetryExecutionPlan plan,
        Activity? consumeActivity,
        int retryAttempt,
        long startTimestamp)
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
            await FilterPipelineExecutor.ExecuteConsumeFiltersAsync(
                scopedProvider,
                context.FilterTypes,
                consumeContext,
                async (ctx, ct) =>
                {
                    ConsumeContext<TMessage> effectiveContext = ctx as ConsumeContext<TMessage> ?? consumeContext;
                    foreach (Type consumerType in context.ConsumerTypes)
                    {
                        var consumer = (IConsumer<TMessage>)scopedProvider.GetRequiredService(consumerType);
                        await consumer.ConsumeAsync(effectiveContext, ct).ConfigureAwait(false);
                    }
                },
                cancellationToken).ConfigureAwait(false);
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
