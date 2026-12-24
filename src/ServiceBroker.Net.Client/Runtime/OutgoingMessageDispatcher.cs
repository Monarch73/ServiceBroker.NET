using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Singleton <see cref="IScopedClientDispatcher"/> executing outgoing send/publish filter pipelines
/// against an explicit <see cref="IServiceProvider"/> scope or a fresh scope when none is active.
/// </summary>
internal sealed class OutgoingMessageDispatcher : IScopedClientDispatcher
{
    private readonly IBrokerGrpcTransport _transport;
    private readonly OutgoingMessagePipeline _pipeline;
    private readonly TimeProvider _timeProvider;

    public OutgoingMessageDispatcher(
        IBrokerGrpcTransport transport,
        OutgoingMessagePipeline pipeline,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(pipeline);

        _transport = transport;
        _pipeline = pipeline;
        _timeProvider = timeProvider ?? pipeline.TimeProvider;
    }

    public ValueTask<ISendEndpoint> GetSendEndpointAsync(
        string endpointName,
        IServiceProvider? activeScopeProvider = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        return ValueTask.FromResult<ISendEndpoint>(new BrokerSendEndpoint(
            endpointName,
            _transport,
            _pipeline,
            activeScopeProvider));
    }

    public Task PublishAsync<TMessage>(
        TMessage message,
        Action<PublishContext<TMessage>>? configure = null,
        IServiceProvider? activeScopeProvider = null,
        CancellationToken cancellationToken = default)
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(message);
        var publishContext = new PublishContext<TMessage>(message);
        configure?.Invoke(publishContext);

        return _pipeline.ExecuteSingleAsync(
            message,
            publishContext,
            OutgoingDispatchSpec.Publish(activeScopeProvider),
            (Transport: _transport, TimeProvider: _timeProvider),
            static (prepared, state, ct) =>
                ClientTransportScheduleHelper.DispatchOrScheduleAsync(
                    prepared,
                    ScheduledTransportOperationKind.Publish,
                    string.Empty,
                    state.Transport,
                    state.TimeProvider,
                    ct),
            cancellationToken);
    }

    public Task PublishBatchAsync<TMessage>(
        IEnumerable<TMessage> messages,
        Action<PublishContext<TMessage>>? configureEach = null,
        IServiceProvider? activeScopeProvider = null,
        CancellationToken cancellationToken = default)
        where TMessage : class
    {
        Func<TMessage, SendContext> createContext = configureEach is null
            ? static message => new PublishContext<TMessage>(message)
            : message =>
            {
                var publishContext = new PublishContext<TMessage>(message);
                configureEach(publishContext);
                return publishContext;
            };

        return _pipeline.ExecuteBatchWithScheduleAsync(
            messages,
            createContext,
            OutgoingDispatchSpec.Publish(activeScopeProvider),
            (Transport: _transport, TimeProvider: _timeProvider),
            static (items, state, ct) =>
                ClientTransportScheduleHelper.DispatchBatchAsync(
                    items,
                    ScheduledTransportOperationKind.Publish,
                    string.Empty,
                    state.Transport,
                    state.TimeProvider,
                    ct),
            cancellationToken);
    }

    public Task<ScheduledMessageHandle> ScheduleSendAsync<TMessage>(
        string endpointName,
        DateTimeOffset scheduledEnqueueTime,
        TMessage message,
        Action<SendContext<TMessage>>? configure = null,
        IServiceProvider? activeScopeProvider = null,
        CancellationToken cancellationToken = default)
        where TMessage : class
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        ArgumentNullException.ThrowIfNull(message);

        ScheduleDelayPolicy.ValidateAndClassify(scheduledEnqueueTime, _timeProvider, out DateTimeOffset validatedUtc, out _);

        var sendContext = new SendContext<TMessage>(message)
        {
            ScheduledEnqueueTime = validatedUtc,
        };
        configure?.Invoke(sendContext);

        return _pipeline.ExecuteSingleWithResultAsync(
            message,
            sendContext,
            OutgoingDispatchSpec.Send(endpointName, activeScopeProvider),
            (Transport: _transport, TimeProvider: _timeProvider, EndpointName: endpointName),
            static (prepared, state, ct) =>
                ClientTransportScheduleHelper.ScheduleWithHandleAsync(
                    prepared,
                    ScheduledTransportOperationKind.Send,
                    state.EndpointName,
                    state.Transport,
                    state.TimeProvider,
                    ct),
            OutgoingMessagePipeline.ScheduleSendShortCircuitMessage,
            cancellationToken);
    }

    public Task<ScheduledMessageHandle> ScheduleSendAsync<TMessage>(
        string endpointName,
        TimeSpan delay,
        TMessage message,
        Action<SendContext<TMessage>>? configure = null,
        IServiceProvider? activeScopeProvider = null,
        CancellationToken cancellationToken = default)
        where TMessage : class
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        ArgumentNullException.ThrowIfNull(message);

        DateTimeOffset scheduledUtc = ScheduleDelayPolicy.ValidateDelay(delay, _timeProvider);
        return ScheduleSendAsync(endpointName, scheduledUtc, message, configure, activeScopeProvider, cancellationToken);
    }

    public Task<ScheduledMessageHandle> SchedulePublishAsync<TMessage>(
        DateTimeOffset scheduledEnqueueTime,
        TMessage message,
        Action<PublishContext<TMessage>>? configure = null,
        IServiceProvider? activeScopeProvider = null,
        CancellationToken cancellationToken = default)
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(message);

        ScheduleDelayPolicy.ValidateAndClassify(scheduledEnqueueTime, _timeProvider, out DateTimeOffset validatedUtc, out _);

        var publishContext = new PublishContext<TMessage>(message)
        {
            ScheduledEnqueueTime = validatedUtc,
        };
        configure?.Invoke(publishContext);

        return _pipeline.ExecuteSingleWithResultAsync(
            message,
            publishContext,
            OutgoingDispatchSpec.Publish(activeScopeProvider),
            (Transport: _transport, TimeProvider: _timeProvider),
            static (prepared, state, ct) =>
                ClientTransportScheduleHelper.ScheduleWithHandleAsync(
                    prepared,
                    ScheduledTransportOperationKind.Publish,
                    string.Empty,
                    state.Transport,
                    state.TimeProvider,
                    ct),
            OutgoingMessagePipeline.SchedulePublishShortCircuitMessage,
            cancellationToken);
    }

    public Task<ScheduledMessageHandle> SchedulePublishAsync<TMessage>(
        TimeSpan delay,
        TMessage message,
        Action<PublishContext<TMessage>>? configure = null,
        IServiceProvider? activeScopeProvider = null,
        CancellationToken cancellationToken = default)
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(message);

        DateTimeOffset scheduledUtc = ScheduleDelayPolicy.ValidateDelay(delay, _timeProvider);
        return SchedulePublishAsync(scheduledUtc, message, configure, activeScopeProvider, cancellationToken);
    }

    public async Task<bool> CancelScheduledAsync(
        Guid tokenId,
        CancellationToken cancellationToken = default)
    {
        if (tokenId == Guid.Empty)
        {
            return false;
        }

        bool cancelled = await _transport.CancelScheduledMessageAsync(tokenId, cancellationToken).ConfigureAwait(false);
        if (cancelled)
        {
            ServiceBrokerMetrics.RecordScheduledMessageCancelled(ServiceBrokerDiagnostics.Components.Client);
        }

        return cancelled;
    }
}
