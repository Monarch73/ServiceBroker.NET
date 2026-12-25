using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Singleton root <see cref="IBus"/> implementation delegating send/publish operations to <see cref="IScopedClientDispatcher"/>
/// and creating root <see cref="IRequestClient{TRequest}"/> instances.
/// </summary>
internal sealed class ClientBus : IBus
{
    private readonly IScopedClientDispatcher _dispatcher;
    private readonly RequestClientFactory _requestClientFactory;
    private readonly BrokerObserverRegistry _observerRegistry;

    public ClientBus(
        IScopedClientDispatcher dispatcher,
        RequestClientFactory requestClientFactory,
        BrokerObserverRegistry? observerRegistry = null)
    {
        ArgumentNullException.ThrowIfNull(dispatcher);
        ArgumentNullException.ThrowIfNull(requestClientFactory);

        _dispatcher = dispatcher;
        _requestClientFactory = requestClientFactory;
        _observerRegistry = observerRegistry ?? new BrokerObserverRegistry();
    }

    public ValueTask<ISendEndpoint> GetSendEndpointAsync(string endpointName, CancellationToken cancellationToken = default) =>
        _dispatcher.GetSendEndpointAsync(endpointName, activeScopeProvider: null, cancellationToken);

    public Task PublishAsync<TMessage>(TMessage message, CancellationToken cancellationToken = default) where TMessage : class =>
        _dispatcher.PublishAsync(message, configure: null, activeScopeProvider: null, cancellationToken);

    public Task PublishAsync<TMessage>(TMessage message, Action<PublishContext<TMessage>> configure, CancellationToken cancellationToken = default) where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(configure);
        return _dispatcher.PublishAsync(message, configure, activeScopeProvider: null, cancellationToken);
    }

    public Task PublishBatchAsync<TMessage>(
        IEnumerable<TMessage> messages,
        Action<PublishContext<TMessage>>? configureEach = null,
        CancellationToken cancellationToken = default) where TMessage : class =>
        _dispatcher.PublishBatchAsync(messages, configureEach, activeScopeProvider: null, cancellationToken);

    public Task<ScheduledMessageHandle> ScheduleSendAsync<TMessage>(
        string endpointName,
        DateTimeOffset scheduledEnqueueTime,
        TMessage message,
        Action<SendContext<TMessage>>? configure = null,
        CancellationToken cancellationToken = default) where TMessage : class =>
        _dispatcher.ScheduleSendAsync(endpointName, scheduledEnqueueTime, message, configure, activeScopeProvider: null, cancellationToken);

    public Task<ScheduledMessageHandle> ScheduleSendAsync<TMessage>(
        string endpointName,
        TimeSpan delay,
        TMessage message,
        Action<SendContext<TMessage>>? configure = null,
        CancellationToken cancellationToken = default) where TMessage : class =>
        _dispatcher.ScheduleSendAsync(endpointName, delay, message, configure, activeScopeProvider: null, cancellationToken);

    public Task<ScheduledMessageHandle> SchedulePublishAsync<TMessage>(
        DateTimeOffset scheduledEnqueueTime,
        TMessage message,
        Action<PublishContext<TMessage>>? configure = null,
        CancellationToken cancellationToken = default) where TMessage : class =>
        _dispatcher.SchedulePublishAsync(scheduledEnqueueTime, message, configure, activeScopeProvider: null, cancellationToken);

    public Task<ScheduledMessageHandle> SchedulePublishAsync<TMessage>(
        TimeSpan delay,
        TMessage message,
        Action<PublishContext<TMessage>>? configure = null,
        CancellationToken cancellationToken = default) where TMessage : class =>
        _dispatcher.SchedulePublishAsync(delay, message, configure, activeScopeProvider: null, cancellationToken);

    public Task<bool> CancelScheduledAsync(Guid tokenId, CancellationToken cancellationToken = default) =>
        _dispatcher.CancelScheduledAsync(tokenId, cancellationToken);

    public IRequestClient<TRequest> CreateRequestClient<TRequest>(string? destinationEndpoint = null, TimeSpan? timeout = null) where TRequest : class =>
        _requestClientFactory.Create<TRequest>(destinationEndpoint, timeout);

    public IDisposable ConnectBusObserver(IBusObserver observer) =>
        _observerRegistry.ConnectBusObserver(observer);

    public IDisposable ConnectReceiveObserver(IReceiveObserver observer) =>
        _observerRegistry.ConnectReceiveObserver(observer);

    public IDisposable ConnectConsumeObserver(IConsumeObserver observer) =>
        _observerRegistry.ConnectConsumeObserver(observer);

    public IDisposable ConnectSendObserver(ISendObserver observer) =>
        _observerRegistry.ConnectSendObserver(observer);

    public IDisposable ConnectPublishObserver(IPublishObserver observer) =>
        _observerRegistry.ConnectPublishObserver(observer);
}
