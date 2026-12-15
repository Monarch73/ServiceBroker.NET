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

    public ClientBus(
        IScopedClientDispatcher dispatcher,
        RequestClientFactory requestClientFactory)
    {
        ArgumentNullException.ThrowIfNull(dispatcher);
        ArgumentNullException.ThrowIfNull(requestClientFactory);

        _dispatcher = dispatcher;
        _requestClientFactory = requestClientFactory;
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

    public IRequestClient<TRequest> CreateRequestClient<TRequest>(string? destinationEndpoint = null, TimeSpan? timeout = null) where TRequest : class =>
        _requestClientFactory.Create<TRequest>(destinationEndpoint, timeout);
}
