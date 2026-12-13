using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Singleton root <see cref="IBus"/> implementation delegating send/publish operations to <see cref="IScopedClientDispatcher"/>
/// and creating root <see cref="IRequestClient{TRequest}"/> instances.
/// </summary>
internal sealed class ClientBus(
    IScopedClientDispatcher dispatcher,
    IServiceScopeFactory scopeFactory,
    IBrokerGrpcTransport transport,
    ClientConfigurationSnapshot config,
    MessageTypeRegistry registry,
    IMessageSerializer serializer,
    TimeProvider? timeProvider = null,
    MessageUpcasterPipeline? upcasterPipeline = null) : IBus
{
    private readonly TimeProvider _timeProvider = timeProvider ?? TimeProvider.System;

    public ValueTask<ISendEndpoint> GetSendEndpointAsync(string endpointName, CancellationToken cancellationToken = default) =>
        dispatcher.GetSendEndpointAsync(endpointName, activeScopeProvider: null, cancellationToken);

    public Task PublishAsync<TMessage>(TMessage message, CancellationToken cancellationToken = default) where TMessage : class =>
        dispatcher.PublishAsync(message, configure: null, activeScopeProvider: null, cancellationToken);

    public Task PublishAsync<TMessage>(TMessage message, Action<PublishContext<TMessage>> configure, CancellationToken cancellationToken = default) where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(configure);
        return dispatcher.PublishAsync(message, configure, activeScopeProvider: null, cancellationToken);
    }

    public Task PublishBatchAsync<TMessage>(
        IEnumerable<TMessage> messages,
        Action<PublishContext<TMessage>>? configureEach = null,
        CancellationToken cancellationToken = default) where TMessage : class =>
        dispatcher.PublishBatchAsync(messages, configureEach, activeScopeProvider: null, cancellationToken);

    public IRequestClient<TRequest> CreateRequestClient<TRequest>(string? destinationEndpoint = null, TimeSpan? timeout = null) where TRequest : class
    {
        config.RequestClients.TryGetValue(typeof(TRequest), out RequestClientRegistration? registration);
        return new ClientRequestClient<TRequest>(
            destinationEndpoint ?? registration?.DestinationEndpoint,
            timeout ?? registration?.DefaultTimeout,
            scopeFactory,
            transport,
            config,
            registry,
            serializer,
            _timeProvider,
            upcasterPipeline: upcasterPipeline);
    }
}
