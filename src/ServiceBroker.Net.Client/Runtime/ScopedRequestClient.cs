using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// DI-injectable scoped <see cref="IRequestClient{TRequest}"/> automatically inheriting ambient <see cref="ConsumeContext"/>
/// correlation when resolved inside a consumer scope (<c>FR-016</c>, <c>FR-029</c>, <c>SPEC-06</c> §3.3).
/// </summary>
internal sealed class ScopedRequestClient<TRequest>(
    IServiceProvider scopedProvider,
    IServiceScopeFactory scopeFactory,
    IBrokerGrpcTransport transport,
    ClientConfigurationSnapshot config,
    MessageTypeRegistry registry,
    IMessageSerializer serializer,
    ConsumeContextAccessor accessor,
    TimeProvider? timeProvider = null,
    MessageUpcasterPipeline? upcasterPipeline = null) : IRequestClient<TRequest>
    where TRequest : class
{
    private readonly ClientRequestClient<TRequest> _inner = CreateInner(
        scopedProvider,
        scopeFactory,
        transport,
        config,
        registry,
        serializer,
        accessor,
        timeProvider,
        upcasterPipeline);

    private static ClientRequestClient<TRequest> CreateInner(
        IServiceProvider scopedProvider,
        IServiceScopeFactory scopeFactory,
        IBrokerGrpcTransport transport,
        ClientConfigurationSnapshot config,
        MessageTypeRegistry registry,
        IMessageSerializer serializer,
        ConsumeContextAccessor accessor,
        TimeProvider? timeProvider,
        MessageUpcasterPipeline? upcasterPipeline)
    {
        config.RequestClients.TryGetValue(typeof(TRequest), out RequestClientRegistration? registration);
        return new ClientRequestClient<TRequest>(
            destinationEndpoint: registration?.DestinationEndpoint,
            defaultTimeout: registration?.DefaultTimeout,
            scopeFactory,
            transport,
            config,
            registry,
            serializer,
            timeProvider ?? TimeProvider.System,
            accessor,
            upcasterPipeline,
            activeScopeProvider: scopedProvider);
    }

    public Task<Response<TResponse>> GetResponseAsync<TResponse>(TRequest request, CancellationToken cancellationToken = default, TimeSpan? timeout = null) where TResponse : class =>
        _inner.GetResponseAsync<TResponse>(request, cancellationToken, timeout);

    public Task<Response<TResponse>> GetResponseAsync<TResponse>(TRequest request, Action<SendContext<TRequest>> configure, CancellationToken cancellationToken = default, TimeSpan? timeout = null) where TResponse : class =>
        _inner.GetResponseAsync<TResponse>(request, configure, cancellationToken, timeout);

    public Task<Response<T1, T2>> GetResponseAsync<T1, T2>(TRequest request, CancellationToken cancellationToken = default, TimeSpan? timeout = null) where T1 : class where T2 : class =>
        _inner.GetResponseAsync<T1, T2>(request, cancellationToken, timeout);

    public Task<Response<T1, T2>> GetResponseAsync<T1, T2>(TRequest request, Action<SendContext<TRequest>> configure, CancellationToken cancellationToken = default, TimeSpan? timeout = null) where T1 : class where T2 : class =>
        _inner.GetResponseAsync<T1, T2>(request, configure, cancellationToken, timeout);
}
