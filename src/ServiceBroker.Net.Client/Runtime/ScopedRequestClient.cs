using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// DI-injectable scoped <see cref="IRequestClient{TRequest}"/> automatically inheriting ambient <see cref="ConsumeContext"/>
/// correlation when resolved inside a consumer scope (<c>FR-016</c>, <c>FR-029</c>, <c>SPEC-06</c> §3.3).
/// </summary>
internal sealed class ScopedRequestClient<TRequest> : IRequestClient<TRequest>
    where TRequest : class
{
    private readonly IRequestClient<TRequest> _inner;

    public ScopedRequestClient(
        IServiceProvider scopedProvider,
        ConsumeContextAccessor accessor,
        RequestClientFactory requestClientFactory)
    {
        ArgumentNullException.ThrowIfNull(scopedProvider);
        ArgumentNullException.ThrowIfNull(accessor);
        ArgumentNullException.ThrowIfNull(requestClientFactory);

        _inner = requestClientFactory.Create<TRequest>(
            ambientConsumeAccessor: accessor,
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
