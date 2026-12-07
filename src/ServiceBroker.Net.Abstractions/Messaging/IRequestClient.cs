using System.Diagnostics.CodeAnalysis;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Sends strongly typed request messages over dedicated Service Broker dialogs and awaits typed responses (<c>FR-029</c>).
/// </summary>
/// <typeparam name="TRequest">The request contract type.</typeparam>
[SuppressMessage("Design", "CA1068:CancellationToken parameters must come last", Justification = "Optional timeout parameter order mandated by SPEC-06 (MassTransit-compatible signature).")]
public interface IRequestClient<TRequest>
    where TRequest : class
{
    /// <summary>Sends a request and awaits a single typed response.</summary>
    Task<Response<TResponse>> GetResponseAsync<TResponse>(
        TRequest request,
        CancellationToken cancellationToken = default,
        TimeSpan? timeout = null)
        where TResponse : class;

    /// <summary>Sends a request with custom context configuration and awaits a single typed response.</summary>
    Task<Response<TResponse>> GetResponseAsync<TResponse>(
        TRequest request,
        Action<SendContext<TRequest>> configure,
        CancellationToken cancellationToken = default,
        TimeSpan? timeout = null)
        where TResponse : class;

    /// <summary>Sends a request and awaits one of two discriminated response types.</summary>
    Task<Response<T1, T2>> GetResponseAsync<T1, T2>(
        TRequest request,
        CancellationToken cancellationToken = default,
        TimeSpan? timeout = null)
        where T1 : class
        where T2 : class;

    /// <summary>Sends a request with custom context configuration and awaits one of two discriminated response types.</summary>
    Task<Response<T1, T2>> GetResponseAsync<T1, T2>(
        TRequest request,
        Action<SendContext<TRequest>> configure,
        CancellationToken cancellationToken = default,
        TimeSpan? timeout = null)
        where T1 : class
        where T2 : class;
}
