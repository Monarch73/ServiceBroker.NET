namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Root messaging bus combining event publishing, point-to-point sending, message scheduling, and request/response clients.
/// </summary>
public interface IBus : IPublishEndpoint, ISendEndpointProvider, IMessageScheduler
{
    /// <summary>
    /// Creates an <see cref="IRequestClient{TRequest}"/> targeting <paramref name="destinationEndpoint"/>.
    /// </summary>
    IRequestClient<TRequest> CreateRequestClient<TRequest>(
        string? destinationEndpoint = null,
        TimeSpan? timeout = null)
        where TRequest : class;

    /// <summary>
    /// Dynamically connects a bus lifecycle observer until the returned handle is disposed.
    /// </summary>
    /// <param name="observer">The observer instance to connect.</param>
    /// <returns>An idempotent, thread-safe <see cref="IDisposable"/> handle that disconnects the observer.</returns>
    IDisposable ConnectBusObserver(IBusObserver observer);

    /// <summary>
    /// Dynamically connects a receive pipeline observer until the returned handle is disposed.
    /// </summary>
    /// <param name="observer">The observer instance to connect.</param>
    /// <returns>An idempotent, thread-safe <see cref="IDisposable"/> handle that disconnects the observer.</returns>
    IDisposable ConnectReceiveObserver(IReceiveObserver observer);

    /// <summary>
    /// Dynamically connects a consumer execution observer until the returned handle is disposed.
    /// </summary>
    /// <param name="observer">The observer instance to connect.</param>
    /// <returns>An idempotent, thread-safe <see cref="IDisposable"/> handle that disconnects the observer.</returns>
    IDisposable ConnectConsumeObserver(IConsumeObserver observer);

    /// <summary>
    /// Dynamically connects an outgoing send observer until the returned handle is disposed.
    /// </summary>
    /// <param name="observer">The observer instance to connect.</param>
    /// <returns>An idempotent, thread-safe <see cref="IDisposable"/> handle that disconnects the observer.</returns>
    IDisposable ConnectSendObserver(ISendObserver observer);

    /// <summary>
    /// Dynamically connects an outgoing publish observer until the returned handle is disposed.
    /// </summary>
    /// <param name="observer">The observer instance to connect.</param>
    /// <returns>An idempotent, thread-safe <see cref="IDisposable"/> handle that disconnects the observer.</returns>
    IDisposable ConnectPublishObserver(IPublishObserver observer);
}
