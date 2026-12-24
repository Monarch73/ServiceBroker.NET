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
}
