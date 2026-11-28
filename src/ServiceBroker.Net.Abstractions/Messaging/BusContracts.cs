namespace ServiceBroker.Net;

/// <summary>
/// Publishes domain events to all subscribed Service Broker receive endpoints via <c>ServiceBroker.Net.Service</c>.
/// </summary>
public interface IPublishEndpoint
{
    /// <summary>
    /// Publishes an event to all subscribed receive endpoints.
    /// </summary>
    Task PublishAsync<TMessage>(
        TMessage message,
        CancellationToken cancellationToken = default)
        where TMessage : class;

    /// <summary>
    /// Publishes an event with custom outgoing metadata and headers.
    /// </summary>
    Task PublishAsync<TMessage>(
        TMessage message,
        Action<PublishContext<TMessage>> configure,
        CancellationToken cancellationToken = default)
        where TMessage : class;

    /// <summary>
    /// Atomically publishes a batch of events inside a single SQL Server Service Broker transaction on the broker service (<c>FR-047</c>).
    /// </summary>
    Task PublishBatchAsync<TMessage>(
        IEnumerable<TMessage> messages,
        Action<PublishContext<TMessage>>? configureEach = null,
        CancellationToken cancellationToken = default)
        where TMessage : class;
}

/// <summary>
/// Sends commands point-to-point to a specific Service Broker receive endpoint (<c>FR-010</c>).
/// </summary>
public interface ISendEndpoint
{
    /// <summary>
    /// Gets the target receive endpoint name.
    /// </summary>
    string EndpointName { get; }

    /// <summary>
    /// Sends a strongly typed message point-to-point to <see cref="EndpointName"/>.
    /// </summary>
    Task SendAsync<TMessage>(
        TMessage message,
        CancellationToken cancellationToken = default)
        where TMessage : class;

    /// <summary>
    /// Sends a strongly typed message point-to-point with custom metadata and headers.
    /// </summary>
    Task SendAsync<TMessage>(
        TMessage message,
        Action<SendContext<TMessage>> configure,
        CancellationToken cancellationToken = default)
        where TMessage : class;

    /// <summary>
    /// Atomically sends a batch of messages to <see cref="EndpointName"/> inside a single SQL Server transaction (<c>FR-047</c>).
    /// </summary>
    Task SendBatchAsync<TMessage>(
        IEnumerable<TMessage> messages,
        Action<SendContext<TMessage>>? configureEach = null,
        CancellationToken cancellationToken = default)
        where TMessage : class;
}

/// <summary>
/// Resolves named send endpoints for point-to-point messaging.
/// </summary>
public interface ISendEndpointProvider
{
    /// <summary>
    /// Resolves an <see cref="ISendEndpoint"/> targeting <paramref name="endpointName"/>.
    /// </summary>
    ValueTask<ISendEndpoint> GetSendEndpointAsync(
        string endpointName,
        CancellationToken cancellationToken = default);
}

/// <summary>
/// Root messaging bus combining event publishing, point-to-point sending, and request/response clients.
/// </summary>
public interface IBus : IPublishEndpoint, ISendEndpointProvider
{
    /// <summary>
    /// Creates an <see cref="IRequestClient{TRequest}"/> targeting <paramref name="destinationEndpoint"/>.
    /// </summary>
    IRequestClient<TRequest> CreateRequestClient<TRequest>(
        string? destinationEndpoint = null,
        TimeSpan? timeout = null)
        where TRequest : class;
}
