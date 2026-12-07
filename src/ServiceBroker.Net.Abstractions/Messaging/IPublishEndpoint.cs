using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Messaging;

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
