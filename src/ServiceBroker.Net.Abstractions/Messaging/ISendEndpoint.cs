using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Messaging;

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
