namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Coordinates dedicated per-request Service Broker dialogs and correlated Request/Response awaiting.
/// </summary>
public interface IRequestCoordinator
{
    /// <summary>Gets the active SQL reply queue name once initialized, or <see langword="null"/> if not yet initialized.</summary>
    string? ReplyQueueName { get; }

    /// <summary>Gets the active SQL Service Broker reply service URI once initialized, or <see langword="null"/> if not yet initialized.</summary>
    string? ReplyServiceUri { get; }

    /// <summary>Gets whether this replica created a dynamic per-instance reply endpoint (dropped on clean shutdown).</summary>
    bool IsDynamicReplyEndpoint { get; }

    /// <summary>
    /// Opens a dedicated one-shot Service Broker dialog with <c>LIFETIME</c> aligned to <paramref name="timeout"/>,
    /// sends the request envelope, and awaits the correlated response or remote fault reply.
    /// </summary>
    /// <param name="destinationEndpoint">Optional explicit destination endpoint name.</param>
    /// <param name="requestEnvelopeJsonUtf8">The serialized request envelope UTF-8 bytes.</param>
    /// <param name="timeout">The request timeout.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    /// <returns>The correlated <see cref="BrokerRequestResult"/>.</returns>
    Task<BrokerRequestResult> SendRequestAsync(
        string? destinationEndpoint,
        ReadOnlyMemory<byte> requestEnvelopeJsonUtf8,
        TimeSpan timeout,
        CancellationToken cancellationToken = default);
}
