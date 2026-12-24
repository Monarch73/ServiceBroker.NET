namespace ServiceBroker.Net.Client.Extensibility;

/// <summary>
/// Dispatches pre-serialized <see cref="PreparedOutgoingEnvelope"/> batches directly to the broker transport
/// without deserializing payload CLR types or re-executing outgoing send/publish filters.
/// </summary>
public interface IRawBrokerTransportDispatcher
{
    /// <summary>
    /// Gets the maximum aggregate serialized payload size in bytes allowed for a single batch RPC.
    /// </summary>
    int MaxBatchPayloadBytes { get; }

    /// <summary>
    /// Dispatches a batch of pre-serialized point-to-point send envelopes directly to the broker transport.
    /// </summary>
    /// <param name="messages">The envelopes to send.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task SendRawBatchAsync(IReadOnlyList<PreparedOutgoingEnvelope> messages, CancellationToken cancellationToken = default);

    /// <summary>
    /// Dispatches a batch of pre-serialized publish event envelopes directly to the broker transport.
    /// </summary>
    /// <param name="messages">The envelopes to publish.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task PublishRawBatchAsync(IReadOnlyList<PreparedOutgoingEnvelope> messages, CancellationToken cancellationToken = default);

    /// <summary>
    /// Dispatches a single pre-serialized scheduled send or publish envelope directly to the broker transport
    /// for native timer-backed delayed delivery.
    /// </summary>
    /// <param name="message">The scheduled envelope containing <see cref="PreparedOutgoingEnvelope.ScheduleTokenId"/> and <see cref="PreparedOutgoingEnvelope.ScheduledEnqueueTimeUtc"/>.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task ScheduleRawAsync(PreparedOutgoingEnvelope message, CancellationToken cancellationToken = default);
}
