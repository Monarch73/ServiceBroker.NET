namespace ServiceBroker.Net.Client.Extensibility;

/// <summary>
/// Sink receiving pre-serialized outgoing envelopes diverted from direct broker transport
/// (for example, by a transactional outbox or consumer inbox).
/// </summary>
public interface IBrokerOutgoingSink
{
    /// <summary>
    /// Captures a prepared outgoing envelope for deferred or transactional handling.
    /// </summary>
    /// <param name="envelope">The prepared outgoing envelope.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A <see cref="ValueTask"/> completing once the envelope has been captured.</returns>
    ValueTask CaptureAsync(PreparedOutgoingEnvelope envelope, CancellationToken cancellationToken = default);

    /// <summary>
    /// Attempts to remove an uncommitted scheduled envelope matching <paramref name="tokenId"/>
    /// captured during the current attempt.
    /// </summary>
    /// <param name="tokenId">The UUIDv7 schedule cancellation token identifier.</param>
    /// <returns><see langword="true"/> if a matching uncommitted scheduled envelope was removed; otherwise <see langword="false"/>.</returns>
    bool TryRemoveScheduled(Guid tokenId);
}
