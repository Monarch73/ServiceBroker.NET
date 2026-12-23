namespace ServiceBroker.Net.Outbox;

/// <summary>
/// On-demand delivery trigger allowing hosts or deterministic tests to flush one batch of pending outbox messages.
/// </summary>
public interface IOutboxDeliveryService
{
    /// <summary>
    /// Claims and attempts to deliver the next batch of eligible pending outbox messages.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The number of outbox messages successfully delivered in this batch.</returns>
    Task<int> DeliverNextBatchAsync(CancellationToken cancellationToken = default);
}
