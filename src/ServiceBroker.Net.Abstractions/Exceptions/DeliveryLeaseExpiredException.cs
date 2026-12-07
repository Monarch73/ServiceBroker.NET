namespace ServiceBroker.Net.Exceptions;

/// <summary>
/// Exception thrown when a streamed message delivery exceeds its broker-held lease duration and is rolled back.
/// </summary>
public sealed class DeliveryLeaseExpiredException : ServiceBrokerException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="DeliveryLeaseExpiredException"/> class.
    /// </summary>
    /// <param name="deliveryId">The expired broker delivery identifier.</param>
    /// <param name="leaseDuration">The elapsed lease duration.</param>
    public DeliveryLeaseExpiredException(string deliveryId, TimeSpan leaseDuration)
        : base($"Delivery '{deliveryId}' exceeded its broker lease duration ({leaseDuration.TotalSeconds:F1}s) and was rolled back.")
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId);
        DeliveryId = deliveryId;
        LeaseDuration = leaseDuration;
    }

    /// <summary>
    /// Gets the broker delivery identifier whose lease expired.
    /// </summary>
    public string DeliveryId { get; }

    /// <summary>
    /// Gets the lease duration that was exceeded.
    /// </summary>
    public TimeSpan LeaseDuration { get; }
}
