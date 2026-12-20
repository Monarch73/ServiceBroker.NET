namespace ServiceBroker.Net.Service.Configuration;

/// <summary>
/// Configuration options for <c>ServiceBroker.Net.Service</c>'s <c>/health/ready</c> health check
/// (<c>FR-042</c>, <c>SPEC-06</c> Section 4.1).
/// </summary>
public sealed class ServiceBrokerHealthCheckOptions
{
    /// <summary>
    /// Default <c>sys.transmission_queue</c> row count threshold at or above which the health check reports <c>Degraded</c>.
    /// </summary>
    public const int DefaultDegradedTransmissionQueueThreshold = 100;

    /// <summary>
    /// Gets or sets the <c>sys.transmission_queue</c> row count threshold at or above which the health check
    /// reports <c>Degraded</c> (default <c>100</c>). Any row with a non-empty <c>transmission_status</c> error
    /// immediately transitions the health check to <c>Degraded</c>.
    /// </summary>
    public int DegradedTransmissionQueueThreshold { get; set; } = DefaultDegradedTransmissionQueueThreshold;

    /// <summary>
    /// Gets or sets an optional aggregate dead-letter queue row count threshold at or above which the health check
    /// reports <c>Degraded</c> (default <see langword="null"/>, disabled).
    /// </summary>
    public int? DegradedDeadLetterQueueThreshold { get; set; }

    /// <summary>
    /// Gets or sets whether <c>sys.transmission_queue</c> is probed during readiness checks (default <see langword="true"/>).
    /// Degrades gracefully if the SQL login lacks <c>VIEW DATABASE STATE</c> (<c>SPEC-10</c> §2.2).
    /// </summary>
    public bool CheckTransmissionQueue { get; set; } = true;
}
