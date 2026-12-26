namespace ServiceBroker.Net.Client.Configuration;

/// <summary>
/// Configures a temporary, per-instance fan-out receive endpoint.
/// </summary>
public interface ITemporaryEndpointConfigurator : IReceiveEndpointConfigurator
{
    /// <summary>
    /// Gets or sets the lease duration after disconnect before the server may reap the orphaned endpoint.
    /// Defaults to 5 minutes.
    /// </summary>
    TimeSpan TtlAfterDisconnect { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether to provision a paired dead-letter queue for this temporary endpoint.
    /// Defaults to <see langword="false"/> for transient fan-out workloads.
    /// </summary>
    bool EnableDeadLetterQueue { get; set; }
}
