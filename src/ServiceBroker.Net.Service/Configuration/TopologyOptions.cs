namespace ServiceBroker.Net.Service.Configuration;

/// <summary>
/// Declarative topology configuration for a single receive endpoint managed by <c>ServiceBroker.Net.Service</c>.
/// </summary>
/// <param name="EndpointName">Lowercase endpoint slug (e.g., <c>orders</c>).</param>
/// <param name="EnableNativePoisonMessageHandling">
/// Whether SQL Server native <c>POISON_MESSAGE_HANDLING (STATUS = ON)</c> is enabled on the endpoint queue (default <see langword="true"/>).
/// </param>
public sealed record EndpointTopologyDefinition(
    string EndpointName,
    bool EnableNativePoisonMessageHandling = true);

/// <summary>
/// Topology and provisioning options for <c>ServiceBroker.Net.Service</c> (<c>SPEC-04</c>, <c>SPEC-06</c>).
/// </summary>
public sealed class TopologyOptions
{
    /// <summary>
    /// Gets or sets the SQL Server schema owning Service Broker queues and metadata tables (default <c>sb</c>).
    /// </summary>
    public string SchemaName { get; set; } = "sb";

    /// <summary>
    /// Gets or sets the Service Broker URI prefix (default <c>//servicebroker.net</c>).
    /// </summary>
    public string ServicePrefix { get; set; } = "//servicebroker.net";

    /// <summary>
    /// Gets or sets the logical broker service name used for the initiator bus queue and reply services (default <c>broker</c>).
    /// </summary>
    public string BrokerServiceName { get; set; } = "broker";

    /// <summary>
    /// Gets or sets an optional static pre-provisioned reply endpoint slug for least-privilege Request/Response deployments (<c>OQ-03</c>).
    /// </summary>
    public string? ReplyEndpointName { get; set; }

    /// <summary>
    /// Gets or sets the startup topology provisioning mode (default <see cref="ProvisioningMode.AutoCreate"/>).
    /// </summary>
    public ProvisioningMode ProvisioningMode { get; set; } = ProvisioningMode.AutoCreate;

    /// <summary>
    /// Gets or sets a value indicating whether the startup broker readiness check is skipped when <see cref="ProvisioningMode"/> is <see cref="ProvisioningMode.None"/>.
    /// </summary>
    public bool SkipBrokerReadinessCheck { get; set; }

    /// <summary>
    /// Gets or sets the timeout in milliseconds to acquire <c>sp_getapplock</c> during <see cref="ProvisioningMode.AutoCreate"/> (default 30,000 ms).
    /// </summary>
    public int ProvisioningLockTimeoutMs { get; set; } = 30_000;

    /// <summary>
    /// Gets the configured receive endpoints managed by this service instance.
    /// </summary>
    public IList<EndpointTopologyDefinition> Endpoints { get; } = [];
}
