using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Service.Configuration;

/// <summary>
/// Topology and provisioning options for <c>ServiceBroker.Net.Service</c> (<c>SPEC-04</c>, <c>SPEC-06</c>).
/// </summary>
public sealed class TopologyOptions
{
    /// <summary>
    /// Gets or sets the SQL Server schema owning Service Broker queues and metadata tables (default <c>sb</c>).
    /// </summary>
    public string SchemaName { get; set; } = ServiceBrokerServiceDefaults.DefaultSchemaName;

    /// <summary>
    /// Gets or sets the Service Broker URI prefix (default <c>//servicebroker.net</c>).
    /// </summary>
    public string ServicePrefix { get; set; } = ServiceBrokerServiceDefaults.DefaultServicePrefix;

    /// <summary>
    /// Gets or sets the logical broker service name used for the initiator bus queue and reply services (default <c>broker</c>).
    /// </summary>
    public string BrokerServiceName { get; set; } = ServiceBrokerServiceDefaults.DefaultBrokerServiceName;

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
    public int ProvisioningLockTimeoutMs { get; set; } = ServiceBrokerServiceDefaults.DefaultProvisioningLockTimeoutMs;

    /// <summary>
    /// Gets or sets the maximum allowed encoded UTF-8 message size in bytes enforced by native T-SQL enqueue procedures (default 4 MiB).
    /// </summary>
    public int MaxMessageSizeBytes { get; set; } = SystemTextJsonMessageSerializer.DefaultMaxMessageSizeBytes;

    /// <summary>
    /// Gets the configured receive endpoints managed by this service instance.
    /// </summary>
    public IList<EndpointTopologyDefinition> Endpoints { get; } = [];
}
