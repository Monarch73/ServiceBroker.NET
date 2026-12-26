namespace Aspire.Hosting.ApplicationModel;

/// <summary>
/// Supported SQL Server Service Broker topology provisioning modes for <c>ServiceBroker.Net.Service</c>.
/// </summary>
public enum ServiceBrokerProvisioningMode
{
    /// <summary>
    /// Automatically and idempotently creates missing Service Broker topology objects on startup.
    /// </summary>
    AutoCreate = 0,

    /// <summary>
    /// Validates required topology objects using read-only catalog queries without executing DDL.
    /// </summary>
    ValidateOnly = 1,

    /// <summary>
    /// Skips topology provisioning and validation at startup.
    /// </summary>
    None = 2,
}
