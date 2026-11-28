namespace ServiceBroker.Net.Service.Configuration;

/// <summary>
/// Controls how <c>ServiceBroker.Net.Service</c> provisions or validates SQL Server Service Broker topology objects at startup (<c>FR-008</c>).
/// </summary>
public enum ProvisioningMode
{
    /// <summary>
    /// Automatically and idempotently creates missing Service Broker objects under an exclusive <c>sp_getapplock</c>.
    /// </summary>
    AutoCreate = 0,

    /// <summary>
    /// Verifies all required topology objects exist using read-only catalog queries with zero DDL permissions (<c>NFR-009</c>).
    /// </summary>
    ValidateOnly = 1,

    /// <summary>
    /// Skips topology creation and catalog validation at startup.
    /// </summary>
    None = 2,
}
