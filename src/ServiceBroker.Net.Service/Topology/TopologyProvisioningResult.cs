using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Service.Topology;

/// <summary>
/// Summary of a completed topology readiness check, validation, or provisioning run.
/// </summary>
/// <param name="Mode">The provisioning mode executed.</param>
/// <param name="DatabaseName">The target SQL Server database name (or <see langword="null"/> if readiness check was skipped).</param>
/// <param name="EngineEdition">The SQL Server <c>EngineEdition</c> (or <see langword="null"/> if skipped).</param>
/// <param name="ServiceBrokerGuid">The database's <c>service_broker_guid</c> (or <see langword="null"/> if skipped).</param>
/// <param name="SchemaVersion">The verified or applied metadata schema version (or <see langword="null"/> in <see cref="ProvisioningMode.None"/>).</param>
/// <param name="BrokerGuidChanged">Indicates whether a <c>NEW_BROKER</c> restore was detected and stale dialog pool entries were cleared.</param>
public sealed record TopologyProvisioningResult(
    ProvisioningMode Mode,
    string? DatabaseName,
    int? EngineEdition,
    Guid? ServiceBrokerGuid,
    int? SchemaVersion,
    bool BrokerGuidChanged);
