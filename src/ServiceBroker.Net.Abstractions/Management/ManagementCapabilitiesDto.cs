namespace ServiceBroker.Net.Management;

/// <summary>
/// Describes the effective Management API and Monitoring WebUI capabilities granted to the current principal
/// after applying authentication, RBAC roles, and operational overrides.
/// </summary>
/// <param name="CanView">Whether the principal can read diagnostics, subscriptions, DLQ summaries, scheduled messages, and OpenAPI.</param>
/// <param name="CanExportTopologyScript">Whether the principal can export the topology provisioning T-SQL script.</param>
/// <param name="CanValidateTopology">Whether the principal can execute non-mutating topology validation checks.</param>
/// <param name="CanReplayDlq">Whether the principal can replay dead-letter messages.</param>
/// <param name="CanPurgeDlq">Whether the principal can purge dead-letter messages.</param>
/// <param name="CanCancelScheduled">Whether the principal can cancel pending scheduled messages.</param>
/// <param name="CanDeleteSubscriptions">Whether the principal can delete event subscriptions.</param>
/// <param name="CanCleanupDialogs">Whether the principal can execute administrative stale dialog cleanup.</param>
/// <param name="CanInspectPayloads">Whether the principal can view unredacted message payloads and sensitive headers.</param>
/// <param name="CanManageRecurringSchedules">Whether the principal can create, edit manual, pause, resume, trigger, and delete recurring schedules.</param>
public sealed record ManagementCapabilitiesDto(
    bool CanView,
    bool CanExportTopologyScript,
    bool CanValidateTopology,
    bool CanReplayDlq,
    bool CanPurgeDlq,
    bool CanCancelScheduled,
    bool CanDeleteSubscriptions,
    bool CanCleanupDialogs,
    bool CanInspectPayloads,
    bool CanManageRecurringSchedules = false);
