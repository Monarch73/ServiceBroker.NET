# Wave 1: `ServiceBroker.Net.Service` Management Split & Read-Only Purity

- **Execution Order:** Wave 1 of 4 (runs **first**, before Wave 2).
- **Subagent:** 1× `dotnet-implementer` (`Workspace: "inherit"`).
- **Prerequisites:** Read [`README.md`](./README.md) and [`.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md).

---

## Goal

Decompose `ServiceBrokerManagementService` (873 lines, 16 dependencies) into 5 focused feature services plus `ManagementGuard`, move the `EnablePayloadInspection` non-Development warning (`EventId 1012`) to eager startup validation inside `ManagementOptionsValidator`, and eliminate hidden `ClearQueueDisabled` state mutations from read-only `PipelineDiagnosticsService` and `ServiceBrokerHealthCheck`.

---

## Part 1: New `Management/` Services (One Top-Level Type per File)

All new files live under `src/ServiceBroker.Net.Service/Management/` with file-scoped `namespace ServiceBroker.Net.Service.Management;`, LF line endings, top-of-type `PascalCase` constants, and complete XML docs on all `public` types/members:

1. **`ManagementGuard.cs`** (`internal static class ManagementGuard`)
   - `internal static void EnsureWriteAllowed(ManagementOptions options, string operationName)` (throws `ManagementOperationForbiddenException` when `options.ReadOnlyMode` is `true`).

2. **`PipelineDiagnosticsService.cs`** (`public sealed class PipelineDiagnosticsService`)
   - Dependencies (6): `ITopologyStateProvider`, `ISqlConnectionFactory`, `ISubscriptionRegistry`, `EndpointReceiveCoordinator`, `IOptions<ManagementOptions>? = null`, `TimeProvider? = null`.
   - Owns `GetOverviewAsync`, `TryListSubscriptionsAsync`, and status constants (`HealthStatusHealthy`, `HealthStatusDegraded`, `HealthStatusUnhealthy`).
   - Calls `TopologyModel.ExtractEndpointNameFromServiceOrQueue(...)` directly (do not keep forwarding wrapper).
   - **MUST NOT** mutate `_receiveCoordinator` (zero calls to `ClearQueueDisabled`; computes `IsReceiveEnabled` and `IsFlaggedDisabled` read-only from live `sys.service_queues` + `_receiveCoordinator.IsQueueDisabled(...)`).

3. **`TopologyManagementService.cs`** (`public sealed class TopologyManagementService`)
   - Dependencies (4): `ITopologyStateProvider`, `ISqlConnectionFactory`, `TopologyProvisioner`, `IOptions<SqlServerTransportOptions>`.
   - Owns `GenerateTopologyScript(string? grantRole)` and `ValidateTopologyAsync(CancellationToken)`.

4. **`DeadLetterManagementService.cs`** (`public sealed class DeadLetterManagementService`)
   - Dependencies (9): `ITopologyStateProvider`, `IBrokerMessageDispatcher`, `ISqlConnectionFactory`, `IServiceBrokerTransport`, `ServiceBrokerSystemMessageHandler`, `DeadLetterRouter`, `IMessageSerializer`, `IOptions<ManagementOptions>? = null`, `TimeProvider? = null`.
   - Owns `PeekDeadLettersAsync`, `ReplayDeadLettersAsync`, `PurgeDeadLettersAsync`, `internal static MapDeadLetterToSummaryDto`, `SanitizeHeadersForDto`, `IsSensitiveHeaderKey`, `PrepareReplayedEnvelope`, `TryDeserializeDlq`, and DLQ/redaction constants (`ReplayScanMultiplier`, `MaxReplayScanCount`, `DeadLetterPurgeBatchSize`, `FaultHeadersToStripOnReplay`, `SensitiveHeaderExactNames`, `SensitiveHeaderSubstrings`).
   - Uses `ManagementGuard.EnsureWriteAllowed` in replay/purge.
   - *(Keep existing `ReplayDeadLettersAsync` scan-budget logic as-is; `todo3.md` Minor #8 is separate.)*

5. **`SubscriptionManagementService.cs`** (`public sealed class SubscriptionManagementService`)
   - Dependencies (3): `ITopologyStateProvider`, `ISubscriptionRegistry`, `IOptions<ManagementOptions>? = null`.
   - Owns `ListSubscriptionsAsync` and `DeleteSubscriptionAsync` (using `ManagementGuard.EnsureWriteAllowed`).

6. **`DialogMaintenanceService.cs`** (`public sealed partial class DialogMaintenanceService`)
   - Dependencies (5): `ITopologyStateProvider`, `ISqlConnectionFactory`, `IDialogPool`, `IOptions<ManagementOptions>? = null`, `ILogger<DialogMaintenanceService>? = null`.
   - Owns `CleanupOrphanedDialogsAsync`, `MaxDialogLifetimeSeconds`, `DefaultLifetimeDetectionHorizonYears`, `SqlMinValidSecurityTimestamp`, `SqlMaxDateTimeLiteral`, and `[LoggerMessage]` `EventId = ServiceBrokerLogEventIds.AdministrativeDialogCleanup` (`1013`).
   - Uses `ManagementGuard.EnsureWriteAllowed` and remains the **SOLE** `WITH CLEANUP` owner in production messaging/management code.

7. **Delete `src/ServiceBroker.Net.Service/Management/ServiceBrokerManagementService.cs`**.

---

## Part 2: Update Endpoints, DI, Startup Warning & Read-Only Health/Coordinator

1. **`Management/ManagementApiEndpoints.cs`:**
   - Route each Minimal API endpoint directly to its focused service (`PipelineDiagnosticsService`, `TopologyManagementService`, `DeadLetterManagementService`, `SubscriptionManagementService`, `DialogMaintenanceService`).
   - *(Keep existing `try/catch` mapping as-is; `todo3.md` Service Minor #3 `IEndpointFilter` is separate.)*

2. **`ServiceBrokerServiceExtensions.cs`:**
   - Replace `services.AddSingleton<ServiceBrokerManagementService>();` with singleton registrations for all 5 focused management services (`PipelineDiagnosticsService`, `TopologyManagementService`, `DeadLetterManagementService`, `SubscriptionManagementService`, `DialogMaintenanceService`).

3. **`Configuration/ManagementOptionsValidator.cs` (Eager `EnablePayloadInspection` Startup Warning):**
   - Make `internal sealed partial class ManagementOptionsValidator(IHostEnvironment? hostEnvironment = null, ILogger<ManagementOptionsValidator>? logger = null) : IValidateOptions<ManagementOptions>` (optional params preserve `new ManagementOptionsValidator()` compatibility in `ServiceDuplicationAndConstantsUnitTests.cs:320`).
   - Add `[LoggerMessage]` `EventId = ServiceBrokerLogEventIds.PayloadInspectionEnabledWarning` (`1012`).
   - After all validation rules pass (right before `return ValidateOptionsResult.Success;`), emit the warning if `options.EnablePayloadInspection && hostEnvironment is not null && !hostEnvironment.IsDevelopment()` guarded by `private int _payloadInspectionWarningLogged;` + `Interlocked.Exchange(ref _payloadInspectionWarningLogged, 1) == 0` so dual `IOptions<T>` / `IOptionsMonitor<T>` resolution at startup logs **strictly once** before Kestrel starts serving.

4. **`Health/ServiceBrokerHealthCheck.cs` & `Broker/EndpointReceiveCoordinator.cs` (Read-Only Purity):**
   - In `ServiceBrokerHealthCheck.cs`: remove `_receiveCoordinator.ClearQueueDisabled(ep)` (`L127`); rely strictly on pure read-only reconciliation where `queueStatuses.TryGetValue(expectedQueue, out bool isReceiveEnabled) && isReceiveEnabled` suppresses adding `ep` to `unconfirmedRuntimeDisabled`, while 0-row least-privilege preserves `9617` `Unhealthy`.
   - In `EndpointReceiveCoordinator.cs`: delete `public void ClearQueueDisabled(string endpointName)` (`L140`), keeping internal self-healing `_disabledQueues.TryRemove(endpoint.EndpointName, out _)` at `L476`.

---

## Part 3: Update Affected Tests & Add `ServiceManagementSplitUnitTests.cs`

1. **Update the 5 affected existing test files (`src/ServiceBroker.Net.Tests`):**
   - `Unit/ArchitectureGuardTests.cs` (`L105, L130, L150`): update allowlist from `"ServiceBrokerManagementService.cs"` to `"DialogMaintenanceService.cs"`.
   - `Unit/MinorItemsRegressionUnitTests.cs` (`L127, L133, L139`): call `TopologyModel.ExtractEndpointNameFromServiceOrQueue(...)` directly.
   - `Unit/Phase11ManagementAndTestBenchUnitTests.cs` (`L120-184, L218, L226, L241-310`): instantiate `DeadLetterManagementService`, `SubscriptionManagementService`, `DialogMaintenanceService`, and `TopologyManagementService` directly (simplifying the test harness) and call `DeadLetterManagementService.MapDeadLetterToSummaryDto`.
   - `Unit/SecurityAndRedactionMajorUnitTests.cs` (`L121, L138`): call `DeadLetterManagementService.MapDeadLetterToSummaryDto`.
   - `Integration/Review3ServiceFixesIntegrationTests.cs` (`L303-316, L384, L399` -> `DialogMaintenanceService`; `L596-611` -> `DeadLetterManagementService`).

2. **Create `src/ServiceBroker.Net.Tests/Unit/ServiceManagementSplitUnitTests.cs`:**
   - Eager `EnablePayloadInspection` startup warning (`EventId 1012`): non-Development host startup emits `Warning` `EventId 1012` **once** before any management service is resolved (and `Validate` invoked twice still logs once); Development host emits `0`; `EnablePayloadInspection = false` emits `0`.
   - Read-only purity guard: `EndpointReceiveCoordinator` exposes no `ClearQueueDisabled` method; `ServiceBrokerHealthCheck` & `PipelineDiagnosticsService` perform zero coordinator state mutations.
   - DI resolution guard: `AddServiceBrokerService(...)` resolves all 5 focused management services and `ServiceBrokerManagementService` type no longer exists.

---

## Verification Gate (End of Wave 1)

1. Confirm `dotnet --version` starts with `10.`.
2. `dotnet format --verify-no-changes --no-restore`
3. `dotnet build --no-restore` (zero warnings)
4. `dotnet test --no-build --filter "TestCategory=Unit"` (all unit tests pass, including `ArchitectureGuardTests` and `ServiceManagementSplitUnitTests`)
