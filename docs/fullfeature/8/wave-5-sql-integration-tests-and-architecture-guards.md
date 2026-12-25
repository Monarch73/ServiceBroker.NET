# Wave 5 — Real SQL Server Integration Tests & Architecture Guards

## Goal

Verify every transactional, poison-handling-safety, FIFO-preservation, custom error routing, `ValidateOnly`, and `TopologyScriptGenerator` behavior against a real SQL Server Testcontainers instance, and confirm `ArchitectureGuardTests` passes with zero DAG or dependency violations.

---

## File to Create (1)

### `src/ServiceBroker.Net.Tests/Integration/SelectiveDlqAndErrorRoutingSqlIntegrationTests.cs`
Decorated with `[TestCategory(TestCategories.Integration)]`, using `SqlServerTestFixture.CreateIsolatedDatabaseAsync`.

#### 6 Real SQL Server Scenarios
1. **Mixed-DLQ Selective Peek & Replay + FIFO Preservation:**
   - Seed 10 DLQ entries on an endpoint: 4 `TypeA`/`RetryExhausted`, 4 `TypeB`/`NonRetryableException`, 2 corrupt/unparseable.
   - Filtered `GET .../dlq?messageType=TypeA` returns 4 entries with `ScannedCount >= 4`.
   - `POST .../dlq/replay` filtering `MessageType = TypeA` replays exact 4 messages to the primary queue (`ReplayedCount = 4`, `ScannedCount = 10`, `SkippedCount = 6`, `SkippedUnparseableCount = 2`).
   - Verify the 6 remaining entries stay verbatim in their original FIFO order in `[sb].[q_{ep}_dlq]`.
2. **Repeated Replay `sb-dlq-replay-count` Increment:**
   - Dead-letter a message -> replay #1 -> assert `sb-dlq-replay-count == "1"`, `sb-redelivery-count == "0"`, `sb-replayed-at` present, fault headers stripped.
   - Fail the replayed message to DLQ again -> replay #2 -> assert `sb-dlq-replay-count == "2"`.
3. **`TargetEndpoint` Override & Invalid Target Rejection:**
   - Replay a matching message from `orders` DLQ with `TargetEndpoint = "orders-recovery"`.
   - Assert message arrives on `[sb].[q_orders_recovery]` with `sb-original-endpoint == "orders"` and `[sb].[q_orders]` remains empty.
   - Attempt replay with `TargetEndpoint = "does-not-exist"` -> assert `400 Bad Request` and DLQ completely untouched.
4. **Selective Purge (`MessageIds`, `Reason`, `OlderThanUtc`/`NewerThanUtc`, and Corrupt `QueueEntryKeys`):**
   - Purge 2 specific `MessageIds` from a mixed DLQ -> exact remaining messages stay verbatim.
   - Purge 1 corrupt entry by `QueueEntryKeys` and 1 corrupt entry by `Reason = DeserializationFailed` -> exact valid messages stay intact.
   - Verify timestamp-bounded selective purge (`OlderThanUtc` / `NewerThanUtc`) removes only entries within bounds.
5. **Zero-Match Preservation & SQL Poison-Handling Safety:**
   - Record original `(conversation_handle, message_sequence_number)` of every DLQ row.
   - Execute **6 consecutive** zero-match filtered Replay and Purge calls.
   - Assert `ReplayedCount == 0` / `PurgedCount == 0`, exact original `conversation_handle` and `message_sequence_number` values are **100% unchanged** (zero sequence churn), AND `sys.service_queues.is_receive_enabled == 1` on `[sb].[q_{ep}_dlq]`!
6. **Custom `DeadLetterEndpoint` End-to-End (`AutoCreate`, `ValidateOnly` & `TopologyScriptGenerator`):**
   - Configure `orders` with `DeadLetterEndpoint = "shared-errors"` and `billing` with `DeadLetterEndpoint = "shared-errors"`.
   - Fail 1 message on `orders` and 1 message on `billing`.
   - Verify both land in `[sb].[q_shared_errors_dlq]` while `[sb].[q_orders_dlq]` and `[sb].[q_billing_dlq]` remain empty.
   - Verify `GET /api/v1/diagnostics/overview` exposes `DeadLetterEndpoint == "shared-errors"` for `orders` and `billing`.
   - Peek `GET /api/v1/endpoints/shared-errors/dlq?originalEndpoint=orders` -> returns only the `orders` entry.
   - Replay `POST /api/v1/endpoints/shared-errors/dlq/replay` with `TargetEndpoint = null` -> routes the `orders` message back to `[sb].[q_orders]` and the `billing` message back to `[sb].[q_billing]`.
   - Execute `TopologyScriptGenerator` output on a fresh isolated database and assert `ValidateOnly` passes with `TopologyModel.CurrentSchemaVersion == 2`.

---

## Architecture Guards Check
Run the full `ArchitectureGuardTests` suite confirming zero regressions across all projects (`Service` acyclic DAG, `Configuration -> Infrastructure`, `WebUi` isolation, `Broker` free of ASP.NET Core/gRPC, `SqlClient` restricted to `Infrastructure`/`Persistence`, zero `END CONVERSATION WITH CLEANUP` outside `SqlDialogMaintenanceStore.cs`).

---

## Deterministic Gate (Wave 5)

1. Confirm `dotnet --version` starts with `10.`.
2. `dotnet format --verify-no-changes --no-restore`
3. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
4. `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`
5. `dotnet test --no-build --blame-hang-timeout 60s --filter "FullyQualifiedName~SelectiveDlqAndErrorRoutingSqlIntegrationTests|FullyQualifiedName~Phase11ManagementIntegrationTests"` (Docker SQL Server Testcontainers)
