# Wave 3 — Real SQL Server Integration, Atomicity, Security & Zero-Leak Tests

- **Parent Plan:** [`README.md`](./README.md)
- **Executor:** `dotnet-implementer` (`Workspace: "inherit"`)
- **Primary Acceptance Criteria:** `AC-1`, `AC-3`–`AC-11`, `AC-14` (test removal)

---

## 1. Goal

Replace the SQL Server 2019 Testcontainers compatibility test with a SQL Server 2022 `COMPATIBILITY_LEVEL < 160` fail-fast test, update existing Schema v4 upgrade assertions to Schema v5, and add exhaustive real SQL Server 2022 integration tests verifying T-SQL -> `.NET 10` gRPC delivery, ACID atomicity, trigger compatibility, multi-byte UTF-8 Unicode fidelity, `PartitionKey` FIFO, TTL expiry, `THROW 51001`–`51011`, `sb_sql_producer` least-privilege isolation, Schema v4 -> v5 upgrade, `ValidateOnly`, `NEW_BROKER` recovery, and 1,000-call zero-leak dialog pooling + rotation.

---

## 2. Files to Modify

1. **`src/ServiceBroker.Net.Tests/Integration/Phase12ProductionReadinessIntegrationTests.cs`:**
   - Remove `CoreMessagingLifecycleSucceedsOnSqlServer2019CompatibilityMatrix` (`mcr.microsoft.com/mssql/server:2019-latest`) and remove any `Testcontainers.MsSql` using/fields left unused in that file.
   - Add `StartupFailsFastWhenDatabaseCompatibilityLevelIsBelow160`:
     - Lowers test DB `COMPATIBILITY_LEVEL` to `150`.
     - Asserts `TopologyProvisioner.ProvisionAsync` throws `ServiceBrokerUnsupportedEngineException` containing `"150"` and `"COMPATIBILITY_LEVEL = 160"`.
     - Restores `COMPATIBILITY_LEVEL = 160` and asserts provisioning succeeds.
2. **`src/ServiceBroker.Net.Tests/Integration/SelectiveDlqAndErrorRoutingSqlIntegrationTests.cs`:**
   - Update `Assert.AreEqual(4, TopologyModel.CurrentSchemaVersion);` to `Assert.AreEqual(5, TopologyModel.CurrentSchemaVersion);`.
3. **`src/ServiceBroker.Net.Tests/Integration/RecurringSchedulingIntegrationTests.cs`:**
   - Update `SchemaV3ToV4UpgradeAndNewBrokerReconciliation` (seed/skip checks so `TSqlDialogPool`, `q_tsql_initiator`, `sp_Send`, and `sp_Publish` upgrade cleanly to `TopologyModel.CurrentSchemaVersion == 5`).

---

## 3. Files to Create

4. **`src/ServiceBroker.Net.Tests/Integration/TSqlNativeBridgeIntegrationTests.cs` (`[TestCategory(TestCategories.Integration)]`):**
   - `SpSendRoundTripDeliversCanonicalEnvelopeToGrpcConsumer`: verifies `MessageId OUTPUT`, `CorrelationId`, `CausationId`, `ConversationId`, `SentAt`, `ExpiresAt`, `SourceService`, `DestinationService`, `SchemaVersion` (`:v2` -> `2`), `sb-source = "tsql"`, `sb-message-kind = "command"`, `sb-partition-key`, `sb-routing-key`, custom headers, and strongly typed C# record payload.
   - `SpPublishFansOutToMultipleSubscribersAndHandlesZeroSubscribers`: 2 independent `.NET 10` subscriber endpoints both receive the event (`@MatchedSubscribers = 2`, `DestinationService == null`, `sb-message-kind = "event"`); unsubscribed URN returns `@MatchedSubscribers = 0` with zero errors.
   - `CallerTransactionCommitRollbackAndAfterInsertTriggerAtomicity`:
     - `BEGIN TRAN; INSERT INTO dbo.ErpOrders ...; EXEC sb.sp_Publish ...; COMMIT;` -> row exists AND `.NET` consumer receives event.
     - `BEGIN TRAN; INSERT INTO dbo.ErpOrders ...; EXEC sb.sp_Publish ...; ROLLBACK;` -> row rolled back AND `.NET` consumer receives `0` events.
     - `CREATE TRIGGER dbo.TR_ErpOrders_AfterInsert ON dbo.ErpOrders AFTER INSERT` calling `EXEC sb.sp_Publish` -> `INSERT` commits and delivers event cleanly under trigger `XACT_ABORT` semantics.
   - `MultiByteUnicodePayloadAndHeadersRoundTripLosslesslyOnDefaultNonUtf8Collation`: verifies database default collation is non-UTF8 (`SQL_Latin1_General_CP1_CI_AS`) and sends `"日本語 / €99.95 / 🚀 / \"quoted\" \\ slash"` in payload + headers -> `.NET` consumer receives exact identical Unicode strings with zero `?` corruption.
   - `PartitionKeyPreservesFifoOrderingAndTimeToLiveExpiresToDlq`: 20 sequential `sp_Send` calls with the same `@PartitionKey` arrive strictly in order `1..20` on a multi-worker endpoint (`ConcurrencyLimit = 8`); a `sp_Send` with `@TimeToLiveSeconds = 1` delayed past expiry routes to native DLQ with `DeadLetterReason.MessageExpired`.
   - `ValidationRejectsMalformedInputsWithExplicit51xxxErrors`: verifies every error code `51001` through `51011` (invalid endpoint chars, unknown endpoint, attempting to target `system/retry` or `orders/dlq`, non-URN/uppercase/CLR `@MessageType`, invalid/scalar `@PayloadJson`, non-object `@HeadersJson`, non-string nested/numeric header value, reserved `sb-source`/`sb-partition-key` caller header spoofing, `> 64` headers, `<= 0` TTL, blank `@SourceEndpoint`, oversized UTF-8 payload).
   - `LeastPrivilegeSqlProducerRoleSucceedsWithZeroDdlReceiveOrTableGrants`: creates `sb_sql_producer` + restricted SQL login/user granted ONLY `GenerateSqlProducerGrantScript` output; asserts direct `SELECT` on `[sb].[Subscriptions]`, `SELECT` on `[sb].[TSqlDialogPool]`, `RECEIVE` on `[sb].[q_orders]`, and `CREATE QUEUE` all fail with `SqlException` permission denied; asserts `EXEC [sb].[sp_Send]` and `EXEC [sb].[sp_Publish]` succeed end-to-end into `.NET 10` consumers.
   - `SchemaV4ToV5UpgradeValidateOnlyAndNewBrokerRecovery`: upgrades Schema v4 -> v5 idempotently (preserving `GRANT EXECUTE` on `sp_Send`/`sp_Publish`), verifies `ValidateOnly` catches missing `sp_Send`/`sp_Publish`/`TSqlDialogPool`/`q_tsql_initiator` without executing DDL, and verifies `SET NEW_BROKER` clears `[sb].[TSqlDialogPool]` so subsequent `sp_Send` recovers seamlessly.
   - `ThousandSequentialCallsAndDialogRotationLeaveZeroLeakedConversations`: runs 1,000 `sp_Send` calls, verifies `<= 16` rows in `[sb].[TSqlDialogPool]`, forces `ExpiresAtUtc` into the past so `TSqlInitiatorCleanerWorker` rotates all slots, drains `EndDialog` on `[sb].[q_tsql_initiator]`, and asserts all 1,000 messages were consumed and `0` leaked `CLOSED`/`ERROR` rows exist in `sys.conversation_endpoints`.

---

## 4. Verification Gate (Wave 3)

```powershell
dotnet format ServiceBroker.Net.slnx --verify-no-changes
dotnet build ServiceBroker.Net.slnx --configuration Release
dotnet test src/ServiceBroker.Net.Tests --configuration Release --no-build --filter TestCategory=Unit
dotnet test src/ServiceBroker.Net.Tests --configuration Release --no-build --filter "FullyQualifiedName~TSqlNativeBridgeIntegrationTests|FullyQualifiedName~Phase12ProductionReadinessIntegrationTests|FullyQualifiedName~RecurringSchedulingIntegrationTests|FullyQualifiedName~SelectiveDlqAndErrorRoutingSqlIntegrationTests"
```
