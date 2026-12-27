# Wave 1 — SQL Server 2022+ Floor, Abstractions & Schema v5 DDL

- **Parent Plan:** [`README.md`](./README.md)
- **Executor:** `dotnet-implementer` (`Workspace: "inherit"`)
- **Primary Acceptance Criteria:** `AC-1`, `AC-2` (script/model/DDL), `AC-12` (DTOs/headers/metrics)

---

## 1. Goal

Establish the SQL Server 2022+ (`ProductMajorVersion >= 16`, `COMPATIBILITY_LEVEL >= 160`) platform floor (dropping SQL Server 2019), add additive `ServiceBroker.Net.Abstractions` constants/metrics/DTO fields, bump `TopologyModel` to Schema v5 (`LibraryVersion = "2.4.0"`), generate idempotent `[sb].[TSqlDialogPool]`, `[sb].[q_tsql_initiator]`, `[sb].[sp_Send]`, `[sb].[sp_Publish]`, and least-privilege `sb_sql_producer` grants, and update all affected unit tests.

---

## 2. Files to Modify

### 2.1 `ServiceBroker.Net.Abstractions` (Additive, `EnablePackageValidation = true`)
1. **`src/ServiceBroker.Net.Abstractions/Protocol/ServiceBrokerHeaders.cs`:**
   - Add `public const string Source = "sb-source";`
   - Add `public const string RoutingKey = "sb-routing-key";`
   - Add nested `public static class Sources` containing `public const string TSql = "tsql";`.
2. **`src/ServiceBroker.Net.Abstractions/Diagnostics/ServiceBrokerMetrics.cs`:**
   - Add 3 bounded counters + static recorder methods (total `servicebroker.*` metrics rises from `52` to `55`):
     - `servicebroker.tsql.messages.received` (`unit: "{message}"`) -> `RecordTSqlMessageReceived(string destinationEndpoint, long count = 1)`
     - `servicebroker.tsql.dialogs.rotated` (`unit: "{dialog}"`) -> `RecordTSqlDialogRotated(long count = 1)`
     - `servicebroker.tsql.dialogs.cleaned` (`unit: "{dialog}"`) -> `RecordTSqlDialogCleaned(long count = 1)`
3. **`src/ServiceBroker.Net.Abstractions/Management/PipelineOverviewDto.cs`:**
   - Append trailing defaulted parameter `long TSqlInitiatorQueueDepth = 0` with XML doc.
4. **`src/ServiceBroker.Net.Abstractions/Management/TopologyScriptResponse.cs`:**
   - Append trailing defaulted parameter `string? SqlProducerRole = null` with XML doc.

### 2.2 `ServiceBroker.Net.Service` (`Topology` & `Configuration`)
5. **`src/ServiceBroker.Net.Service/Topology/EngineEditionValidator.cs`:**
   - Add `public const int MinimumProductMajorVersion = 16;` and `public const int MinimumDatabaseCompatibilityLevel = 160;`.
   - Keep the existing 3-argument overload `Validate(int engineEdition, string databaseName, ILogger? logger = null)` delegating to the 5-argument overload so existing positional callers remain source-compatible:
     ```csharp
     public static void Validate(
         int engineEdition,
         string databaseName,
         ILogger? logger = null) =>
         Validate(engineEdition, databaseName, productMajorVersion: null, compatibilityLevel: null, logger);

     public static void Validate(
         int engineEdition,
         string databaseName,
         int? productMajorVersion,
         int? compatibilityLevel,
         ILogger? logger = null)
     ```
   - Validation rules:
     - Reject unsupported `engineEdition` (not in `{2, 3, 4, 8}`).
     - Reject `engineEdition != AzureSqlManagedInstanceEdition && productMajorVersion is < MinimumProductMajorVersion` (SQL Server 2019 `15` and older fail fast; Azure SQL MI `EngineEdition = 8` is exempt because it reports `ProductMajorVersion = 12`).
     - Reject `compatibilityLevel is < MinimumDatabaseCompatibilityLevel` across **all** supported editions (`2, 3, 4, 8`) with actionable remediation: `ALTER DATABASE [<databaseName>] SET COMPATIBILITY_LEVEL = 160;`.
     - Emit `LogExpressEditionWarning` when `engineEdition == ExpressOrLocalDbEdition`.
     - Update exception text and XML docs to reference `SQL Server 2022/2025 (Windows/Linux) or Azure SQL Managed Instance (EngineEdition 2, 3, 4, or 8; COMPATIBILITY_LEVEL >= 160)`.
6. **`src/ServiceBroker.Net.Service/Configuration/TopologyOptions.cs` & `SqlServerTransportOptions.cs`:**
   - Add `public int MaxMessageSizeBytes { get; set; } = SystemTextJsonMessageSerializer.DefaultMaxMessageSizeBytes;` to `TopologyOptions`.
   - Copy `MaxMessageSizeBytes = MaxMessageSizeBytes` inside `SqlServerTransportOptions.ToTopologyOptions(...)`.
7. **`src/ServiceBroker.Net.Service/Topology/ITopologyModel.cs` & `TopologyModel.cs`:**
   - Bump `CurrentSchemaVersion = 5`, `LibraryVersion = "2.4.0"`, and `CurrentSchemaDescription = "ServiceBroker.NET v2.4 topology with T-SQL native publish/send bridge"`.
   - Add constants:
     - `TSqlDialogPoolTableName = "TSqlDialogPool"`
     - `DefaultTSqlInitiatorQueueName = "q_tsql_initiator"`
     - `SendStoredProcedureName = "sp_Send"`
     - `PublishStoredProcedureName = "sp_Publish"`
     - `DefaultSqlProducerRoleName = "sb_sql_producer"`
     - `DefaultTSqlDialogPoolSize = 16`
     - `DefaultTSqlDialogLifetimeSeconds = 3600`
     - `TSqlInitiatorServicePath = "/services/system/tsql-initiator"`
   - Add `TSqlDialogPoolTableName` to `FixedMetadataTables` (now 8 tables).
   - Add properties to `ITopologyModel` & `TopologyModel`:
     - `string TSqlInitiatorQueueName { get; }`
     - `string TSqlInitiatorServiceUri { get; }`
     - `int MaxMessageSizeBytes { get; }`
     - `IReadOnlyList<string> StoredProcedures { get; }` (`[SendStoredProcedureName, PublishStoredProcedureName]`)
   - In `TopologyModel.Build(options)`: validate `options.MaxMessageSizeBytes > 0`, register `[sb].[q_tsql_initiator]` queue and `{servicePrefix}/services/system/tsql-initiator` service bound to `[messagingContractUri]`.
8. **`src/ServiceBroker.Net.Service/Topology/TopologyScriptGenerator.cs`:**
   - In `GenerateProvisioningStatements(model)`:
     - Add `BuildTSqlDialogPoolTableSql(model.SchemaName)` as the 8th metadata table (`PK ([TargetService], [SlotIndex])`, columns `[TargetService]`, `[SlotIndex]`, `[ConversationHandle]`, `[CreatedAtUtc]`, `[ExpiresAtUtc]`).
     - After services, append `BuildSendStoredProcedureSql(model)` and `BuildPublishStoredProcedureSql(model)`:
       - Use `CREATE OR ALTER PROCEDURE ... WITH EXECUTE AS OWNER` with strictly zero dynamic SQL (`EXEC`/`sp_executesql`).
       - Implement exact `MessageEnvelope` v1.0 camelCase JSON via `JSON_OBJECT(... ABSENT ON NULL)`, `JSON_ARRAY(@MessageType)`, `JSON_QUERY`, and `JSON_MODIFY`.
       - Validate `@HeadersJson` with `ISJSON(@HeadersJson, OBJECT) = 1` + `OPENJSON` (string values only, key `1..256`, value `<= 4096`, forbid `sb-*` prefix, total headers `<= 64`).
       - Inject system headers `sb-source = "tsql"`, `sb-message-kind = "command"` (`sp_Send`) / `"event"` (`sp_Publish`), optional `sb-partition-key`, optional `sb-routing-key`.
       - Encode `@envelopeJson` to UTF-8 `VARBINARY(MAX)` via local table variable `VARCHAR(MAX) COLLATE Latin1_General_100_CI_AS_SC_UTF8`.
       - Enforce explicit `THROW 51001`–`51011`, state `1` before any `SEND`.
       - Hot path: read-only `SELECT` from `[sb].[TSqlDialogPool]`; cold start only: `UPDLOCK, HOLDLOCK` -> `BEGIN DIALOG` -> `INSERT`; slot hashing via unsigned 4-byte `BIGINT` modulo `16` (`HASHBYTES('SHA2_256', @PartitionKey)` or `NEWID()`).
       - `sp_Publish`: query distinct subscribers `ORDER BY [SubscriberService] ASC`, loop in canonical ascending order, return `@MatchedSubscribers OUTPUT` (`0` when unsubscribed).
   - In `GenerateProvisioningScript(model, grantRoleName = null, includeDlqReceiveGrant = true, sqlProducerRoleName = null)`:
     - Emit `GO` immediately before and after every `CREATE OR ALTER PROCEDURE` statement.
     - Update header comment to state `SQL Server 2022+ / Azure SQL MI (COMPATIBILITY_LEVEL >= 160)`.
     - Append `GenerateSqlProducerGrantScript(model, sqlProducerRoleName)` when `sqlProducerRoleName` is non-whitespace.
   - In `GenerateLeastPrivilegeGrantScript(...)`:
     - Add `GRANT SELECT, INSERT, UPDATE, DELETE ON [{schema}].[TSqlDialogPool] TO [{role}];`.
   - Add:
     ```csharp
     public static string GenerateSqlProducerGrantScript(
         ITopologyModel model,
         string producerRoleName = TopologyModel.DefaultSqlProducerRoleName)
     ```
     emitting strictly `GRANT EXECUTE ON [{schema}].[sp_Send] TO [{role}];` and `GRANT EXECUTE ON [{schema}].[sp_Publish] TO [{role}];` (zero `RECEIVE`, zero DDL, zero direct table/service grants).
9. **`src/ServiceBroker.Net.Service/Topology/TopologyProvisioner.cs`:**
   - Update `ProbeReadinessSql` and `BrokerReadinessInfo` to read `ProductMajorVersion` (`CAST(SERVERPROPERTY('ProductMajorVersion') AS INT)`) and `CompatibilityLevel` (`CAST(d.compatibility_level AS INT)`), and pass both to `EngineEditionValidator.Validate(...)`.
   - Add `ProcedureExistsSql` and validate `model.StoredProcedures` inside `ValidateRequiredObjectsAsync` (`missing.Add($"PROCEDURE:[{model.SchemaName}].[{procName}]")`).
   - Update `PurgeBrokerStateTablesAsync` to include `DELETE FROM {tsqlDialogPoolTable};`.

---

## 3. Unit Tests (Wave 1)

1. **Update `src/ServiceBroker.Net.Tests/Unit/EngineEditionValidatorTests.cs`:**
   - `SqlServer2019ProductMajorVersion15IsRejectedOnOnPremEditions` (editions `2, 3, 4` with `productMajorVersion: 15`, `compatibilityLevel: 160`).
   - `SqlServer2022And2025WithCompat160AreAccepted` (`16`/`17` with `160`/`170`).
   - `AzureSqlManagedInstanceWithProductMajorVersion12AndCompat160IsAccepted`.
   - `DatabaseCompatibilityLevelBelow160IsRejectedAcrossAllSupportedEditions` (editions `2, 3, 4, 8` with `compatibilityLevel: 150`).
2. **Update hardcoded Schema v4 assertions:**
   - `src/ServiceBroker.Net.Tests/Unit/TopologyModelAndScriptGeneratorTests.cs` (`CurrentSchemaVersion == 5`, 8 tables, `q_tsql_initiator`, `sp_Send`, `sp_Publish`).
   - `src/ServiceBroker.Net.Tests/Unit/TemporaryEndpointServiceUnitTests.cs` (`CurrentSchemaVersion == 5`).
3. **Create `src/ServiceBroker.Net.Tests/Unit/TSqlTopologyScriptTests.cs`:**
   - Deterministic script contains `[sb].[TSqlDialogPool]`, `[sb].[q_tsql_initiator]`, `//servicebroker.net/services/system/tsql-initiator`, `CREATE OR ALTER PROCEDURE [sb].[sp_Send]`, `CREATE OR ALTER PROCEDURE [sb].[sp_Publish]`, `WITH EXECUTE AS OWNER`, `Latin1_General_100_CI_AS_SC_UTF8`, `JSON_OBJECT`, `ABSENT ON NULL`, `JSON_MODIFY`, `GO` batch separators before/after both procedures, and configured `MaxMessageSizeBytes`.
   - `GenerateSqlProducerGrantScript` emits ONLY `GRANT EXECUTE` on `sp_Send` and `sp_Publish` (assert zero `RECEIVE`, zero `CREATE`, zero `ALTER`, zero `SELECT`, zero `SEND`).
   - `GenerateLeastPrivilegeGrantScript` includes DML on `[sb].[TSqlDialogPool]` and `RECEIVE` on `[sb].[q_tsql_initiator]` with zero DDL.

---

## 4. Verification Gate (Wave 1)

```powershell
dotnet --version
dotnet format ServiceBroker.Net.slnx --verify-no-changes
dotnet build ServiceBroker.Net.slnx --configuration Release
dotnet test src/ServiceBroker.Net.Tests --configuration Release --no-build --filter TestCategory=Unit
```
