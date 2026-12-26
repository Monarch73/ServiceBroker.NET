# Wave 4 — Documentation & README Updates

## Goal

Update all user-facing READMEs, the SQL Server Service Broker specification, and the operations runbook to document Feature #10 (Temporary / Per-Instance Fan-Out Endpoints), SQL Schema v3 (`[sb].[TemporaryEndpoints]`), least-privilege + optional temporary DDL grants, `ValidateOnly` guardrails, cardinality-safe metrics, and WebUI ephemeral visibility.

> **Legal / Trademark Guardrail:** Zero third-party broker or framework trademarks in any updated or new documentation. Frame everything positively around ServiceBroker.NET's own MIT-licensed architecture.

---

## 1. Files to Update (6)

1. **`README.md`:**
   - Add Temporary / Per-Instance Fan-Out Endpoints to the feature overview / quick-start examples (`bus.TemporaryEndpoint("cache-sync", ep => ...)`).
   - Note Schema v3 (`[sb].[TemporaryEndpoints]`), `AllowTemporaryEndpointDdl`, and `MaxTemporaryEndpoints`.
   - Mention the separated Ephemeral Fan-Out Endpoints panel in the Monitoring WebUI.
2. **`src/ServiceBroker.Net.Abstractions/README.md`:**
   - Document `TemporaryEndpointLimitExceededException`, the additive `EndpointDiagnosticsDto` properties (`IsTemporary`, `ExpiresAtUtc`, `OwnerInstanceId`, `HasDeadLetterQueue`), `ServiceBrokerDiagnostics.TemporaryEndpointMetricLabel` (`"tmp:*"`), and the `servicebroker.temporary_endpoints.*` OTel metrics.
3. **`src/ServiceBroker.Net.Client/README.md`:**
   - Document `TemporaryEndpoint(namePrefix, configure)` and default-prefix `TemporaryEndpoint(configure)`, `ITemporaryEndpointConfigurator` (`TtlAfterDisconnect`, `EnableDeadLetterQueue`), deterministic SHA-256 slug generation, `ConsumerDefinition<T>` / `PublishFaults` interop, graceful shutdown unregister, and `ValidateOnly` fail-fast behavior.
4. **`src/ServiceBroker.Net.Testing/README.md`:**
   - Document `ITestHarness.HasRegisteredEndpoint(string)`, in-memory temporary endpoint fan-out testing, virtual-time orphan reaping with `FakeTimeProvider`, and `EnableDeadLetterQueue = false` with `PublishFaults = true`.
5. **`docs/spec/04-service-broker.md`:**
   - Update schema version to **`3`** (`LibraryVersion = "2.2.0"`) and document `[sb].[TemporaryEndpoints]` table + `IX_sb_TemporaryEndpoints_State_ExpiresAtUtc` index.
   - Document zero-DDL default least-privilege runtime grants (`SELECT, INSERT, UPDATE, DELETE` on `[sb].[TemporaryEndpoints]`) and the optional `includeTemporaryEndpointDdlGrants = true` DBA helper.
   - Document the 6-step zero-`WITH CLEANUP` teardown & deferred `State = Draining` retry protocol.
6. **`docs/operations-runbook.md`:**
   - Add an operational section covering:
     - Monitoring ephemeral fan-out endpoints in the WebUI and Management API.
     - Configuring `AllowTemporaryEndpointDdl` (for `ValidateOnly`/`None` modes), `MaxTemporaryEndpoints`, `TemporaryEndpointReaperInterval`, and `MaxTemporaryEndpointTtl`.
     - Feature #04 ACL prefix globs (e.g., `AllowConsume: ["tmp-cache-sync-*"]`) and ownership enforcement.
     - Diagnosing `State = Draining` deferred drops (`EventId 7003`), orphan reaping (`EventId 7004`), cap exhaustion (`EventId 7008`), and cardinality-safe `"tmp:*"` metrics.

---

## 2. Verification Gate

1. Run a deterministic PowerShell check across all 6 modified Markdown files verifying:
   - Pure UTF-8 without BOM, pure LF (`\n`, zero CRLF), single trailing LF, zero trailing whitespace.
   - Zero broken relative file links.
   - Zero third-party broker/framework trademark occurrences.
2. Confirm `dotnet --version` starts with `10.`.
3. `dotnet format --verify-no-changes --no-restore`
4. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
