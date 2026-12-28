# Wave 5 — Documentation, Package READMEs, Release Gate & Parallel Dual Review

- **Parent Plan:** [`README.md`](./README.md)
- **Executor:** `dotnet-implementer` (`Workspace: "inherit"`) + Parallel Read-Only `dotnet-reviewer` & `dotnet-clean-reviewer`
- **Primary Acceptance Criteria:** `AC-17`, `AC-18`

---

## 1. Goal

Update all user-facing documentation and NuGet package READMEs with zero third-party trademarks and NuGet-safe absolute GitHub URLs, run the full `.NET 10` Release + 7-package `.nupkg` validation gate, complete parallel independent dual review (`0` Blocker, `0` Major), and close Feature #11 status across the roadmap.

---

## 2. Files to Update

All files strictly UTF-8 (no BOM), pure LF (`\n`), zero third-party trademarks, and NuGet-safe absolute GitHub links (`https://github.com/Monarch73/ServiceBroker.NET/blob/main/...`) inside all `src/*/README.md` files:

1. **`README.md`:** Add Topic Wildcard Routing Keys (`*` / `#`), Header Routing (`All` / `Any`), and Alternate Fallback Endpoints to feature overview and capability highlights.
2. **`docs/developer-guide.md`:** Document `SendContext.RoutingKey`, `ConsumeContext.RoutingKey`, `BindRoutingKey<T>`, `BindHeaders<T>`, `Bind<T>`, `RecurringScheduleOptions.RoutingKey`, T-SQL `[sb].[sp_Publish]` with `@RoutingKey`/`@HeadersJson`, `AlternateEndpoint`, and `ITestHarness` testing examples.
3. **`docs/configuration-and-security-reference.md`:** Document `SqlServerTransportOptions.AlternateEndpoint`, `AlternateEndpointsByMessageType`, Schema v6 `[sb].[Subscriptions]` & `[sb].[fn_MatchRoutingKey]`, T-SQL error `51012`, and alternate endpoint ACL semantics.
4. **`docs/operations-runbook.md`:** Document Schema v5 -> v6 upgrade & `ValidateOnly` checks, `servicebroker.publish.alternate_routed` metric, `EventId 1014`/`1015` loop-prevention logs, and `BindingKey`-scoped subscription retirement via REST API / WebUI.
5. **`docs/migration-from-amqp-brokers.md`:** Update topic exchange, headers exchange, and alternate exchange migration rows to show native Feature #11 parity (`BindRoutingKey`, `BindHeaders`, `Bind`, `AlternateEndpoint`).
6. **`src/ServiceBroker.Net.Abstractions/README.md`:** Document `SendContext.RoutingKey`, `ConsumeContext.RoutingKey`, `SubscriptionRouteMatcher`, and `HeaderMatchMode`.
7. **`src/ServiceBroker.Net.Client/README.md`:** Document `BindRoutingKey`, `BindHeaders`, `Bind`, and publishing with `RoutingKey`.
8. **`src/ServiceBroker.Net.Testing/README.md`:** Document `ITestHarness` topic/header routing and `TestHarnessOptions.AlternateEndpoint`.
9. **Status Closure:**
   - Update `docs/fullfeature/11/README.md` (`Status: Implemented`).
   - Update `docs/fullfeature/11-routing-keys-topic-and-header-routing.md` (mark Implemented, point to `docs/fullfeature/11/README.md`, and remove legacy third-party brand names).
   - Update `docs/fullfeature/README.md` (Feature #11 status -> `**Done**`, and update title from "Alternate Exchanges" to "Alternate Endpoints").

---

## 3. Full Release Gate, 7-Package Audit & Parallel Dual Review

1. **Deterministic Gate:**
   - Confirm `dotnet --version` starts with `10.`.
   - `dotnet format ServiceBroker.Net.slnx --verify-no-changes`
   - `dotnet build ServiceBroker.Net.slnx --configuration Release` (`0 Warning(s), 0 Error(s)`)
   - Pack all 7 packable NuGet packages (`dotnet pack --configuration Release --no-build -m:1 -p:UseSharedCompilation=false` with `<EnablePackageValidation>true</EnablePackageValidation>`):
     1. `ServiceBroker.Net.Abstractions`
     2. `ServiceBroker.Net.Client`
     3. `ServiceBroker.Net.Testing`
     4. `ServiceBroker.Net.Outbox.Abstractions`
     5. `ServiceBroker.Net.EntityFrameworkCore`
     6. `ServiceBroker.Net.Sagas`
     7. `ServiceBroker.Net.Aspire.Hosting`
   - Run full Unit tests across `ServiceBroker.Net.Tests` and `ServiceBroker.Net.Aspire.Hosting.Tests` (including `ArchitectureGuardTests` verifying zero `WITH CLEANUP`, `RCS1060`, and all namespace DAGs).
   - Run full SQL Server Integration tests (`TopicHeaderAndAlternateRoutingIntegrationTests` + `TSqlNativeBridgeIntegrationTests` + subscription/publish regression suites).
2. **Hygiene Audit:**
   - Zero third-party trademarks across all modified/created files.
   - Pure LF line endings across all code/config/docs (zero CRLF drift).
   - Zero staged/tracked local agent files (`AGENTS.md`, `.agents/`, etc.).
3. **Parallel Independent Read-Only Dual Review:**
   - Launch `dotnet-reviewer` and `dotnet-clean-reviewer` in parallel (`EnableWriteTools: false`).
   - Fix any Blocker or Major findings and re-run deterministic gate until both reviewers return **`PASS` (`0` Blocker, `0` Major)**.
