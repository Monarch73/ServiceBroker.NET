# Wave 4 — Documentation, Package READMEs, Release Gate & Dual Review

- **Parent Plan:** [`README.md`](./README.md)
- **Executor:** `dotnet-implementer` (`Workspace: "inherit"`) + parallel read-only `dotnet-reviewer` & `dotnet-clean-reviewer`
- **Primary Acceptance Criteria:** `AC-14` (docs/READMEs), `AC-15`, `AC-16`

---

## 1. Goal

Remove all remaining active SQL Server 2019 references, document Feature #22 with copy-pasteable T-SQL/ERP/trigger/DBA examples and NuGet-safe absolute GitHub URLs in package READMEs, run the full `.NET 10` Release gate & 7-package `.nupkg` audit, pass parallel read-only dual review (`0` Blocker, `0` Major), and close Feature #22 status.

---

## 2. Documentation & Package README Checklist (Zero Third-Party Trademarks, Pure LF)

1. **`README.md`:**
   - Update SQL Server badge (`2022 | 2025 | Azure SQL MI`), Mermaid diagram (`Microsoft SQL Server 2022 / 2025 / Azure SQL MI`), and "When to Choose" (`SQL Server 2022, 2025, or Azure SQL Managed Instance`, `COMPATIBILITY_LEVEL >= 160`).
   - Add a **Native T-SQL Bridge (`[sb].[sp_Send]` / `[sb].[sp_Publish]`)** row to the Architectural Comparison table and update total metric count (`52` -> `55`).
2. **`docs/developer-guide.md`:**
   - Update integration test comment (`# Real SQL Server 2022 Integration tests (Testcontainers.MsSql)`).
   - Add **T-SQL Native Publish & Send Bridge (`[sb].[sp_Send]` & `[sb].[sp_Publish]`)** section with copy-pasteable examples:
     - ERP stored procedure `sp_Send`.
     - Transactional `AFTER INSERT` trigger `sp_Publish` (`COMMIT` vs `ROLLBACK`).
     - ETL batch with `@PartitionKey`, `@TimeToLiveSeconds`, `@HeadersJson`, and `@RoutingKey`.
     - `.NET 10` consumer checking `ServiceBrokerHeaders.Source == ServiceBrokerHeaders.Sources.TSql`.
3. **`docs/operations-runbook.md`:**
   - Update version references (`v2.4`, Schema v5) and Supported Platforms table (drop SQL Server 2019; document `ProductMajorVersion >= 16` + `COMPATIBILITY_LEVEL >= 160` + Azure SQL MI exemption note).
   - Add **T-SQL Native Producer Onboarding (`sb_sql_producer`)** section: exporting `GET /api/v1/topology/script?grantRole=sb_service_runtime&sqlProducerRole=sb_sql_producer`, creating the role & adding ERP/ETL logins with zero `RECEIVE`/DDL/table rights, `WITH EXECUTE AS OWNER` + `TRUSTWORTHY = OFF` security rationale, trigger batching best practices, `NEW_BROKER` purge of `[sb].[TSqlDialogPool]`, Event IDs `4013`–`4015`, and `servicebroker.tsql.*` metrics.
4. **`docs/configuration-and-security-reference.md`:**
   - Update SQL Server prerequisites (`SQL Server 2022+ / Azure SQL MI`, `COMPATIBILITY_LEVEL >= 160`), Schema v5 summary (`LibraryVersion = "2.4.0"`), `GET /api/v1/topology/script?grantRole=...&sqlProducerRole=...`, and `PipelineOverviewDto.TSqlInitiatorQueueDepth`.
5. **`docs/migration-from-amqp-brokers.md`:**
   - Update Incremental Migration Checklist (`SQL Server 2022, 2025, or Azure SQL Managed Instance` with `COMPATIBILITY_LEVEL >= 160`, Schema v5).
6. **`deploy/helm/servicebroker/README.md`:**
   - Update Prerequisites (`SQL Server 2022 / 2025 / Azure SQL Managed Instance`, `COMPATIBILITY_LEVEL >= 160`).
7. **`src/ServiceBroker.Net.Client/README.md`:**
   - Update Prerequisites (`SQL Server 2022 / 2025 or Azure SQL Managed Instance`, NuGet-safe absolute GitHub URLs).
8. **`src/ServiceBroker.Net.Abstractions/README.md`:**
   - Document `ServiceBrokerHeaders.Source`, `ServiceBrokerHeaders.Sources.TSql`, `ServiceBrokerHeaders.RoutingKey`, `servicebroker.tsql.*` metrics, `PipelineOverviewDto.TSqlInitiatorQueueDepth`, and `TopologyScriptResponse.SqlProducerRole` (NuGet-safe absolute GitHub URLs).
9. **Roadmap & Spec Closure:**
   - Update [`docs/fullfeature/22-tsql-native-enqueue-procedures.md`](../22-tsql-native-enqueue-procedures.md) (align Schema v5, canonical `MessageEnvelope` v1.0 keys, and `//servicebroker.net/services/system/tsql-initiator` URI; mark Done).
   - Update [`docs/fullfeature/22/README.md`](./README.md) (mark `Implemented`).
   - Update [`docs/fullfeature/README.md`](../README.md) (mark Feature #22 **Done**).

*(Note: historical ADRs under `docs/spec/` and completed feature plans under `docs/fullfeature/3`–`19` are left untouched as historical records.)*

---

## 3. Full Verification Gate & Parallel Dual Review

1. Confirm `dotnet --version` starts with `10.`.
2. `dotnet format ServiceBroker.Net.slnx --verify-no-changes`
3. `dotnet build ServiceBroker.Net.slnx --configuration Release` (`0 Warning(s), 0 Error(s)`).
4. Pack all 7 NuGet libraries (`--configuration Release --no-build`) and verify `EnablePackageValidation`, dependency boundaries (`Abstractions` zero external deps), embedded READMEs, and XML docs.
5. Run full `Unit` tests (`ServiceBroker.Net.Tests` + `ServiceBroker.Net.Aspire.Hosting.Tests`) and full `Integration` tests (`ServiceBroker.Net.Tests`).
6. Automated hygiene audit:
   - Zero active SQL Server 2019 references in `src/`, `README.md`, `deploy/helm/servicebroker/README.md`, `docs/operations-runbook.md`, `docs/configuration-and-security-reference.md`, `docs/developer-guide.md`, and `docs/migration-from-amqp-brokers.md`.
   - Zero third-party trademarks in new/modified files.
   - Pure UTF-8 without BOM, pure LF (`\n`), single trailing LF, zero broken links.
   - Zero local agent files (`AGENTS.md`, `GEMINI.md`, `.agents/`, `.agent/`, `_agents/`, `_agent/`) modified or staged.
7. Launch parallel read-only **`dotnet-reviewer`** and **`dotnet-clean-reviewer`** (`EnableWriteTools: false`); resolve any Blocker/Major findings and re-verify until both return **`PASS` (`0` Blocker, `0` Major)**.
