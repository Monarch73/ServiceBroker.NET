# AGENTS.md — AI Coding Agent Instructions for ServiceBroker.NET

This file defines mandatory rules for all AI coding agents and contributors working on **ServiceBroker.NET**.

---

## 1. The Specification Is the Single Source of Truth

- The complete authoritative technical specification lives in [`docs/spec/`](docs/spec/README.md) (Specification **v2.0 — Client–Server Architecture**).
- Before writing any code, you MUST read:
  1. [`docs/spec/README.md`](docs/spec/README.md) (index)
  2. [`docs/spec/12-roadmap.md`](docs/spec/12-roadmap.md) (current phase scope, dependencies, acceptance criteria, traceability)
  3. All specification documents (`00`–`11`) and ADRs (`docs/spec/adr/ADR-*.md`) referenced by the phase you are implementing.
- Do **not** invent alternative architectures, naming conventions, wire formats, or SQL schemas that contradict the specification.

---

## 2. Follow the Approved Phased Roadmap Strictly

- Implementation MUST follow the 12-phase roadmap in [`docs/spec/12-roadmap.md`](docs/spec/12-roadmap.md).
- **Tackle ONLY ONE implementation phase at a time.**
- Do **not** pull features, abstractions, or dependencies forward from future phases ("while I'm here" scope creep is forbidden).
- Do **not** begin Phase `N` until all dependency phases listed for Phase `N` in `12-roadmap.md` are complete and their automated tests pass.

---

## 3. Non-Negotiable Technical Guardrails

Never violate these core constraints (see [`ADR-001`](docs/spec/adr/ADR-001.md)–[`ADR-013`](docs/spec/adr/ADR-013.md)):

1. **No Table-Based Message Queues:** Never implement message queues using ordinary SQL tables or polling loops. All queued messages (including DLQs and reply queues) MUST use native SQL Server Service Broker `QUEUE`s and `WAITFOR (RECEIVE)` inside `ServiceBroker.Net.Service`.
2. **Strict Client–Server Boundary (`ADR-011`):** `ServiceBroker.Net.Service` is the **sole** runtime component connecting to SQL Server via `Microsoft.Data.SqlClient`. `ServiceBroker.Net.Client` and `ServiceBroker.Net.Abstractions` MUST NEVER depend on `Microsoft.Data.SqlClient` or hold SQL Server credentials; clients communicate exclusively with `ServiceBroker.Net.Service` over gRPC (HTTP/2).
3. **No `END CONVERSATION WITH CLEANUP` in Runtime Code:** `WITH CLEANUP` is strictly forbidden in all automated messaging runtime code paths (`ServiceBroker.Net.Service` transport/workers, `ServiceBroker.Net.Client`, `ServiceBroker.Net.Abstractions`). It is permitted **only** behind explicitly double-confirmed, opt-in administrative Management API / WebUI operations (Phase 11, `ADR-003`, `ADR-012`).
4. **No CLR Assembly-Qualified Names on the Wire:** Never emit `Type.AssemblyQualifiedName` in serialized message envelopes (either over gRPC or in SQL Service Broker bodies). Always use URN logical message type identifiers (`SPEC-05`, `ADR-002`).
5. **No String-Interpolated SQL Values:** Always use typed `SqlParameter` bindings for values, and strict allowlist validation + bracket escaping for SQL identifiers (`NFR-010`).
6. **No Payload or Credential Logging/Exposure by Default:** Never log or expose raw connection strings, SQL passwords, or message bodies in logs, traces, health checks, Management API, or the unauthenticated Monitoring WebUI unless explicit opt-in diagnostic/inspection configuration is enabled (`NFR-011`, `ADR-012`).
7. **Production vs. TestBench Isolation (`ADR-013`):** Never bundle `ServiceBroker.Net.TestBench` (REST fault-injection harness / MCP server) into the production `ServiceBroker.Net.Service` container image (`NFR-022`).
8. **Target Framework & Hygiene:** Strictly `.NET 11` (`net11.0`), `Nullable=enable`, `TreatWarningsAsErrors=true`, `Microsoft.Data.SqlClient` (Service & TestBench only), `System.Text.Json`, gRPC/HTTP2, ASP.NET Core OpenAPI, and MSTest 4.x (`NFR-012`).

---

## 4. Requirements & Architectural Change Protocol

- **Never silently change, drop, or reinterpret requirements.**
- If an implementation constraint, SQL Server behavior, or ambiguity conflicts with an existing `FR-*` or `NFR-*`:
  1. Stop and surface the conflict clearly to the user/maintainer.
  2. Propose concrete options and a recommendation.
  3. Only after approval, update the affected `docs/spec/*.md` file(s) and traceability matrix.
- **Architectural changes require an ADR:** Any deviation from an accepted decision in `docs/spec/adr/` requires creating a new ADR (e.g., `ADR-014.md`) or superseding the existing ADR (`Status: Superseded by ADR-XXX`) before implementing the change.
- **Unresolved Questions (`OQ-01`–`OQ-09`):** Check [`docs/spec/12-roadmap.md#4-consolidated-unresolved-questions-register`](docs/spec/12-roadmap.md) before starting the phase where an `OQ-*` applies. Follow the documented recommended default unless the maintainer specifies otherwise, and record the finalized decision in the spec.

---

## 5. Testing Is Mandatory (Real SQL Server & TestBench E2E Required)

- Every phase MUST include all unit tests (`UT-*`), real SQL Server integration tests (`IT-*`), and TestBench-assisted E2E tests (`E2E-*`) mapped to that phase in [`docs/spec/11-testing.md`](docs/spec/11-testing.md) and [`docs/spec/12-roadmap.md`](docs/spec/12-roadmap.md), hosted in `src/ServiceBroker.Net.Tests` using `[TestCategory("Unit")]`, `[TestCategory("Integration")]`, `[TestCategory("E2E")]`, and `[TestCategory("Performance")]`.
- Mocking SQL Server is **never** sufficient to mark a Service Broker transport, provisioning, transaction, concurrency, or reliability requirement complete. Integration and E2E tests MUST run against a real SQL Server instance (via `Testcontainers.MsSql`, the Service Stack's optional MSSQL container, or a configured external SQL Server instance).
- A phase is **NOT Done** until:
  - `dotnet build --configuration Release` passes with **0 warnings** and **0 errors**.
  - All unit tests pass (`dotnet test --filter TestCategory=Unit`, `< 15s`).
  - All integration and E2E tests for the current and all previously completed phases pass.
  - Core code coverage across `ServiceBroker.Net.Abstractions`, `ServiceBroker.Net.Client`, and `ServiceBroker.Net.Service` meets `>= 80%` (`NFR-013`).

---

## 6. Traceability & Documentation Maintenance

- Every implemented requirement (`FR-*`, `NFR-*`) MUST be traceable to:
  - Production code implementing it,
  - Automated unit, integration, and/or E2E tests verifying its acceptance criteria (tag or reference the `FR-*` / `NFR-*` / `IT-*` / `E2E-*` ID in test documentation/traits where helpful).
- **Update documentation alongside implementation:** When completing a phase, update progress notes, XML doc comments on all public APIs, and any affected spec/ADR status or resolved `OQ-*` entries in the same PR/commit.
- Keep commits and pull requests scoped cleanly to the single active implementation phase.
