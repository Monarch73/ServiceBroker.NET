# AGENTS.md — AI Coding Agent Instructions for ServiceBroker.NET

This file defines mandatory rules for all AI coding agents and contributors working on **ServiceBroker.NET**.

---

## 1. The Specification Is the Single Source of Truth

- The complete authoritative technical specification lives in [`docs/spec/`](docs/spec/README.md).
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

Never violate these core constraints (see [`ADR-001`](docs/spec/adr/ADR-001.md)–[`ADR-010`](docs/spec/adr/ADR-010.md)):

1. **No Table-Based Message Queues:** Never implement message queues using ordinary SQL tables or polling loops. All queued messages (including DLQs and reply queues) MUST use native SQL Server Service Broker `QUEUE`s and `WAITFOR (RECEIVE ...)`.
2. **No `END CONVERSATION WITH CLEANUP` in Runtime Code:** `WITH CLEANUP` is strictly forbidden in `ServiceBroker.Net` and `ServiceBroker.Net.Abstractions`. It is permitted **only** behind explicit `--force` confirmation flags in `ServiceBroker.Net.Cli` (Phase 11).
3. **No CLR Assembly-Qualified Names on the Wire:** Never emit `Type.AssemblyQualifiedName` in serialized message envelopes. Always use URN logical message type identifiers (`SPEC-05`).
4. **No String-Interpolated SQL Values:** Always use typed `SqlParameter` bindings for values, and strict allowlist validation + bracket escaping for SQL identifiers (`NFR-010`).
5. **No Payload or Credential Logging by Default:** Never log raw connection strings, SQL passwords, or message bodies unless explicit debug opt-in is configured (`NFR-011`).
6. **Target Framework & Hygiene:** Strictly `.NET 10` (`net10.0`), `Nullable=enable`, `TreatWarningsAsErrors=true`, `Microsoft.Data.SqlClient`, `System.Text.Json`, and MSTest 4.x (`NFR-012`).

---

## 4. Requirements & Architectural Change Protocol

- **Never silently change, drop, or reinterpret requirements.**
- If an implementation constraint, SQL Server behavior, or ambiguity conflicts with an existing `FR-*` or `NFR-*`:
  1. Stop and surface the conflict clearly to the user/maintainer.
  2. Propose concrete options and a recommendation.
  3. Only after approval, update the affected `docs/spec/*.md` file(s) and traceability matrix.
- **Architectural changes require an ADR:** Any deviation from an accepted decision in `docs/spec/adr/` requires creating a new ADR (e.g., `ADR-011.md`) or superseding the existing ADR (`Status: Superseded by ADR-XXX`) before implementing the change.
- **Unresolved Questions (`OQ-01`–`OQ-07`):** Check [`docs/spec/12-roadmap.md#4-consolidated-unresolved-questions-register`](docs/spec/12-roadmap.md) before starting the phase where an `OQ-*` applies. Follow the documented recommended default unless the maintainer specifies otherwise, and record the finalized decision in the spec.

---

## 5. Testing Is Mandatory (Real SQL Server Required)

- Every phase MUST include all unit tests (`UT-*`) and real SQL Server integration tests (`IT-*`) mapped to that phase in [`docs/spec/11-testing.md`](docs/spec/11-testing.md) and [`docs/spec/12-roadmap.md`](docs/spec/12-roadmap.md).
- Mocking SQL Server is **never** sufficient to mark a Service Broker transport, provisioning, transaction, concurrency, or reliability requirement complete. Integration tests MUST run against a real SQL Server instance (via `Testcontainers.MsSql` or configured test instance).
- A phase is **NOT Done** until:
  - `dotnet build --configuration Release` passes with **0 warnings** and **0 errors**.
  - All unit tests pass (`< 15s`).
  - All integration tests for the current and all previously completed phases pass.
  - Core code coverage meets `>= 80%` (`NFR-013`).

---

## 6. Traceability & Documentation Maintenance

- Every implemented requirement (`FR-*`, `NFR-*`) MUST be traceable to:
  - Production code implementing it,
  - Automated unit and/or integration tests verifying its acceptance criteria (tag or reference the `FR-*` / `NFR-*` / `IT-*` ID in test documentation/traits where helpful).
- **Update documentation alongside implementation:** When completing a phase, update progress notes, XML doc comments on all public APIs, and any affected spec/ADR status or resolved `OQ-*` entries in the same PR/commit.
- Keep commits and pull requests scoped cleanly to the single active implementation phase.
