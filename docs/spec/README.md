# ServiceBroker.NET Technical Specification Index

**Project:** ServiceBroker.NET  
**Target Framework:** `.NET 10` (`net10.0`)  
**Transport:** Native Microsoft SQL Server Service Broker (`Microsoft.Data.SqlClient`)  
**Specification Version:** `1.0 (Baseline Draft)`

---

## Purpose

This directory contains the authoritative technical specification for **ServiceBroker.NET**. It is designed so that human engineering teams or AI coding agents can implement the framework incrementally—phase by phase—without needing to redesign the architecture or guess SQL Server Service Broker semantics.

> **Important:** For AI coding agents working in this repository, read [AGENTS.md](../../AGENTS.md) before modifying code or beginning any implementation phase.

---

## Specification Document Map

```mermaid
flowchart LR
    S00["00 Overview"] --> S01["01 Functional Reqs"]
    S00 --> S02["02 Non-Functional Reqs"]
    S01 & S02 --> S03["03 Architecture"]
    S03 --> S04["04 Service Broker"]
    S03 --> S05["05 Message Protocol"]
    S03 --> S06["06 Public API"]
    S04 & S06 --> S07["07 Transactions"]
    S04 & S07 --> S08["08 Reliability"]
    S04 & S08 --> S09["09 Performance"]
    S04 & S05 --> S10["10 Security"]
    S01 & S02 & S07 & S08 & S09 & S10 --> S11["11 Testing Strategy"]
    S01 & S02 & S11 --> S12["12 Roadmap &amp; Traceability"]
    S03 -. Rationale .-> ADRs["adr/ ADR-001..ADR-010"]
```

### Core Specifications

| Document | ID | Focus Area |
| :--- | :--- | :--- |
| [00-project-overview.md](00-project-overview.md) | `SPEC-00` | Vision, goals, non-goals, supported SQL Server environments, stack, licensing, constraints. |
| [01-functional-requirements.md](01-functional-requirements.md) | `SPEC-01` | Normative catalog of 44 Functional Requirements (`FR-001`–`FR-044`) with priorities, acceptance criteria, and phases. |
| [02-non-functional-requirements.md](02-non-functional-requirements.md) | `SPEC-02` | Measurable catalog of 20 Non-Functional Requirements (`NFR-001`–`NFR-020`) with explicit performance baselines. |
| [03-architecture.md](03-architecture.md) | `SPEC-03` | System architecture, solution/package boundaries, component map, internal abstractions, hosted runtime lifecycle. |
| [04-service-broker.md](04-service-broker.md) | `SPEC-04` | Exact SQL Server Service Broker integration: five foundational Service Broker architectural realities, naming, contracts, queues, services, dialog pooling, conversation group partitioning, 1-to-many Pub/Sub over 1-to-1 dialogs, T-SQL patterns, provisioning, platform boundaries, permissions, and migrations. |
| [05-message-protocol.md](05-message-protocol.md) | `SPEC-05` | Wire-level UTF-8 JSON envelope, URN message type IDs (no CLR names), `System.Text.Json`, reserved headers, versioning & compatibility. |
| [06-public-api.md](06-public-api.md) | `SPEC-06` | Complete `.NET 10` MassTransit-inspired public API, DI lifetimes, fluent configuration, exceptions, and code examples. |
| [07-transactions.md](07-transactions.md) | `SPEC-07` | Transactional `SEND`/`RECEIVE`, atomic application transaction enlistment, savepoints, crash recovery, EOIO vs. at-least-once semantics. |
| [08-reliability.md](08-reliability.md) | `SPEC-08` | Four-tier reliability: savepoint immediate retries, `DialogTimer` delayed redelivery, `PoisonMessageGuard`, native DLQ, outage recovery. |
| [09-performance.md](09-performance.md) | `SPEC-09` | Conversation-group concurrency, multi-instance scale-out, `RECEIVE` batching, connection pooling, backpressure, benchmark methodology. |
| [10-security.md](10-security.md) | `SPEC-10` | Least-privilege SQL roles, TLS & dialog security, SQL injection/XXE prevention, payload redaction, credential management. |
| [11-testing.md](11-testing.md) | `SPEC-11` | Unit (`UT-*`) and real SQL Server Testcontainers integration (`IT-*`) suites, fixtures, acceptance gates, CI requirements. |
| [12-roadmap.md](12-roadmap.md) | `SPEC-12` | 12 sequential implementation phases, dependency DAG, complete Requirements-to-Tests Traceability Matrix, and Unresolved Questions (`OQ-01`–`OQ-07`). |

### Architecture Decision Records (`adr/`)

| ADR | Title | Status |
| :--- | :--- | :--- |
| [ADR-001](adr/ADR-001.md) | Native SQL Server Service Broker as Messaging Transport | Accepted |
| [ADR-002](adr/ADR-002.md) | Message Envelope Format and Single Transport Message Type | Accepted |
| [ADR-003](adr/ADR-003.md) | Conversation Lifecycle Management and Pooled Dialog Recycling | Accepted |
| [ADR-004](adr/ADR-004.md) | Consumer Concurrency and Conversation Group Strategy | Accepted |
| [ADR-005](adr/ADR-005.md) | Transaction Management and Savepoint-Based Failure Isolation | Accepted |
| [ADR-006](adr/ADR-006.md) | Topology Provisioning and Migration Strategy | Accepted |
| [ADR-007](adr/ADR-007.md) | Publish/Subscribe via Subscription Registry and Native Multicast SEND | Accepted |
| [ADR-008](adr/ADR-008.md) | Retry, Delayed Redelivery (DialogTimer), and Native DLQ Poison Message Handling | Accepted |
| [ADR-009](adr/ADR-009.md) | Request/Response Protocol and Per-Instance Reply Endpoint Routing | Accepted |
| [ADR-010](adr/ADR-010.md) | External .NET Worker Activation vs. SQL Server Internal Activation | Accepted |

---

## How to Use This Specification

1. **Architects & Reviewers:** Start with `00-project-overview.md`, review `04-service-broker.md`, `07-transactions.md`, and `adr/`, and resolve any open questions (`OQ-01`–`OQ-07`) listed in `12-roadmap.md`.
2. **Implementing Developers & AI Agents:** Follow `AGENTS.md` and execute one phase at a time from `12-roadmap.md`, consulting the referenced `SPEC-*` and `ADR-*` documents and verifying every mapped requirement (`FR-*` / `NFR-*`) and test ID (`UT-*` / `IT-*`) before marking the phase done.
