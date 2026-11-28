# ServiceBroker.NET Technical Specification Index

**Project:** ServiceBroker.NET  
**Architecture:** Client–Server Broker (`ServiceBroker.Net.Client` ↔ gRPC/HTTP2 ↔ `ServiceBroker.Net.Service` ↔ Native SQL Server Service Broker)  
**Target Framework:** `.NET 11` (`net11.0`)  
**Durable Transport Engine:** Native Microsoft SQL Server Service Broker (`Microsoft.Data.SqlClient` inside `ServiceBroker.Net.Service`)  
**Specification Version:** `2.0 (Client–Server Architecture)`

---

## Purpose

This directory contains the authoritative technical specification for **ServiceBroker.NET**. It is designed so that human engineering teams or AI coding agents can implement the framework and containerized broker service incrementally—phase by phase—without needing to redesign the architecture or guess SQL Server Service Broker semantics.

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
    S04 & S06 --> S07["07 Transactions &amp; ACKs"]
    S04 & S07 --> S08["08 Reliability"]
    S04 & S08 --> S09["09 Performance"]
    S04 & S05 --> S10["10 Security"]
    S01 & S02 & S07 & S08 & S09 & S10 --> S11["11 Testing &amp; TestBench"]
    S01 & S02 & S11 --> S12["12 Roadmap &amp; Traceability"]
    S03 -. Rationale .-> ADRs["adr/ ADR-001..ADR-013"]
```

### Core Specifications

| Document | ID | Focus Area |
| :--- | :--- | :--- |
| [00-project-overview.md](00-project-overview.md) | `SPEC-00` | Vision, Client–Server broker model, container stacks, goals, non-goals, supported SQL Server environments, stack, licensing, constraints. |
| [01-functional-requirements.md](01-functional-requirements.md) | `SPEC-01` | Normative catalog of Functional Requirements (`FR-001`–`FR-052`, with `FR-033`–`FR-035` and `FR-043` superseded in v2.0), priorities, acceptance criteria, and phase mappings. |
| [02-non-functional-requirements.md](02-non-functional-requirements.md) | `SPEC-02` | Measurable catalog of 22 Non-Functional Requirements (`NFR-001`–`NFR-022`) with explicit Client–Server performance baselines and container hygiene rules. |
| [03-architecture.md](03-architecture.md) | `SPEC-03` | System architecture, 5-project solution boundaries (`Abstractions`, `Client`, `Service`, `TestBench`, `Tests`), container stacks, gRPC + REST/WebUI + MCP layers, component map, hosted lifecycle. |
| [04-service-broker.md](04-service-broker.md) | `SPEC-04` | Exact SQL Server Service Broker integration inside `ServiceBroker.Net.Service`: five foundational realities, naming, contracts, queues, services, dialog pooling, conversation group partitioning, 1-to-many Pub/Sub over 1-to-1 dialogs, T-SQL patterns, provisioning, platform boundaries, permissions, and migrations. |
| [05-message-protocol.md](05-message-protocol.md) | `SPEC-05` | Wire-level UTF-8 JSON envelope, gRPC Protobuf transport contract (`servicebroker.v1`), URN message type IDs (no CLR names), `System.Text.Json`, reserved headers, versioning & compatibility. |
| [06-public-api.md](06-public-api.md) | `SPEC-06` | Complete `.NET 11` MassTransit-inspired public API (`Abstractions` & `Client`), DI lifetimes, fluent client & service configuration, Management/TestBench APIs, exceptions, and code examples. |
| [07-transactions.md](07-transactions.md) | `SPEC-07` | Broker-held transactional `RECEIVE`, streaming gRPC `ACK`/`NACK`, delivery leases, atomic consume-and-forward (`FR-047`), batch transactions, savepoint isolation, crash recovery, EOIO vs. at-least-once semantics. |
| [08-reliability.md](08-reliability.md) | `SPEC-08` | Four-tier reliability: Client immediate retries (within delivery lease), Service `DialogTimer` delayed redelivery, `PoisonMessageGuard`, native DLQ, SQL & gRPC outage recovery. |
| [09-performance.md](09-performance.md) | `SPEC-09` | Conversation-group concurrency, credit-based gRPC streaming backpressure, multi-instance `Service` + `Client` scale-out, `RECEIVE` batching, SQL connection pool discipline, benchmark methodology. |
| [10-security.md](10-security.md) | `SPEC-10` | Zero SQL credentials on clients, least-privilege SQL roles for `Service`, TLS & dialog security, SQL injection/XXE prevention, payload redaction, unauthenticated WebUI network-isolation threat model, TestBench isolation. |
| [11-testing.md](11-testing.md) | `SPEC-11` | Unified `ServiceBroker.Net.Tests` (`Unit`, `Integration`, `E2E`, `Performance`), `ServiceBroker.Net.TestBench` (REST E2E harness + Streamable HTTP MCP), SQL fixtures, acceptance gates, CI requirements. |
| [12-roadmap.md](12-roadmap.md) | `SPEC-12` | 12 sequential implementation phases, dependency DAG, complete Requirements-to-Tests Traceability Matrix, and Unresolved Questions (`OQ-01`–`OQ-09`). |

### Architecture Decision Records (`adr/`)

| ADR | Title | Status |
| :--- | :--- | :--- |
| [ADR-001](adr/ADR-001.md) | Native SQL Server Service Broker as Messaging Transport | Accepted (v2.0 Aligned) |
| [ADR-002](adr/ADR-002.md) | Message Envelope Format and Single Transport Message Type | Accepted (v2.0 Aligned) |
| [ADR-003](adr/ADR-003.md) | Conversation Lifecycle Management and Pooled Dialog Recycling | Accepted (v2.0 Aligned) |
| [ADR-004](adr/ADR-004.md) | Consumer Concurrency and Conversation Group Strategy | Accepted (Amended by ADR-011) |
| [ADR-005](adr/ADR-005.md) | Transaction Management and Savepoint-Based Failure Isolation | Superseded by [ADR-011](adr/ADR-011.md) |
| [ADR-006](adr/ADR-006.md) | Topology Provisioning and Migration Strategy | Accepted (v2.0 Aligned) |
| [ADR-007](adr/ADR-007.md) | Publish/Subscribe via Subscription Registry and Native Multicast SEND | Accepted (v2.0 Aligned) |
| [ADR-008](adr/ADR-008.md) | Retry, Delayed Redelivery (DialogTimer), and Native DLQ Poison Message Handling | Accepted (v2.0 Aligned) |
| [ADR-009](adr/ADR-009.md) | Request/Response Protocol and Per-Instance Reply Endpoint Routing | Accepted (v2.0 Aligned) |
| [ADR-010](adr/ADR-010.md) | External .NET Worker Activation vs. SQL Server Internal Activation | Accepted (v2.0 Aligned) |
| [ADR-011](adr/ADR-011.md) | Client-Server Broker Architecture, gRPC Streaming Transport, and Broker-Held Transactional ACK/NACK | Accepted |
| [ADR-012](adr/ADR-012.md) | Unauthenticated Pipeline Monitoring WebUI and Management REST API (Replacing Operational CLI) | Accepted |
| [ADR-013](adr/ADR-013.md) | Containerized Deployment Topology and TestBench Architecture (REST + Streamable HTTP MCP) | Accepted |

---

## How to Use This Specification

1. **Architects & Reviewers:** Start with `00-project-overview.md`, review `03-architecture.md`, `04-service-broker.md`, `07-transactions.md`, and `adr/` (especially `ADR-011`–`ADR-013`), and resolve any open questions (`OQ-01`–`OQ-09`) listed in `12-roadmap.md`.
2. **Implementing Developers & AI Agents:** Follow `AGENTS.md` and execute one phase at a time from `12-roadmap.md`, consulting the referenced `SPEC-*` and `ADR-*` documents and verifying every mapped requirement (`FR-*` / `NFR-*`) and test ID (`UT-*` / `IT-*` / `E2E-*`) before marking the phase done.
