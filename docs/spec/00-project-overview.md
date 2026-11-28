# 00 - Project Overview

**Document ID:** `SPEC-00`  
**Status:** Draft (Specification v2.0 — Client–Server Architecture)  
**Project:** ServiceBroker.NET  
**Target Platform:** .NET 11 (ASP.NET Core Linux Containers + Client NuGet SDK) / Microsoft SQL Server (Service Broker)

---

## 1. Project Vision

**ServiceBroker.NET** is an open-source, modern **.NET 11 containerized messaging broker service and client SDK** powered directly by **Microsoft SQL Server Service Broker** as its durable native messaging engine.

Many .NET organizations already operate Microsoft SQL Server (on-premises, in containers, or Azure SQL Managed Instance) and want reliable asynchronous messaging, event-driven pipelines, request/response RPC, retries, dead-lettering, and live pipeline monitoring—without introducing a separate Erlang/JVM message broker cluster (such as RabbitMQ or Kafka) and without handing raw SQL Server credentials or polling queue tables to every microservice.

SQL Server ships with a battle-tested, ACID-compliant, native messaging engine—**Service Broker**—embedded directly inside the database engine. Despite its strength, Service Broker has a steep learning curve: verbose DDL, stateful dialog lifecycle traps (such as the fire-and-forget conversation leak anti-pattern), conversation group locking subtleties, manual framing, and lack of a modern typed .NET programming model or pipeline visibility UI.

ServiceBroker.NET bridges this gap with a clean **Client–Server Broker Architecture** ([ADR-011](adr/ADR-011.md)):
1. **`ServiceBroker.Net.Service`** — An ASP.NET Core `.NET 11` Linux Docker container that exclusively owns SQL Server Service Broker integration (native queues, services, pooled dialogs, multicast `SEND`, `WAITFOR (RECEIVE)`, `DialogTimer` delayed redelivery, native DLQs), serves clients over **gRPC (HTTP/2)**, exposes a **Management & Diagnostics REST/OpenAPI API**, and provides an **unauthenticated WebUI to monitor and operate message pipelines** ([ADR-012](adr/ADR-012.md)). Its deployment stack includes an optional bundled SQL Server container while supporting external SQL Server / Azure SQL MI instances out of the box ([ADR-013](adr/ADR-013.md)).
2. **`ServiceBroker.Net.Client`** — A lean, MassTransit-inspired NuGet package for consuming and publishing applications (`IBus`, `IPublishEndpoint`, `ISendEndpoint`, `IConsumer<T>`, `ConsumeContext<T>`, `IRequestClient<T>`) connecting to `ServiceBroker.Net.Service` over gRPC with **zero `Microsoft.Data.SqlClient` dependency and zero SQL credentials**.
3. **`ServiceBroker.Net.Abstractions`** — Shared public interfaces, envelope/DTO contracts, attributes, and exceptions.
4. **`ServiceBroker.Net.TestBench`** — A dedicated non-production Docker container providing an **E2E Orchestration REST API** and a **Model Context Protocol (MCP) Service (Streamable HTTP)** that connects to **both** SQL Server (inside-view DMVs, seeding, fault injection) and `ServiceBroker.Net.Service` (client/management view) to power automated End-to-End testing and AI Agent workflows ([ADR-013](adr/ADR-013.md)).
5. **`ServiceBroker.Net.Tests`** — Unified MSTest 4.x host project for fast Unit tests, real-SQL Integration tests, TestBench-assisted E2E tests, and Performance/Soak verification.

---

## 2. Goals

1. **Native Service Broker Durable Engine:** Use SQL Server Service Broker `MESSAGE TYPE`, `CONTRACT`, `QUEUE`, `SERVICE`, `BEGIN DIALOG CONVERSATION`, `SEND`, `WAITFOR (RECEIVE)`, `BEGIN CONVERSATION TIMER`, and `END CONVERSATION` inside `ServiceBroker.Net.Service` as the exclusive durable messaging mechanism ([ADR-001](adr/ADR-001.md)).
2. **Decoupled Client–Server Messaging Over gRPC:** Let consuming and publishing applications connect cleanly via `ServiceBroker.Net.Client` over gRPC (HTTP/2) with zero SQL credentials, zero SQL connection pool sprawl on clients, and full broker-held transactional `RECEIVE` + explicit `ACK`/`NACK` durability ([ADR-011](adr/ADR-011.md)).
3. **Atomic Messaging Pipelines (Consume-and-Forward & Batching):** Commit incoming `RECEIVE` acknowledgements together with downstream `SEND`/`PUBLISH`/`RESPOND` operations inside a single ACID SQL Server transaction on `ServiceBroker.Net.Service` (`FR-047`), preventing lost or orphaned pipeline hops.
4. **Ergonomic .NET 11 Developer Experience:** Provide clean, idiomatic, MassTransit-inspired APIs (`IBus`, `IPublishEndpoint`, `ISendEndpoint`, `IConsumer<T>`, `ConsumeContext<T>`, `IRequestClient<T>`) integrated natively with `Microsoft.Extensions.DependencyInjection` and `Microsoft.Extensions.Hosting`.
5. **Safe Service Broker Lifecycle Management:** Automatically prevent classic Service Broker pitfalls—conversation endpoint leaks, fire-and-forget anti-patterns, silent queue disablement from poison messages, and `tempdb` bloat.
6. **Built-In Pipeline Monitoring WebUI & DBA-Friendly Provisioning:** Ship an integrated, unauthenticated Monitoring & Operations WebUI + OpenAPI Management API directly inside `ServiceBroker.Net.Service` ([ADR-012](adr/ADR-012.md)), including automatic idempotent provisioning for dev/CI and deterministic T-SQL script & least-privilege grant export for DBA-governed production databases.
7. **First-Class E2E TestBench & AI-Agent MCP Observability:** Provide a dedicated `ServiceBroker.Net.TestBench` container exposing REST + Streamable HTTP MCP interfaces connected to both SQL Server and `ServiceBroker.Net.Service` for reproducible E2E verification and AI-assisted diagnostics ([ADR-013](adr/ADR-013.md)).
8. **Incremental, Verifiable Implementation:** Deliver the full architecture strictly phase by phase across 12 testable increments (`SPEC-12`).

---

## 3. Non-Goals

ServiceBroker.NET explicitly does **not** aim to:

1. **Implement Table-Based Queues:** Ordinary SQL tables MUST NOT be used as message queues or polled on a timer loop to dequeue messages.
2. **Support Multi-Transport Storage Backends:** `ServiceBroker.Net.Service` is purpose-built for Microsoft SQL Server Service Broker. It will not abstract its durable storage over RabbitMQ, Kafka, Azure Service Bus, PostgreSQL, or Amazon SQS.
3. **Support Direct Client-Side SQL Transaction Enlistment (`ADR-011`):** In v2.0, `ServiceBroker.Net.Client` communicates solely with `ServiceBroker.Net.Service` over gRPC and does not share local `SqlTransaction` handles with client application domain databases (`FR-033`–`FR-035` superseded). Client applications requiring domain-DB + messaging atomicity should use standard idempotency (keyed by `MessageId`) or an application outbox.
4. **Support Azure SQL Database (Single Database / Elastic Pool):** Single-database Azure SQL Database does not support SQL Server Service Broker. Only SQL Server engines with native Service Broker support are targeted.
5. **Replace Distributed Event Streaming Platforms:** ServiceBroker.NET is a transactional message broker, not an append-only log/stream processor (like Apache Kafka) supporting arbitrary historical offset replay.
6. **Provide Full Saga / Workflow Orchestration Engine in v2.0:** Complex state-machine sagas (e.g., MassTransit Automatonymous) and distributed routing slips are out of scope for v2.0, though correlation and conversation primitives leave room for future extensions.
7. **Build Built-In Authentication/RBAC for the Monitoring WebUI:** The WebUI is intentionally unauthenticated and relies on trusted internal network isolation (Kubernetes namespace policies, VPC/VPN, or an external authenticating reverse proxy; see `SPEC-10` and `ADR-012`).
8. **Support .NET Framework or Legacy .NET Versions:** Target framework is strictly `.NET 11` (`net11.0`).
9. **Use SQL Server Internal Activation (Stored Procedures) for Consumer Execution:** Receive loops run in external `.NET 11` processes (`ServiceBroker.Net.Service` -> `ServiceBroker.Net.Client`) rather than SQLCLR or T-SQL stored procedures (see [ADR-010](adr/ADR-010.md)).

---

## 4. Target Audience

- **.NET Backend & Platform Engineers** building microservices, background workers, or event-driven systems backed by SQL Server who want a containerized broker with a clean NuGet client SDK and built-in pipeline monitoring.
- **MassTransit / NServiceBus Users** wanting familiar strongly typed consumer/publisher ergonomics without operating RabbitMQ/Kafka clusters alongside SQL Server.
- **Enterprise Architects & DBAs** requiring transparent, auditable, least-privilege SQL Server Service Broker objects, offline T-SQL migration/grant scripts, and centralized SQL connection pool control.
- **QA Engineers & AI Coding Agents** running deterministic TestBench-assisted E2E tests and inspecting live SQL Service Broker internals via REST and MCP.

---

## 5. Supported Environments

### 5.1 .NET Runtime, SDK & Containers
- **Target Framework:** `.NET 11` (`net11.0`), C# 15 (`LangVersion: latest`, nullable reference types enabled).
- **Client SDK Platforms (`ServiceBroker.Net.Client`):** Windows, Linux, and macOS (anywhere `.NET 11` and HTTP/2 gRPC are supported).
- **Server & TestBench Containers (`ServiceBroker.Net.Service`, `ServiceBroker.Net.TestBench`):** ASP.NET Core `.NET 11` Linux containers (`linux/amd64`, `linux/arm64`, non-root user).

### 5.2 Platform Support Boundaries (Database Engines Backing `ServiceBroker.Net.Service`)

SQL Server Service Broker is an instance-level database engine capability—it is **not** available across all Microsoft SQL offerings. `ServiceBroker.Net.Service` enforces strict platform boundary detection at startup using `SERVERPROPERTY('EngineEdition')` and `sys.databases.is_broker_enabled`:

| Engine / Platform | `EngineEdition` | Support Level | Architectural & Operational Boundaries |
| :--- | :---: | :--- | :--- |
| **SQL Server 2022 (Windows & Linux)** | `2` (Std), `3` (Ent/Dev) | **Primary / Tier 1** | Full native Service Broker parity (local and cross-instance via TCP `4022`). Used in the Service Stack's optional MSSQL container and CI Testcontainers. |
| **SQL Server 2019 (Windows & Linux)** | `2`, `3` | **Supported / Tier 1** | Full feature parity (multicast `SEND`, `POISON_MESSAGE_HANDLING`, `BEGIN CONVERSATION TIMER`). |
| **SQL Server 2025 (Windows & Linux)** | `2`, `3` | **Supported / Tier 1** | Forward-compatible; tracked as GA images become available. |
| **Azure SQL Managed Instance** | `8` | **Supported / Tier 1** | Full native Service Broker support (intra-MI, cross-MI, and hybrid on-premises over TCP `4022`). Supports Managed Identity / Entra ID auth via `Microsoft.Data.SqlClient`. |
| **SQL Server 2016 / 2017** | `2`, `3` | **Compatible / Tier 2** | T-SQL compatible; not actively tested in primary CI matrix. |
| **SQL Server Express / LocalDB** | `4` | **Development Only** | Supported for local development/testing within a single database. Per SQL Server licensing, Express cannot communicate cross-instance directly with another Express instance. |
| **Azure SQL Database (Single DB / Elastic Pool)** | `5` | **Unsupported (Fail-Fast)** | **Service Broker is NOT supported** by Microsoft in Azure SQL Database. Startup rejects `EngineEdition = 5` immediately with `ServiceBrokerUnsupportedEngineException`. |
| **Azure Synapse / Microsoft Fabric / Azure SQL Edge** | `6`, `9`, `11` | **Unsupported (Fail-Fast)** | Service Broker unavailable or unsupported; rejected immediately at startup with `ServiceBrokerUnsupportedEngineException`. |

> **Fail-Fast Guarantee:** `ServiceBroker.Net.Service` never attempts to emulate queues with SQL tables when pointed at Azure SQL Database (`EngineEdition = 5`).

---

## 6. Core Design Principles

1. **Embrace Service Broker's True Semantics:** Design the server engine around dialogs, conversation groups, transactional `RECEIVE`, native `DialogTimer`, and native multicast `SEND`.
2. **Transactional Integrity First:** Never commit SQL `RECEIVE` before the client sends `ACK` (or `NACK` -> savepoint-isolated retry/DLQ); never commit a message loss on client or service crash.
3. **Strict Client–Server Isolation:** Keep SQL Server drivers, credentials, DDL, and connection pools strictly inside `ServiceBroker.Net.Service`. Keep `ServiceBroker.Net.Client` thin, portable, and gRPC-native.
4. **Zero Silent Failures:** Never swallow `Error` system messages, disabled queues, stream drops, or transmission queue failures. Surface every anomaly through logs, metrics, health checks, WebUI, and dead-letter queues.
5. **Wire-Format Independence:** Message contracts on the wire (both gRPC and SQL Service Broker) use stable, language-neutral logical URNs and UTF-8 JSON—never .NET CLR assembly-qualified type names.
6. **Least Privilege & Confidentiality by Default:** Separate SQL DDL provisioning permissions from `Service`'s runtime `SEND`/`RECEIVE` permissions (`NFR-009`), and keep logs, traces, Management API, and Monitoring WebUI metadata-only by default (`NFR-011`).
7. **Minimal Dependencies:** Keep `Abstractions` and `Client` lean with zero third-party ORM, serializer, or DI container lock-in.

---

## 7. Technology Stack

| Concern | Choice | Applies To | Rationale |
| :--- | :--- | :--- | :--- |
| **Runtime** | `.NET 11` (`net11.0`) | All projects | Current .NET platform, modern async/memory APIs, `TimeProvider`, `Meter`. |
| **SQL Driver** | `Microsoft.Data.SqlClient` (v6.x+) | `Service`, `TestBench` only | Official actively maintained Microsoft SQL Server ADO.NET driver. Zero SQL driver dependency in `Abstractions` or `Client`. |
| **Client↔Service RPC** | gRPC over HTTP/2 (`Grpc.AspNetCore`, `Grpc.Net.Client`, `Google.Protobuf`) | `Service`, `Client` | High-performance, strongly typed unary & bidirectional streaming with built-in HTTP/2 flow control and instant disconnect detection (`ADR-011`). |
| **Management & TestBench HTTP** | ASP.NET Core Minimal APIs + `Microsoft.AspNetCore.OpenApi` | `Service`, `TestBench` | First-class OpenAPI documentation for Management REST API, WebUI backend, and E2E TestBench endpoints (`ADR-012`, `ADR-013`). |
| **Monitoring WebUI** | ASP.NET Core hosted WebUI (see `OQ-08`) | `Service` | Integrated directly inside the `ServiceBroker.Net.Service` Linux container with zero separate frontend container to operate. |
| **AI Agent Protocol** | `ModelContextProtocol.AspNetCore` (Streamable HTTP `/mcp`) | `TestBench` | Official MCP C# SDK serving AI Agents alongside the E2E REST API from a single container (`ADR-013`). |
| **Serialization** | `System.Text.Json` | All projects | Built into .NET, high-performance, AOT-friendly, zero extra dependencies for canonical JSON `MessageEnvelope`. |
| **DI, Hosting & Logging** | `Microsoft.Extensions.*` (`DI`, `Hosting`, `Options`, `Logging`, `HealthChecks`) | All projects | Standard .NET host ecosystem with compile-time `[LoggerMessage]` generation. |
| **Observability** | `System.Diagnostics.DiagnosticSource` (`ActivitySource`, `Meter`) | `Client`, `Service` | Native .NET OTel primitives propagating W3C Trace Context across gRPC and SQL Service Broker hops. |
| **Testing** | `MSTest` 4.x + `Testcontainers.MsSql` + `TestBench` | `Tests` | Single test host project categorized by `[TestCategory("Unit" | "Integration" | "E2E" | "Performance")]`. |
| **Containers** | Linux Dockerfiles + Docker Compose | `Service`, `TestBench` | `Service` stack (with optional MSSQL or external SQL Server) + `TestBench` stack connecting to MSSQL and `Service`. |
| **Solution Format** | `.slnx` (`ServiceBroker.Net.slnx`) | Repo root | Modern XML solution format initialized in repository. |

---

## 8. Licensing Strategy

- **License:** **MIT License** (or Apache-2.0 — see Open Question `OQ-01`).
- **Recommendation:** **MIT License** is recommended to maximize open-source adoption in commercial and enterprise .NET environments and align with Microsoft's .NET ecosystem conventions.
- **Dependencies:** All runtime NuGet dependencies MUST use permissive OSI-approved licenses (MIT, Apache-2.0, BSD). No GPL/LGPL/AGPL dependencies are permitted.

---

## 9. Architectural Constraints

1. **No Custom Queue Tables:** Queued messages MUST reside in native Service Broker queues (`CREATE QUEUE`) managed by `ServiceBroker.Net.Service`. Auxiliary metadata tables are strictly limited to four non-queue operational tables in the `[sb]` schema:
   - `[sb].[SchemaVersions]` (schema migration history and `service_broker_guid` tracking)
   - `[sb].[Subscriptions]` (Pub/Sub subscription registry)
   - `[sb].[DialogPool]` (pooled dialog metadata)
   - `[sb].[DelayedRetryState]` (delayed retry payload state keyed by `ConversationHandle`, woken exclusively by native `BEGIN CONVERSATION TIMER`, never polled)
2. **No `END CONVERSATION WITH CLEANUP` in Automated Runtime Code:** Strictly forbidden in all automated runtime paths (`Service`, `Client`, `Abstractions`). Permitted solely behind explicit double-confirmed, opt-in administrative Management API / WebUI invocation (`ADR-003`, `ADR-012`).
3. **Database Must Have Service Broker Enabled:** The target database MUST have `sys.databases.is_broker_enabled = 1`. Enabling Service Broker (`ALTER DATABASE [<DatabaseName>] SET ENABLE_BROKER`) requires exclusive database access and is treated as a prerequisite / DBA step (automatically initialized only in the optional dev/test MSSQL container entrypoint script), never silently forced by `ServiceBroker.Net.Service` in production.
4. **Immutable Service Broker Contracts:** Because SQL Server does not support `ALTER CONTRACT`, `ServiceBroker.Net.Service` uses fixed versioned transport contracts (`VALIDATION = NONE`) carrying the canonical UTF-8 JSON `MessageEnvelope` with URN logical message types ([ADR-002](adr/ADR-002.md)).
5. **Conversation Group Exclusivity:** Service Broker locks an entire conversation group during `RECEIVE`. `ServiceBroker.Net.Service` allocates `DialogPoolSize` unlinked dialogs per endpoint so parallel workers never serialize onto a single lock ([ADR-003](adr/ADR-003.md), [ADR-004](adr/ADR-004.md)).
6. **Production vs. TestBench Isolation:** `ServiceBroker.Net.TestBench` (with elevated SQL DMV access, fault injection, and MCP tools) MUST remain a completely separate non-production container image ([ADR-013](adr/ADR-013.md)).

---

## 10. Unresolved Questions (Overview Scope)

| ID | Question | Options | Recommendation |
| :--- | :--- | :--- | :--- |
| `OQ-01` | Open-source license choice | MIT vs. Apache-2.0 (explicit patent grant) | **MIT** for ecosystem familiarity (Apache-2.0 if corporate patent clause is preferred by maintainers). |
| `OQ-02` | NuGet package ID casing | `ServiceBroker.Net.Client` / `ServiceBroker.Net.Abstractions` vs. `.NET.*` | **`ServiceBroker.Net.Client` & `ServiceBroker.Net.Abstractions`** (matches existing `.csproj` and `.slnx` naming in repository). |
