# 00 - Project Overview

**Document ID:** `SPEC-00`  
**Status:** Draft (Baseline Specification v1.0)  
**Project:** ServiceBroker.NET  
**Target Platform:** .NET 11 / Microsoft SQL Server (Service Broker)

---

## 1. Project Vision

**ServiceBroker.NET** is an open-source, modern .NET 11 messaging framework built directly on **Microsoft SQL Server Service Broker** as its native messaging transport.

Many .NET teams already rely on Microsoft SQL Server as their primary transactional datastore and want reliable asynchronous messaging, background job processing, event-driven architecture, and transactional outbox guarantees without introducing, operating, and securing an additional message broker cluster (such as RabbitMQ, Azure Service Bus, or Kafka). Existing SQL-based messaging solutions typically emulate queues using ordinary relational tables, which suffer from table polling overhead, lock escalation, deadlocks under high concurrency, and manual garbage collection.

SQL Server ships with a battle-tested, ACID-compliant, native messaging engine—**Service Broker**—embedded directly inside the database engine. Despite its strength, Service Broker has a notoriously steep learning curve: verbose DDL, dialog lifecycle traps (such as the fire-and-forget conversation leak anti-pattern), conversation group locking subtleties, manual XML/binary framing, and lack of a modern typed .NET programming model.

ServiceBroker.NET bridges this gap by offering a **developer experience inspired by MassTransit**—strongly typed message contracts, dependency-injected consumers, publish/subscribe, request/response, retries, dead-lettering, and OpenTelemetry observability—while **embracing Service Broker's native architecture** rather than fighting it or replacing it with custom queue tables.

---

## 2. Goals

1. **Native Service Broker Transport:** Use SQL Server Service Broker `MESSAGE TYPE`, `CONTRACT`, `QUEUE`, `SERVICE`, `BEGIN DIALOG CONVERSATION`, `SEND`, `WAITFOR (RECEIVE)`, `BEGIN CONVERSATION TIMER`, and `END CONVERSATION` as the exclusive messaging mechanism.
2. **Zero Dual-Write Transactional Messaging:** Enable application code to commit domain database changes and send/publish/consume messages within the **same local SQL Server ACID transaction**, eliminating the need for a separate transactional outbox daemon for SQL Server workloads.
3. **Ergonomic .NET 11 Developer Experience:** Provide clean, idiomatic, MassTransit-inspired APIs (`IBus`, `IPublishEndpoint`, `ISendEndpoint`, `IConsumer<T>`, `ConsumeContext<T>`, `IRequestClient<T>`) integrated natively with `Microsoft.Extensions.DependencyInjection` and `Microsoft.Extensions.Hosting`.
4. **Safe Service Broker Lifecycle Management:** Automatically prevent classic Service Broker pitfalls—conversation endpoint leaks, fire-and-forget anti-patterns, silent queue disablement from poison messages, and `tempdb` bloat.
5. **Automatic & DBA-Friendly Provisioning:** Support automatic idempotent topology provisioning for rapid development and CI/CD, alongside deterministic T-SQL script generation for DBA-governed production environments.
6. **Production Observability & Operability:** Emit OpenTelemetry traces and metrics, structured logs, ASP.NET Core health checks, and provide a CLI tool for queue/DLQ inspection and replay.
7. **Incremental, Verifiable Implementation:** Keep the initial core small, focused, and strictly testable phase by phase without premature abstraction.

---

## 3. Non-Goals

ServiceBroker.NET explicitly does **not** aim to:

1. **Implement Table-Based Queues:** Ordinary SQL tables MUST NOT be used as message queues or polled on a timer loop to dequeue messages.
2. **Support Multi-Transport Abstraction:** ServiceBroker.NET is purpose-built for SQL Server Service Broker. It will not abstract over RabbitMQ, Kafka, Azure Service Bus, PostgreSQL, or Amazon SQS.
3. **Support Azure SQL Database (Single Database / Elastic Pool):** Single-database Azure SQL Database does not support SQL Server Service Broker. Only SQL Server engines with native Service Broker support are targeted.
4. **Replace Distributed Event Streaming Platforms:** ServiceBroker.NET is a transactional message broker, not an append-only log/stream processor (like Apache Kafka) supporting arbitrary historical offset replay.
5. **Provide Full Saga / Workflow Orchestration Engine in v1.0:** Complex state-machine sagas (e.g., MassTransit Automatonymous) and distributed routing slips are out of scope for v1.0, though the underlying correlation and conversation primitives leave room for a future extension package.
6. **Support .NET Framework or Legacy .NET Versions:** Target framework is strictly `.NET 11` (`net11.0`) to leverage modern C# language features, `System.Text.Json`, `System.Diagnostics.Metrics`, and `Microsoft.Data.SqlClient`.
7. **Use SQL Server Internal Activation (Stored Procedures) for .NET Consumers:** Consumer logic runs in external .NET worker processes (`IHostedService`) rather than SQLCLR or T-SQL stored procedures (see [ADR-010](adr/ADR-010.md)).

---

## 4. Target Audience

- **.NET Backend & Platform Engineers** building modular monoliths, background workers, or microservices backed by Microsoft SQL Server who want reliable messaging with minimal operational footprint.
- **MassTransit / NServiceBus Users** looking for a native SQL Server transport with true ACID database-and-message atomicity.
- **Enterprise Architects & DBAs** requiring transparent, auditable, least-privilege SQL Server objects, offline migration scripts, and predictable database resource usage.

---

## 5. Supported Environments

### 5.1 .NET Runtime & SDK
- **Target Framework:** `.NET 11` (`net11.0`), C# 15 (`LangVersion: latest`, nullable reference types enabled).
- **OS Platforms:** Windows, Linux, and macOS (anywhere `.NET 11` and `Microsoft.Data.SqlClient` are supported).

### 5.2 Platform Support Boundaries (Database Engines)

SQL Server Service Broker is an instance-level database engine capability—it is **not** available across all Microsoft SQL offerings. ServiceBroker.NET enforces strict platform boundary detection at startup using `SERVERPROPERTY('EngineEdition')` and `sys.databases.is_broker_enabled`:

| Engine / Platform | `EngineEdition` | Support Level | Architectural & Operational Boundaries |
| :--- | :---: | :--- | :--- |
| **SQL Server 2022 (Windows & Linux)** | `2` (Std), `3` (Ent/Dev) | **Primary / Tier 1** | Full native Service Broker parity (local and cross-instance via TCP `4022`). Used in automated CI via Linux Testcontainers. Note: Linux lacks MSDTC by default; local single-connection transactions are used. |
| **SQL Server 2019 (Windows & Linux)** | `2`, `3` | **Supported / Tier 1** | Full feature parity (multicast `SEND`, `POISON_MESSAGE_HANDLING`, `BEGIN CONVERSATION TIMER`). |
| **SQL Server 2025 (Windows & Linux)** | `2`, `3` | **Supported / Tier 1** | Forward-compatible; tracked as GA images become available. |
| **Azure SQL Managed Instance** | `8` | **Supported / Tier 1** | Full native Service Broker support (intra-MI, cross-MI, and hybrid on-premises over TCP `4022`). Supports Managed Identity / Entra ID auth via `Microsoft.Data.SqlClient`. |
| **SQL Server 2016 / 2017** | `2`, `3` | **Compatible / Tier 2** | T-SQL compatible; not actively tested in primary CI matrix. |
| **SQL Server Express / LocalDB** | `4` | **Development Only** | Supported for local development/testing within a single database. Per SQL Server licensing, Express cannot communicate cross-instance with another Express instance directly (requires a Standard/Enterprise/MI hub). |
| **Azure SQL Database (Single DB / Elastic Pool)** | `5` | **Unsupported (Fail-Fast)** | **Service Broker is NOT supported** by Microsoft in Azure SQL Database. Startup rejects `EngineEdition = 5` immediately with `ServiceBrokerUnsupportedEngineException`. |
| **Azure Synapse / Microsoft Fabric / Azure SQL Edge** | `6`, `9`, `11` | **Unsupported (Fail-Fast)** | Service Broker unavailable or unsupported; rejected immediately at startup with `ServiceBrokerUnsupportedEngineException`. |

> **Fail-Fast Guarantee:** ServiceBroker.NET never attempts to emulate queues with SQL tables when pointed at Azure SQL Database (`EngineEdition = 5`). Teams targeting Azure SQL Database should migrate to Azure SQL Managed Instance, SQL Server on VM/Containers, or use an external broker.

---

## 6. Core Design Principles

1. **Embrace Service Broker's True Semantics:** Do not pretend Service Broker is RabbitMQ. Design around dialogs, conversation groups, transactional `RECEIVE`, and native multicast `SEND`.
2. **Transactional Integrity First:** Never acknowledge a message before processing succeeds; never commit a message loss on process crash.
3. **Zero Silent Failures:** Never swallow `Error` system messages, disabled queues, or transmission queue failures. Surface every anomaly through logs, metrics, health checks, and dead-letter queues.
4. **Wire-Format Independence:** Message contracts on the wire use stable, language-neutral logical URNs and UTF-8 JSON—never .NET CLR assembly-qualified type names.
5. **Least Privilege by Default:** Separate DDL provisioning permissions from runtime `SEND`/`RECEIVE` permissions so production applications never require `db_owner` or `db_ddladmin`.
6. **Explicit Over Magic:** Sensible conventions with explicit opt-ins for destructive or high-impact behaviors (e.g., auto-provisioning, encryption, retention).
7. **Minimal Dependencies:** Keep the core library lean with zero third-party serialization or DI container lock-in.

---

## 7. Technology Stack

| Concern | Choice | Rationale |
| :--- | :--- | :--- |
| **Runtime** | `.NET 11` (`net11.0`) | Current .NET platform, modern async/memory APIs, `TimeProvider`, `Meter`. |
| **SQL Driver** | `Microsoft.Data.SqlClient` (v6.x+) | Official actively maintained Microsoft SQL Server ADO.NET driver. |
| **Serialization** | `System.Text.Json` | Built into .NET, high-performance, AOT-friendly, zero extra dependencies. |
| **DI & Hosting** | `Microsoft.Extensions.DependencyInjection.Abstractions`, `Microsoft.Extensions.Hosting.Abstractions`, `Microsoft.Extensions.Options` | Standard .NET generic host ecosystem. |
| **Logging** | `Microsoft.Extensions.Logging.Abstractions` | Standard structured logging with compile-time `[LoggerMessage]` generation. |
| **Observability** | `System.Diagnostics.DiagnosticSource` (`ActivitySource`, `Meter`) | Native .NET primitives seamlessly exported by OpenTelemetry without heavy SDK coupling. |
| **Health Checks** | `Microsoft.Extensions.Diagnostics.HealthChecks.Abstractions` | Standard health check contract for ASP.NET Core and Kubernetes probes. |
| **Testing** | `MSTest` 4.x + `Testcontainers.MsSql` | Matches existing repository test scaffold; real SQL Server integration tests in Docker. |
| **Solution Format** | `.slnx` (`ServiceBroker.Net.slnx`) | Modern .NET 10 XML solution format already initialized in repository. |

---

## 8. Licensing Strategy

- **License:** **MIT License** (or Apache-2.0 — see Open Question `OQ-01`).
- **Recommendation:** **MIT License** is recommended to maximize open-source adoption in commercial and enterprise .NET environments and align with Microsoft's .NET ecosystem conventions.
- **Dependencies:** All runtime NuGet dependencies MUST use permissive OSI-approved licenses (MIT, Apache-2.0, BSD). No GPL/LGPL/AGPL dependencies are permitted.

---

## 9. Architectural Constraints

1. **No Custom Queue Tables:** Queued messages MUST reside in native Service Broker queues (`CREATE QUEUE`). Auxiliary metadata tables are strictly limited to non-queue operational metadata:
   - Schema migration history (`[sb].[SchemaVersions]`).
   - Pub/Sub subscription registry (`[sb].[Subscriptions]`).
   - Dialog pool metadata (`[sb].[DialogPool]`).
   - Delayed retry payload state keyed by `conversation_handle` (`[sb].[DelayedRetryState]`), woken exclusively by native `BEGIN CONVERSATION TIMER` (never polled).
2. **No `END CONVERSATION WITH CLEANUP` in Runtime Code:** Per official Microsoft documentation, `WITH CLEANUP` breaks guaranteed delivery and orphans remote endpoints. It is strictly forbidden in runtime library code and restricted to explicit administrative CLI recovery commands.
3. **Database Must Have Service Broker Enabled:** The target database MUST have `sys.databases.is_broker_enabled = 1`. Enabling Service Broker (`ALTER DATABASE [<DatabaseName>] SET ENABLE_BROKER`) requires exclusive database access and is therefore treated as a prerequisite / DBA step (with optional dev-only helper), never silently forced in production.
4. **Immutable Service Broker Contracts:** Because SQL Server does not support `ALTER CONTRACT`, the framework uses a fixed versioned transport contract with a generic envelope message type (`VALIDATION = NONE`), routing logical message types inside the envelope metadata (see [ADR-002](adr/ADR-002.md)).
5. **Conversation Group Exclusivity:** Service Broker locks an entire conversation group during `RECEIVE`. Concurrency design MUST allocate multiple dialogs (conversation groups) per endpoint to allow parallel processing across workers (see [ADR-003](adr/ADR-003.md) and [ADR-004](adr/ADR-004.md)).

---

## 10. Unresolved Questions (Overview Scope)

| ID | Question | Options | Recommendation |
| :--- | :--- | :--- | :--- |
| `OQ-01` | Open-source license choice | MIT vs. Apache-2.0 (explicit patent grant) | **MIT** for ecosystem familiarity (Apache-2.0 if corporate patent clause is preferred by maintainers). |
| `OQ-02` | NuGet package ID casing | `ServiceBroker.Net` vs. `ServiceBroker.NET` | **`ServiceBroker.Net`** (matches existing `.csproj` and `.slnx` naming in repository). |
