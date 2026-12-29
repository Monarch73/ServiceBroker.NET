# ServiceBroker.NET Enterprise Feature Parity Roadmap

This directory defines a prioritized, modular engineering roadmap to close every remaining gap between **ServiceBroker.NET** and dedicated AMQP message brokers and enterprise `.NET` messaging stacks. Each missing capability lives in its own specification/execution file, ordered strictly from highest to lowest **Estimated Developer Adoption Multiplier**.

---

## Prioritization Rubric — Estimated Developer Adoption Multiplier

Each feature is scored on a `1–10` scale reflecting its real-world leverage for `.NET` teams adopting ServiceBroker.NET or migrating off dedicated AMQP message brokers and enterprise `.NET` messaging stacks:

| Dimension | Weight | Question Answered |
| :--- | :---: | :--- |
| **Migration Blocker Frequency** | 35% | How many existing `.NET` messaging apps cannot move without this feature? |
| **Everyday DX Impact** | 25% | Does it accelerate daily development, testing, debugging, or resilience across most services? |
| **Enterprise Production Gate** | 25% | Do security, compliance, or SRE teams block production rollouts until it exists? |
| **Native Engine Leverage** | 15% | How cleanly does it build on existing SQL Service Broker / gRPC primitives? |

---

## Prioritized Feature Index

| # | Feature Plan | Status | Multiplier | Effort | Release Wave | Target Projects / Packages | Key Dependencies |
| :---: | :--- | :---: | :---: | :---: | :--- | :--- | :--- |
| **01** | [In-Memory Test Harness (`ITestHarness`)](./01-in-memory-test-harness.md) | **Done** | **10 / 10** | `M` | `v2.1` Adoption Essentials | New `ServiceBroker.Net.Testing` | None |
| **02** | [Transactional Outbox & Consumer Inbox](./02-transactional-outbox-and-inbox.md) | **Done** | **10 / 10** | `L` | `v2.1` Adoption Essentials | New `ServiceBroker.Net.Outbox.Abstractions`, `ServiceBroker.Net.EntityFrameworkCore` | `01` (testing) |
| **03** | [Public Message Scheduling (`IMessageScheduler`)](./03-message-scheduling.md) | **Done** | **9 / 10** | `M` | `v2.1` Adoption Essentials | `Abstractions`, `Client`, `Service`, `protos` | None |
| **04** | [gRPC Client AuthN & Per-Endpoint ACLs](./04-grpc-auth-and-endpoint-acls.md) | **Done** | **9 / 10** | `M–L` | `v2.2` Security & Core Parity | `Client`, `Service` | None |
| **05** | [Circuit Breaker, Kill Switch, Rate Limiting & `ConsumerDefinition<T>`](./05-resilience-kill-switch-and-rate-limiting.md) | **Done** | **8.5 / 10** | `M` | `v2.1` Adoption Essentials | `Client` | None |
| **06** | [Authenticated Management API, WebUI Auth & RBAC](./06-authenticated-management-and-rbac.md) | **Done** | **8.5 / 10** | `M` | `v2.2` Security & Core Parity | `Service` (`Management`, `WebUi`) | Shares auth options with `04` |
| **07** | [Sagas & State Machines (`ServiceBroker.Net.Sagas`)](./07-sagas-and-state-machines.md) | **Done** | **8 / 10** | `XL` | `v2.3` Workflows & Advanced Routing | New `ServiceBroker.Net.Sagas`, `ServiceBroker.Net.EntityFrameworkCore` | `01`, `02`, `03` |
| **08** | [Selective DLQ Replay/Purge & Custom Error Routing](./08-selective-dlq-and-error-routing.md) | **Done** | **8 / 10** | `S–M` | `v2.2` Security & Core Parity | `Abstractions`, `Service`, `WebUi` | None |
| **09** | [Automatic `Fault<T>` Event Publishing & Lifecycle Observers](./09-fault-events-and-lifecycle-observers.md) | **Done** | **7.5 / 10** | `S–M` | `v2.2` Security & Core Parity | `Abstractions`, `Client`, `Service` | None |
| **10** | [Temporary / Per-Instance Fan-Out Endpoints](./10-temporary-fanout-endpoints.md) | **Done** | **7.5 / 10** | `M` | `v2.2` Security & Core Parity | `Client`, `Service` | None |
| **11** | [Topic Wildcard Routing Keys, Header Routing & Alternate Endpoints](./11-routing-keys-topic-and-header-routing.md) | **Done** | **7 / 10** | `M–L` | `v2.3` Workflows & Advanced Routing | `Abstractions`, `Client`, `Service`, `Testing`, `protos` | None |
| **12** | [Batch Consumers (`IConsumer<Batch<T>>`)](./12-batch-consumers.md) | **Done** | **7 / 10** | `M` | `v2.3` Workflows & Advanced Routing | `Abstractions`, `Client` | None |
| **13** | [Long-Running Job Consumers](./13-job-consumers.md) | Planned | **6.5 / 10** | `L` | `v2.3` Workflows & Advanced Routing | New `ServiceBroker.Net.Jobs` (+ `Service` store or app store) | `03` (recommended), `09` |
| **14** | [Message Priorities & Queue Quotas / Overflow Policies](./14-message-priorities-and-queue-quotas.md) | Planned | **6 / 10** | `M` | `v2.3` Workflows & Advanced Routing | `Abstractions`, `Client`, `Service`, `protos` | None |
| **15** | [Claim Check / Large Payload Offloading (`MessageData<T>`)](./15-claim-check-large-payloads.md) | Planned | **6 / 10** | `M` | `v2.3` Workflows & Advanced Routing | `Abstractions`, `Client`, new storage provider packages | None |
| **16** | [Multi-Tenancy & Virtual Hosts](./16-multi-tenancy-and-virtual-hosts.md) | Planned | **5.5 / 10** | `L–XL` | `v3.0` Scale, Isolation & Polyglot | `Client`, `Service`, `WebUi` | `04`, `06` |
| **17** | [Distributed Routing Slips / Courier](./17-routing-slips-courier.md) | Planned | **5 / 10** | `L` | `v3.0` Scale, Isolation & Polyglot | New `ServiceBroker.Net.Courier` | `01`, `09` |
| **18** | [Polyglot Client SDKs (TypeScript/Node.js, Python, Go)](./18-polyglot-client-sdks.md) | Planned | **5 / 10** | `XL` | `v3.0` Scale, Isolation & Polyglot | `protos`, conformance tests, external/sub-repo SDKs | `04` (auth headers), `03`/`11`/`14` wire freeze |
| **19** | [GitHub Discoverability, DevOps Adoption & Legal-Safe Positioning](./19-github-and-devops-adoption.md) | **Done** | **8.5 / 10** | `S–M` | `v2.2+` Adoption & DevOps | `README.md`, `deploy/`, `.github/workflows/`, `docs/` | None (recommended after `06`, `08`, `09`) |
| **20** | [Recurring CRON Scheduling & WebUI Management](./20-recurring-cron-scheduling.md) | **Done** | **8 / 10** | `S–M` | `v6.x` Adoption & Ecosystem | `Abstractions`, `Client`, `Service`, `Testing`, `protos` | `03`, `04`, `06` |
| **21** | [Official .NET Aspire Hosting Integration (`ServiceBroker.Net.Aspire.Hosting`)](./21-aspire-hosting-integration.md) | **Done** | **8.5 / 10** | `S` | `v6.x` Adoption & Ecosystem | New `ServiceBroker.Net.Aspire.Hosting`, `samples/`, `.github/workflows/` | `19` |
| **22** | [T-SQL Native Publish & Send Bridge (`[sb].[sp_Send]` / `[sb].[sp_Publish]`)](./22-tsql-native-enqueue-procedures.md) | **Done** | **8 / 10** | `S` | `v6.x` Adoption & Ecosystem | `Service` (`Topology`, `Persistence`, `Management`, `Configuration`), `docs/` | None |
| **23** | [Error Queues & Resend from the WebUI](./23-error-queues.md) | Planned | **7 / 10** | `M` | `v6.x` Adoption & Ecosystem | `Abstractions`, `Service`, `Testing`, `WebUi`, `docs/` | `03`, `06`, `08` |

---

## Cross-Feature Dependency Graph

```mermaid
flowchart LR
    F01["01 In-Memory Test Harness"]
    F02["02 Outbox and Inbox"]
    F03["03 Message Scheduling"]
    F04["04 gRPC Auth and ACLs"]
    F05["05 Resilience and Definitions"]
    F06["06 Mgmt Auth and RBAC"]
    F07["07 Sagas and State Machines"]
    F08["08 Selective DLQ Routing"]
    F09["09 Fault Events and Observers"]
    F10["10 Temp Fan-Out Endpoints"]
    F11["11 Topic and Header Routing"]
    F12["12 Batch Consumers"]
    F13["13 Job Consumers"]
    F14["14 Priorities and Quotas"]
    F15["15 Claim Check Payloads"]
    F16["16 Multi-Tenancy / vhosts"]
    F17["17 Routing Slips / Courier"]
    F18["18 Polyglot Client SDKs"]
    F19["19 GitHub and DevOps Adoption"]
    F20["20 Recurring CRON Scheduling"]
    F21["21 Aspire Hosting Integration"]
    F22["22 T-SQL Send and Publish Bridge"]
    F23["23 Error Queues and Resend"]

    F01 --> F02
    F01 --> F07
    F02 --> F07
    F03 --> F07
    F03 --> F20
    F04 --> F20
    F06 --> F20
    F20 -. "complements recurring jobs" .-> F13
    F03 -. "optional timeout scheduling" .-> F13
    F04 -. "shared auth config" .-> F06
    F04 --> F16
    F06 --> F16
    F04 --> F18
    F09 --> F13
    F09 --> F17
    F01 --> F17
    F03 -. "wire contract" .-> F18
    F11 -. "wire contract" .-> F18
    F14 -. "wire contract" .-> F18
    F06 -. "WebUI screenshots" .-> F19
    F08 -. "WebUI screenshots" .-> F19
    F09 -. "observability artifacts" .-> F19
    F19 --> F21
    F11 -. "optional routing key" .-> F22
    F03 --> F23
    F06 --> F23
    F08 --> F23
```

---

## Shared Repository Guardrails (Apply to Every Feature)

Every feature plan in this directory MUST adhere to the existing repository architecture and build guardrails:

1. **SDK & Compiler Baseline:** `.NET 10` (`net10.0`), C# `14.0`, `global.json` pin (`10.0.401`, `rollForward: "latestFeature"`), `Nullable=enable`, `AnalysisLevel=latest-recommended`, `EnforceCodeStyleInBuild=true`, `TreatWarningsAsErrors=true`.
2. **File & Namespace Discipline:** LF line endings (`\n`, trailing LF), single file-scoped namespace matching folder structure (`IDE0130`/`IDE0161`), one top-level type per file (`RCS1060`), `PascalCase` `const`/`static readonly` fields at the top of each type, full XML docs on all `public` APIs.
3. **Binary & Wire Compatibility:**
   - `<EnablePackageValidation>true</EnablePackageValidation>` is enforced on `ServiceBroker.Net.Abstractions` and `ServiceBroker.Net.Client`. All API changes MUST be additive (no breaking signature changes or removals within `v2.x`).
   - All changes to [`protos/servicebroker/v1/broker.proto`](../../protos/servicebroker/v1/broker.proto) and [`MessageEnvelope`](../../src/ServiceBroker.Net.Abstractions/Protocol/MessageEnvelope.cs) MUST use additive field numbers/optional JSON properties so mixed-version `Client` and `Service` deployments stay compatible.
4. **Strict Dependency Boundaries (`ArchitectureGuardTests`):**
   - `ServiceBroker.Net.Abstractions`: zero SQL, gRPC, Protobuf, or EF Core dependencies.
   - `ServiceBroker.Net.Client`: zero `Microsoft.Data.SqlClient` or EF Core dependencies.
   - `ServiceBroker.Net.Service`: strict acyclic namespace DAG (`Infrastructure -> Configuration -> {Topology, Transport} -> Persistence -> Broker -> {Grpc, Health, Management, WebUi} -> Root`). Zero `Microsoft.Data.SqlClient` / `SqlBrokerCatalogReader` references outside `Infrastructure` and `Persistence`.
   - `END CONVERSATION WITH CLEANUP` remains strictly forbidden outside `SqlDialogMaintenanceStore.cs` and explicit opt-in administrative endpoints.
5. **Zero-DDL Production Parity:** Every new SQL Server Service Broker object or `[sb].*` metadata table MUST ship with:
   - Schema versioned idempotent DDL in `TopologyProvisioner` (`AutoCreate`),
   - Read-only validation in `ValidateOnly` mode,
   - Deterministic T-SQL + least-privilege runtime grants (`sb_service_runtime`, zero DDL) in `TopologyScriptGenerator`.
6. **Multi-Agent Execution & Verification Gate:** Implement sequentially using `dotnet-implementer` (`Workspace: "inherit"`), run deterministic gates (`dotnet format --verify-no-changes`, `dotnet build`, `dotnet pack --no-build` on packable libraries, `dotnet test` covering Unit, SQL Integration, `E2E`, and `Performance` where applicable), and finish each feature wave with parallel read-only `dotnet-reviewer` and `dotnet-clean-reviewer` sign-off (`0` Blocker, `0` Major).
