# Migrating from AMQP Brokers & Enterprise .NET Messaging Stacks

A neutral, factual architecture and pattern mapping guide for `.NET` teams moving from dedicated AMQP brokers (such as RabbitMQ) or enterprise `.NET` messaging frameworks (such as MassTransit) to **ServiceBroker.NET**.

- Back to [ServiceBroker.NET README](../README.md)
- Related: [Developer Guide](./developer-guide.md) · [Configuration & Security Reference](./configuration-and-security-reference.md) · [DBA & Operations Runbook](./operations-runbook.md)

---

## Concept & API Mapping Table

| Dedicated AMQP / .NET Messaging Concept | ServiceBroker.NET Equivalent | Notes |
| :--- | :--- | :--- |
| `IBus` | `IBus` (`ServiceBroker.Net.Messaging`) | Singleton entry point for sending, publishing, request clients, scheduling, and dynamic observer attachment (`Connect*Observer`). |
| `IPublishEndpoint` | `IPublishEndpoint` | Scoped publisher fanning out events to all subscribed endpoints via native SQL multicast `SEND ON CONVERSATION (@h1, @h2, ...)`. |
| `ISendEndpointProvider` / `ISendEndpoint` | `ISendEndpointProvider` / `ISendEndpoint` | Point-to-point commands targeting logical endpoint names (`"orders"` -> `[sb].[q_orders]`). Supports atomic `SendBatchAsync`. |
| `IConsumer<T>` | `IConsumer<TMessage>` | Consumes messages in a fresh DI `AsyncServiceScope` via `ConsumeAsync(ConsumeContext<TMessage>, CancellationToken)`. |
| `IConsumer<Batch<T>>` | `IConsumer<Batch<TMessage>>` | Broker-durable batch consumption (`ConfigureBatchConsumer<TConsumer, TMessage>`) with pipelined delivery, lease heartbeats, and `MessageLimit` / `TimeLimit`. |
| `ConsumerDefinition<T>` | `ConsumerDefinition<TConsumer>` | Convention-based endpoint, concurrency, retry, resilience, and fault configuration (`Global Defaults < ConsumerDefinition<T> < Explicit ReceiveEndpoint`). |
| `UseImmediateRetry` / `UseMessageRetry` | `ep.UseImmediateRetry(...)` | Tier 1 in-process retries (`Immediate`, `Interval`, `Intervals`, `Exponential` + jitter, `Handle<T>` / `Ignore<T>`) with `0` SQL rollbacks. |
| `UseDelayedRedelivery` | `ep.UseDelayedRedelivery(...)` | Tier 2 durable redelivery backed by native SQL Server `BEGIN CONVERSATION TIMER` (releases conversation-group lock immediately and survives restarts). |
| `UseKillSwitch` | `ep.UseKillSwitch(...)` | Per-endpoint credit-flow pause & single-probe recovery leaving backlog intact in SQL Server without DLQ storms. |
| `UseCircuitBreaker` | `ep.UseCircuitBreaker(...)` | `Closed -> Open -> HalfOpen` fast-fail protection raising `CircuitBreakerOpenException`. |
| `UseRateLimit` | `ep.UseRateLimit(...)` | Zero-dependency, `TimeProvider`-native `FixedWindow`, `SlidingWindow`, or `TokenBucket` throttling per endpoint. |
| `Fault<T>` / `Fault` | `Fault<TMessage>` / `Fault` | Opt-in (`PublishFaults = true`) terminal-failure events committed atomically in the same SQL transaction as DLQ routing, with loop suppression. |
| `IMessageScheduler` | `IMessageScheduler` (also on `IBus` & `ConsumeContext`) | Durable scheduling & cancellation via native SQL Server `BEGIN CONVERSATION TIMER` on `[sb].[q_scheduler]` and `[sb].[ScheduledMessages]`. |
| `MassTransitStateMachine<TState>` / `SagaStateMachineInstance` | `ServiceBrokerStateMachine<TState>` / `ISagaState` (`ServiceBroker.Net.Sagas`) | Strongly typed, compile-time-generic state machine compiled to standard `IConsumer<TMessage>` adapters with zero `Reflection.Emit`, `CompositeEvent`, and stale-token scheduling. |
| `AddEntityFrameworkOutbox` / `UseEntityFrameworkInbox` | `AddEntityFrameworkOutbox<TDbContext>(...)` / `UseEntityFrameworkInbox<TDbContext>()` (`ServiceBroker.Net.EntityFrameworkCore`) | Bring-your-own-driver EF Core transactional outbox & inbox mapped inside your **application** `DbContext` (never `[sb]`). |
| `ITestHarness` | `ITestHarness` (`ServiceBroker.Net.Testing`) | Zero-Docker in-memory test harness executing the real `ServiceBroker.Net.Client` pipeline with virtual `TimeProvider` and awaitable probe lists. |
| `TemporaryEndpoint` / auto-delete exclusive queues | `cfg.TemporaryEndpoint("prefix", ep => ...)` | Ephemeral per-replica fan-out endpoints backed by deterministic `tmp-{prefix}-{hash12}` slugs, lease renewal, graceful teardown, and orphan reaping. |
| Topic exchange (`orders.eu.*`, `audit.#`) | `ep.BindRoutingKey<TMessage>("orders.eu.*")` + `ctx.RoutingKey` | Native AMQP-style dot-delimited wildcard routing (`*` = 1 segment, `#` = 0+ segments, case-sensitive) evaluated via linear-time `SubscriptionRouteMatcher` and `[sb].[fn_MatchRoutingKey]` with per-endpoint deduplication. |
| Headers exchange (`x-match: all` / `any`) | `ep.BindHeaders<TMessage>(headers, HeaderMatchMode.All \| Any)` / `ep.Bind<TMessage>(...)` | Native exact-value header matching (case-insensitive keys, case-sensitive values, read-only `sb-*` headers allowed). Combine topic + header filters on one binding with `ep.Bind<TMessage>(...)` (logical `AND`). |
| Alternate exchange (unroutable publish fallback) | `SqlServerTransportOptions.AlternateEndpoint` / `AlternateEndpointsByMessageType` | Broker-configured fallback endpoint receiving unroutable publishes with `sb-alternate-reason = "no-matching-subscribers"`, `sb-alternate-endpoint`, and automatic loop prevention. Mirrored on `TestHarnessOptions`. |

---

## Key Operational Differences

### 1. Native SQL Server Service Broker Queues vs AMQP Exchanges & Bindings

- **AMQP brokers** route messages through exchanges (`fanout`, `direct`, `topic`), bindings, and broker-managed queues stored on a separate stateful cluster (typically 3+ nodes with quorum queues/Raft consensus).
- **ServiceBroker.NET** maps each receive endpoint directly to a native SQL Server Service Broker queue (`[sb].[q_{endpoint}]`) plus an optional dead-letter queue (`[sb].[q_{endpoint}_dlq]`). Point-to-point commands target the destination service directly. Pub/Sub events resolve active endpoint subscriptions from `[sb].[Subscriptions]` and fan out via native SQL multicast `SEND ON CONVERSATION (@h1, @h2, ...)`.
- There are **no polling tables** and **no separate stateful broker cluster** to back up, patch, or keep consistent with SQL Server.

### 2. Logical URN `[MessageType]` vs CLR Assembly-Qualified Names

- Frameworks that embed CLR `AssemblyQualifiedName` strings (e.g., `MyApp.Contracts.OrderSubmitted, MyApp.Contracts`) couple publishers and consumers to exact .NET namespaces and assembly names.
- ServiceBroker.NET serializes canonical UTF-8 JSON envelopes identified by explicit logical URNs via `[MessageType("urn:message:orders:order-submitted:v1")]`. Publishers, consumers, and future services can refactor namespaces, rename assemblies, or version contracts independently without breaking in-flight queue messages.

### 3. Broker-Held Transactional `RECEIVE` & Atomic Consume-and-Forward

- AMQP consumers typically receive an unacknowledged delivery over the wire, publish downstream messages as separate network calls, and send `basic.ack` afterward. Without an outbox or careful idempotency, a crash between downstream publish and `basic.ack` can duplicate or diverge state.
- In ServiceBroker.NET, `ServiceBroker.Net.Service` holds the SQL Server `RECEIVE` transaction open while streaming a message to a connected `ServiceBroker.Net.Client`. Downstream `context.SendAsync`, `context.PublishAsync`, `context.RespondAsync`, and `context.Schedule*Async` calls buffer on the client and piggyback on the gRPC `ACK` frame—committing the incoming `RECEIVE` and all downstream work in **one single ACID SQL Server transaction**.
- Note: When updating your own *application* database alongside messaging, still use `ServiceBroker.Net.EntityFrameworkCore` (`AddEntityFrameworkOutbox` / `UseEntityFrameworkInbox`) because application tables live outside the broker's `[sb]` schema.

### 4. Zero SQL Credentials on Clients & `ValidateOnly` DBA Scripts

- `ServiceBroker.Net.Service` is the **sole** process that opens SQL Server connections (`Microsoft.Data.SqlClient`). Application microservices connect solely over HTTP/2 gRPC (`:5001`) using optional `ApiKey`, `JwtBearer`, or `MutualTls` authentication and deny-by-default per-endpoint ACLs—zero SQL credentials or port `1433` firewall routes on clients.
- For change-controlled enterprises, DBAs export idempotent, credential-free T-SQL + least-privilege runtime grants (`GET /api/v1/topology/script?grantRole=sb_service_runtime`), apply DDL through standard CI/DBA pipelines, and run `ServiceBroker.Net.Service` with `ProvisioningMode=ValidateOnly` (zero runtime DDL permissions).

### 5. Dead-Letter & Poison Handling

- SQL Server automatically disables a Service Broker queue after 5 consecutive transaction rollbacks (error `9617`).
- ServiceBroker.NET quarantines repeated crash/lease/doomed-transaction loops at attempt `3` via `PoisonMessageGuard` and routes terminal failures to native per-endpoint (or shared `DeadLetterEndpoint`) DLQs with fault metadata, selective peek/replay/purge APIs, and metadata-only payload redaction by default.

---

## Incremental Migration Checklist

Adopt ServiceBroker.NET service by service without a big-bang cutover:

1. **Provision Broker Infrastructure**
   - [ ] Confirm target SQL Server version is 2022, 2025, or Azure SQL Managed Instance with `COMPATIBILITY_LEVEL >= 160` (not pre-2022 releases or Azure SQL Single DB `EngineEdition=5`).
   - [ ] Export and review Schema v6 T-SQL (`GET /api/v1/topology/script?grantRole=sb_service_runtime&sqlProducerRole=sb_sql_producer`) and deploy `ServiceBroker.Net.Service` in `ValidateOnly` mode.
   - [ ] Configure `:5000` (Management/WebUI/RBAC) and `:5001` (gRPC auth/TLS/ACLs) network boundaries and opt-in `OTEL_EXPORTER_OTLP_ENDPOINT`.

2. **Contract Preparation (Dual-Compatible)**
   - [ ] Annotate shared message contracts with stable `[MessageType("urn:message:...")]` attributes.
   - [ ] Audit consumers for assumptions about CLR type names, broker headers, or non-JSON serialization.

3. **Phase 1 — Shadow Consumer Verification**
   - [ ] Add `ServiceBroker.Net.Client` (and optionally `ServiceBroker.Net.Testing` for unit tests) to a low-risk service.
   - [ ] Dual-publish from the producer to both the existing AMQP broker and ServiceBroker.NET behind a feature flag.
   - [ ] Run a shadow consumer on ServiceBroker.NET (non-side-effecting or idempotent sink) to validate message contracts, ordering (`PartitionKey`), retry/DLQ behavior, latency, and OpenTelemetry traces.

4. **Phase 2 — Controlled Cutover**
   - [ ] Switch the primary consumer to read from ServiceBroker.NET while keeping the AMQP consumer idle or draining residual backlog.
   - [ ] Verify zero poison-message spikes, DLQ growth, or `sys.transmission_queue` errors in the Monitoring WebUI (`/`) and Grafana dashboard.
   - [ ] Once existing AMQP queues are fully drained, disable dual-publishing for that message type.

5. **Rollback Plan**
   - [ ] Keep dual-publish toggle and AMQP consumer configuration deployable until stability SLA is met (e.g., 7–14 days).
   - [ ] If rollback is triggered: re-enable AMQP publishing, pause or drain the ServiceBroker.NET consumer (using Kill Switch or scaling down workers), and replay any unacknowledged or dead-lettered messages after diagnosis.

---

> *RabbitMQ, MassTransit, and SQL Server are trademarks of their respective owners. ServiceBroker.NET is an independent, MIT-licensed open-source project and is not affiliated with, endorsed by, or sponsored by any of them.*
