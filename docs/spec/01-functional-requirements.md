# 01 - Functional Requirements

**Document ID:** `SPEC-01`  
**Status:** Draft (Specification v2.0 — Client–Server Architecture)  
**Scope:** Complete functional requirements catalog (`FR-001`–`FR-052`) with unique permanent identifiers, priorities, acceptance criteria, dependencies, and implementation phase mappings.

---

## 1. Conventions

- **Requirement IDs:** `FR-001` through `FR-052`. Identifiers are **permanent and MUST NOT be reused**. Requirements superseded by v2.0 architectural decisions ([ADR-011](adr/ADR-011.md), [ADR-012](adr/ADR-012.md)) remain explicitly listed with `Status: Superseded` for audit traceability.
- **Normative Keywords:** `MUST`, `MUST NOT`, `SHOULD`, `MAY` follow RFC 2119.
- **Priority Levels:**
  - **P0 (Critical):** Essential for core messaging correctness and v2.0 viability.
  - **P1 (High):** Essential for production readiness, monitoring, and developer productivity in v2.0.
  - **P2 (Medium):** Important operational or advanced capability scheduled in later v2.0 phases.
- **Phases:** Refer to [12 - Implementation Roadmap](12-roadmap.md) (`Phase 1` through `Phase 12`).

---

## 2. Message Contracts & Serialization

### FR-001: Strongly Typed Message Contracts
- **Description:** The framework (`ServiceBroker.Net.Abstractions` & `ServiceBroker.Net.Client`) MUST support strongly typed .NET message contracts (`class` or `record`) without requiring messages to inherit from a base class or implement a marker interface.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Plain C# `record` and `class` types with public properties or primary constructors can be sent, published, and consumed without implementing framework interfaces.
  2. Messages can optionally be decorated with `[MessageType("urn:message:<namespace>:<name>:v<version>")]` to override default type identifier conventions.
- **Dependencies:** None
- **Implementation Phase:** Phase 3

### FR-002: Stable Logical Message Type Identifiers
- **Description:** The framework MUST identify message types on the wire (both gRPC and SQL Service Broker envelopes) using stable, CLR-independent logical identifiers (URN format) and MUST NOT emit .NET assembly-qualified type names (`AssemblyQualifiedName`) as wire message type identifiers.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Every serialized envelope's `messageType` property uses the URN convention `urn:message:{namespace}:{name}:v{version}` or an explicit `[MessageType]` attribute value.
  2. Moving a message DTO between assemblies or changing its assembly version does not break deserialization when the logical message type identifier remains unchanged.
  3. Built-in validation rejects invalid or empty message type URNs at startup.
- **Dependencies:** FR-001
- **Implementation Phase:** Phase 3

### FR-003: Default JSON Serialization & Extensibility
- **Description:** The framework MUST use `System.Text.Json` (UTF-8 encoded) as the default message serializer, allow customization of `JsonSerializerOptions`, and expose an `IMessageSerializer` abstraction for custom serializer implementations.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Messages serialize to UTF-8 JSON bytes (carried via gRPC and stored as `varbinary(max)` in SQL Server Service Broker) using `System.Text.Json` with camelCase property naming by default.
  2. Users can customize `JsonSerializerOptions` via configuration callbacks.
  3. Replacing `IMessageSerializer` via DI routes all envelope/payload serialization through the custom implementation.
- **Dependencies:** FR-001
- **Implementation Phase:** Phase 3

### FR-004: Standardized Message Envelope
- **Description:** The framework MUST wrap all application payloads in a standardized JSON envelope containing `messageId`, `messageType`, `schemaVersion`, `correlationId`, `causationId`, `conversationId`, `sentAt`, `expiresAt`, `sourceService`, `destinationService`, `contentType`, `headers`, and `payload`.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Every message transmitted over gRPC and SQL Service Broker `SEND` conforms to the schema defined in [05 - Message Protocol](05-message-protocol.md).
  2. All envelope metadata properties are accessible to consumers via `ConsumeContext<T>`.
  3. Envelopes missing required fields (`messageId`, `messageType`, `payload`) are rejected as malformed messages.
- **Dependencies:** FR-002, FR-003
- **Implementation Phase:** Phase 3

### FR-005: Message Schema Versioning & Evolution
- **Description:** The framework MUST support safe schema evolution across application versions by ignoring unknown JSON properties by default, tolerating missing optional fields, and supporting explicit versioned message type identifiers and upcasters (`IMessageUpcaster`).
- **Priority:** P1
- **Acceptance Criteria:**
  1. A consumer running v1 deserializes a message sent by a v2 producer that added new optional properties without error.
  2. A consumer running v2 deserializes a message sent by a v1 producer that omitted newly added nullable/defaulted properties without error.
  3. Registered `IMessageUpcaster` components in `ServiceBroker.Net.Client` can transform a v1 JSON payload to a v2 contract prior to deserialization.
- **Dependencies:** FR-002, FR-003, FR-004
- **Implementation Phase:** Phase 3

---

## 3. Topology Provisioning & Management (`ServiceBroker.Net.Service`)

### FR-006: Platform Boundary & Service Broker Readiness Verification
- **Description:** `ServiceBroker.Net.Service` MUST verify at startup that the target database engine is within supported platform boundaries (`SERVERPROPERTY('EngineEdition') IN (2, 3, 4, 8)` — SQL Server on Windows/Linux or Azure SQL Managed Instance) and that Service Broker is enabled (`sys.databases.is_broker_enabled = 1`), failing fast with actionable diagnostics otherwise.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Connecting to a database with `is_broker_enabled = 0` throws `ServiceBrokerNotEnabledException` containing the database name and remediation SQL (`ALTER DATABASE [<DatabaseName>] SET ENABLE_BROKER`).
  2. Connecting to an unsupported engine (specifically Azure SQL Database `EngineEdition = 5`, Synapse/Fabric `6`/`11`, or SQL Edge `9`) throws `ServiceBrokerUnsupportedEngineException` explaining that native Service Broker requires SQL Server (Windows/Linux) or Azure SQL Managed Instance.
  3. Connecting to SQL Server Express (`EngineEdition = 4`) succeeds and logs an informational/warning diagnostic noting single-database/dev scope.
- **Dependencies:** None
- **Implementation Phase:** Phase 2

### FR-007: Automatic Idempotent Topology Provisioning
- **Description:** `ServiceBroker.Net.Service` MUST automatically and idempotently provision all required Service Broker objects (schema, message types, contracts, queues, services, DLQ queues/services, and framework metadata tables) when `ProvisioningMode.AutoCreate` is enabled—both at startup for configured endpoints and dynamically when a `Client` registers an endpoint in `AutoCreate` mode.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Running topology provisioning against an empty database creates all configured Service Broker objects cleanly.
  2. Running topology provisioning repeatedly (including concurrently from multiple starting `Service` replicas protected by `sp_getapplock`) succeeds with zero errors and no object recreation.
  3. All provisioned objects follow the naming conventions defined in [04 - Service Broker Integration](04-service-broker.md).
- **Dependencies:** FR-006
- **Implementation Phase:** Phase 2

### FR-008: Configurable Provisioning Modes
- **Description:** `ServiceBroker.Net.Service` MUST support three provisioning modes: `AutoCreate` (default for dev), `ValidateOnly` (verify objects exist without executing DDL), and `None` (skip provisioning and validation).
- **Priority:** P1
- **Acceptance Criteria:**
  1. In `ValidateOnly` mode, the `Service` runtime SQL principal needs zero DDL permissions (`CREATE QUEUE`, etc.); missing objects raise `TopologyValidationException` listing every missing object.
  2. In `None` mode, no catalog queries or DDL statements execute during startup.
  3. In `AutoCreate` mode, missing objects are created and existing objects are verified.
- **Dependencies:** FR-007
- **Implementation Phase:** Phase 2

### FR-009: Topology Schema Versioning & Migrations
- **Description:** `ServiceBroker.Net.Service` MUST track its internal metadata schema version in `[sb].[SchemaVersions]` and apply idempotent, forward-only upgrades when the framework version advances.
- **Priority:** P1
- **Acceptance Criteria:**
  1. Provisioning records the applied schema version, `service_broker_guid`, timestamp, and service version in `[sb].[SchemaVersions]`.
  2. If the database schema version is newer than the running `Service` supports, startup fails with `IncompatibleSchemaVersionException`.
  3. Forward migrations execute inside a transaction guarded by `sp_getapplock`.
- **Dependencies:** FR-007
- **Implementation Phase:** Phase 2

---

## 4. Core Messaging & Service Broker Transport

### FR-010: Asynchronous Point-to-Point Sending
- **Description:** The framework MUST support sending strongly typed messages asynchronously to a specific named receive endpoint (`ISendEndpoint.SendAsync<T>`), transmitting via gRPC from `ServiceBroker.Net.Client` to `ServiceBroker.Net.Service`, which executes native SQL Server Service Broker `SEND ON CONVERSATION`.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Calling `SendAsync<T>` serializes the envelope, invokes `BrokerService.Send` on `ServiceBroker.Net.Service`, and commits native Service Broker `SEND ON CONVERSATION` targeting the endpoint's Service Broker service.
  2. The sent message arrives in the target endpoint's native Service Broker queue and is retrievable via `RECEIVE`.
  3. Calling `SendAsync` with a non-existent or invalid endpoint name surfaces a clear exception (`EndpointNotFoundException`, gRPC `StatusCode.NotFound`, HTTP `404`). Local `BEGIN DIALOG` calls always bind to `'CURRENT DATABASE'` unless `RemoteBrokerInstanceGuid` is explicitly configured, and verify `sys.services` **or** `HAS_PERMS_BY_NAME(..., 'SERVICE', 'SEND')` in the same SQL batch as `BEGIN DIALOG` so messages never route to another database while least-privilege logins without `VIEW DEFINITION` keep working. When all matching subscribers of an event are missing on a publish (direct or planned settlement), the event routes to the configured `AlternateEndpoint` (respecting `MaxAlternateRoutingHops`; `Fault<T>` events skip cleanly with `EventId 1016` if the alternate endpoint is missing; `[sb].[sp_Publish]` has no `AlternateEndpoint` and returns `@MatchedSubscribers = 0`).
- **Dependencies:** FR-001, FR-004, FR-007
- **Implementation Phase:** Phase 3 (SQL transport) & Phase 4 (gRPC Client–Service integration)

### FR-011: Native Service Broker Message Receiving
- **Description:** `ServiceBroker.Net.Service` MUST receive messages exclusively via native Service Broker `WAITFOR (RECEIVE TOP (@batchSize) <columns> FROM [<schema>].[q_<endpoint>]), TIMEOUT @timeoutMs` commands against Service Broker queues and MUST NOT poll ordinary SQL tables.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Queue readers inside `ServiceBroker.Net.Service` execute `WAITFOR (RECEIVE)` with configurable wait timeout (default 5,000 ms) strictly when connected client stream credits are available.
  2. When a queue is empty, the reader blocks efficiently inside SQL Server until either a message arrives or the timeout elapses, consuming negligible CPU.
  3. Cancellation tokens interrupt active `WAITFOR` waits promptly during shutdown or when all client consumers for an endpoint disconnect.
- **Dependencies:** FR-007
- **Implementation Phase:** Phase 3

### FR-012: Native Service Broker System Message Handling
- **Description:** `ServiceBroker.Net.Service` MUST automatically recognize and handle Service Broker system message types (`EndDialog`, `Error`, `DialogTimer`) on every queue without ever forwarding them to `ServiceBroker.Net.Client` or user consumers.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Receiving `http://schemas.microsoft.com/SQL/ServiceBroker/EndDialog` executes `END CONVERSATION @handle` and commits cleanly.
  2. Receiving `http://schemas.microsoft.com/SQL/ServiceBroker/Error` parses the XML error payload (error code and description with XXE protection), logs a structured error, invokes error diagnostics/metrics, executes `END CONVERSATION @handle`, and commits cleanly.
  3. Receiving `http://schemas.microsoft.com/SQL/ServiceBroker/DialogTimer` dispatches to the internal timer handler (`DelayedRetryWorker`) and never invokes user `IConsumer<T>`.
- **Dependencies:** FR-011
- **Implementation Phase:** Phase 3

### FR-013: Managed Dialog Lifecycle & Pooled Dialog Recycling
- **Description:** `ServiceBroker.Net.Service` MUST manage Service Broker dialog lifetimes using a pool of reusable dialogs per `(InitiatorService, TargetService)` pair with graceful periodic recycling, and MUST NEVER invoke `END CONVERSATION WITH CLEANUP` in automated runtime paths.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Repeated `SendAsync` / `PublishAsync` calls reuse existing open dialogs from `[sb].[DialogPool]` instead of opening a new dialog per message.
  2. Dialogs exceeding configured `MaxMessagesPerDialog` or `MaxDialogAge` are gracefully rotated: new messages route to a replacement dialog while the retiring dialog executes standard `END CONVERSATION` handshake.
  3. After sending 10,000 messages in integration tests, `sys.conversation_endpoints` does not accumulate leaked `DI` or `CO` endpoints.
  4. Static analysis / code review confirms zero occurrences of `WITH CLEANUP` in automated runtime code paths.
- **Dependencies:** FR-010, FR-012
- **Implementation Phase:** Phase 5

### FR-014: Message Context & Header Propagation
- **Description:** The framework MUST allow producers to attach custom headers, `CorrelationId`, `CausationId`, `TimeToLive`, and `PartitionKey` on send/publish, and MUST automatically propagate `CorrelationId` and set `CausationId` when a consumer sends or publishes downstream messages via `ConsumeContext<T>`.
- **Priority:** P1
- **Acceptance Criteria:**
  1. Custom key-value headers set via `SendContext` / `PublishContext` are readable in `ConsumeContext<T>.Headers`.
  2. Sending or publishing a downstream message via `ConsumeContext<T>` automatically inherits the incoming `CorrelationId` (if not explicitly overridden) and sets `CausationId` to the incoming `MessageId`.
- **Dependencies:** FR-004, FR-010
- **Implementation Phase:** Phase 3 (envelope headers) & Phase 4 (`ConsumeContext` propagation)

---

## 5. Consumers, Pipeline & Dependency Injection (`ServiceBroker.Net.Client`)

### FR-015: Strongly Typed Consumer Programming Model
- **Description:** `ServiceBroker.Net.Abstractions` and `ServiceBroker.Net.Client` MUST provide an `IConsumer<TMessage>` interface with `Task ConsumeAsync(ConsumeContext<TMessage> context, CancellationToken cancellationToken = default)` for processing incoming messages delivered over gRPC from `ServiceBroker.Net.Service`.
- **Priority:** P0
- **Acceptance Criteria:**
  1. A class implementing `IConsumer<OrderSubmitted>` receives deserialized `OrderSubmitted` instances wrapped in `ConsumeContext<OrderSubmitted>`.
  2. A single consumer class may implement multiple `IConsumer<T>` interfaces for different message types.
  3. Messages on a queue whose `messageType` has no registered consumer on that endpoint follow the configured unhandled-message policy (`MoveToDeadLetter` by default, or `Discard` / `LogAndDiscard`).
- **Dependencies:** FR-001, FR-004, FR-011, FR-045
- **Implementation Phase:** Phase 4

### FR-016: Dependency Injection & Scoped Consumer Lifetime
- **Description:** `ServiceBroker.Net.Client` MUST integrate with `Microsoft.Extensions.DependencyInjection` via `services.AddServiceBrokerClient(configure)` and MUST create a new `AsyncServiceScope` per received message so scoped services (for example, repositories and HTTP clients) are cleanly isolated and disposed.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Each message execution resolves `IConsumer<T>` and its dependencies from a fresh `AsyncServiceScope`.
  2. `IAsyncDisposable` and `IDisposable` scoped dependencies are deterministically disposed after message processing completes or fails.
  3. `IBus`, `IPublishEndpoint`, `ISendEndpointProvider`, and `IRequestClient<T>` are resolvable from DI with documented lifetimes (see [06 - Public API Specification](06-public-api.md)).
- **Dependencies:** FR-015
- **Implementation Phase:** Phase 4

### FR-017: Consumer Registration & Endpoint Mapping
- **Description:** `ServiceBroker.Net.Client` MUST support both explicit consumer registration (`cfg.AddConsumer<TConsumer>()`) and assembly scanning (`cfg.AddConsumers(assemblies)`), as well as explicit and convention-based receive endpoint configuration (`cfg.ReceiveEndpoint("orders", configure)`), synchronizing endpoint registrations with `ServiceBroker.Net.Service` upon connect.
- **Priority:** P1
- **Acceptance Criteria:**
  1. Explicitly registered consumers bind to configured receive endpoints and register their logical URN message types with `ServiceBroker.Net.Service`.
  2. Convention-based endpoint naming (`IEndpointNameFormatter`, default kebab-case) maps consumers to endpoints automatically when `ConfigureEndpoints()` is invoked.
  3. Duplicate or conflicting endpoint/consumer configurations throw a descriptive `ServiceBrokerConfigurationException` at startup.
- **Dependencies:** FR-016
- **Implementation Phase:** Phase 4

### FR-018: Hosted Background Consumption & Graceful Shutdown
- **Description:** Both `ServiceBroker.Net.Client` (gRPC consume stream host) and `ServiceBroker.Net.Service` (SQL `WAITFOR (RECEIVE)` host) MUST run via `IHostedService` and MUST support graceful shutdown that stops issuing new receive credits / `RECEIVE` calls, allows in-flight deliveries to finish and `ACK`/commit within `ShutdownTimeout`, and cleanly cancels idle waits.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Stopping either `Client` or `Service` `IHost` cancels idle waits within 2 seconds (`NFR-019`).
  2. In-flight consumer executions finish and transmit their gRPC `ACK` (and `Service` commits the SQL transaction) up to `ShutdownTimeout` (default 30 seconds).
  3. If a consumer exceeds `ShutdownTimeout`, its `CancellationToken` is signaled and `Service` rolls back the uncommitted SQL transaction cleanly so messages remain durably in the queue.
- **Dependencies:** FR-011, FR-016, FR-045, FR-046
- **Implementation Phase:** Phase 4

### FR-019: Composable Middleware Pipeline (Filters)
- **Description:** `ServiceBroker.Net.Client` MUST provide an extensible filter/middleware pipeline (`IConsumeFilter`, `ISendFilter`, `IPublishFilter`) allowing users and framework features to intercept message dispatch and consumption.
- **Priority:** P1
- **Acceptance Criteria:**
  1. Multiple registered filters execute in deterministic registration order (FIFO wrapping).
  2. Filters can inspect/modify headers, short-circuit execution, measure timings, or handle exceptions.
  3. Framework features (logging, telemetry, immediate retries) compose cleanly through the same pipeline architecture.
- **Dependencies:** FR-015, FR-016
- **Implementation Phase:** Phase 4

---

## 6. Concurrency, Ordering & Resiliency

### FR-020: Configurable Concurrent Workers per Endpoint
- **Description:** The framework MUST allow configuring the maximum number of concurrent message deliveries (`ConcurrencyLimit`) per receive endpoint on `Client` (expressed as gRPC flow-control credits) and bounded by server-side SQL worker caps on `Service`, so multiple messages from distinct conversation groups process in parallel.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Configuring `ConcurrencyLimit = 8` grants 8 in-flight delivery credits on the gRPC `ConsumeStream`, driving up to 8 concurrent SQL `WAITFOR (RECEIVE)` workers in `ServiceBroker.Net.Service`.
  2. Integration/E2E tests confirm concurrent execution of messages sent across distinct dialogs in the dialog pool.
  3. Setting `ConcurrencyLimit = 1` enforces strict single-message concurrency on that client instance.
- **Dependencies:** FR-013, FR-018, FR-046
- **Implementation Phase:** Phase 5

### FR-021: Conversation-Group-Scoped Receive Batching
- **Description:** `ServiceBroker.Net.Service` MUST support configurable `ReceiveBatchSize` (`RECEIVE TOP (@batchSize)`) so a server worker can retrieve and stream multiple sequential messages from the same locked conversation group within a single SQL round-trip.
- **Priority:** P1
- **Acceptance Criteria:**
  1. When `ReceiveBatchSize > 1`, `RECEIVE TOP (@batchSize)` retrieves up to `N` messages belonging to the locked conversation group in `message_sequence_number` order and streams them sequentially to the client under per-message savepoints.
  2. Default `ReceiveBatchSize = 1` prioritizes simple per-message transaction semantics; values `> 1` process each message in order within the batch transaction (using per-message savepoints in Phase 9).
- **Dependencies:** FR-011, FR-020
- **Implementation Phase:** Phase 5

### FR-022: Ordered Partitioned Delivery via PartitionKey
- **Description:** The framework MUST allow producers to specify a `PartitionKey` on send/publish so that `ServiceBroker.Net.Service` routes all messages sharing the same `PartitionKey` to the same dialog (and thus the same Service Broker conversation group), guaranteeing strict FIFO processing order for that key.
- **Priority:** P1
- **Acceptance Criteria:**
  1. Sending 100 messages with `PartitionKey = "order-42"` processes them strictly in sequence (`1..100`), even with `ConcurrencyLimit = 8` across multiple `Service` and `Client` instances.
  2. Messages with different partition keys (`"order-42"` vs. `"order-99"`) process concurrently across distinct dialog pool slots.
- **Dependencies:** FR-013, FR-020
- **Implementation Phase:** Phase 5

### FR-023: Multi-Instance Competing Consumers (`Service` & `Client` Scale-Out)
- **Description:** Multiple deployed `ServiceBroker.Net.Service` replicas and multiple `ServiceBroker.Net.Client` instances consuming from the same endpoint MUST safely act as competing consumers without duplicate concurrent processing of the same message or conversation group.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Two or more independent `Client` hosts (connected to 1 or more `Service` replicas) consuming from the same endpoint process 1,000 published messages with every message delivered and committed once under normal operation (zero double execution).
  2. Messages belonging to the same conversation group are never processed concurrently by two workers or instances.
- **Dependencies:** FR-013, FR-020
- **Implementation Phase:** Phase 5

### FR-024: Transient Database & Network Outage Recovery
- **Description:** `ServiceBroker.Net.Service` workers MUST recover automatically from transient SQL Server outages via jittered exponential backoff, and `ServiceBroker.Net.Client` hosts MUST recover automatically from `ServiceBroker.Net.Service` restarts or gRPC stream drops via jittered exponential backoff—without crashing either process.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Simulated transient SQL Server failures (connection drop, `KILL <spid>`, container restart) do not crash `ServiceBroker.Net.Service`.
  2. Simulated `ServiceBroker.Net.Service` restarts or gRPC disconnects do not crash `ServiceBroker.Net.Client`; clients automatically re-register endpoints and reopen `ConsumeStream`.
  3. Workers and clients resume consuming queued messages cleanly within `<= 35 seconds` (`NFR-003`) once availability returns.
- **Dependencies:** FR-018, FR-020, FR-045
- **Implementation Phase:** Phase 5

---

## 7. Publish/Subscribe

### FR-025: Asynchronous Event Publishing
- **Description:** The framework MUST provide `IPublishEndpoint.PublishAsync<TMessage>(TMessage message, CancellationToken cancellationToken)` in `ServiceBroker.Net.Client` (calling `BrokerService.Publish` on `ServiceBroker.Net.Service`) to broadcast domain events to all currently subscribed receive endpoints without the publisher knowing subscriber names.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Publishing an event with 3 subscribed endpoints delivers an independent copy of the event to all 3 native Service Broker endpoint queues.
  2. Publishing an event with 0 subscribers succeeds without error (emitting debug log and `servicebroker.publish.unsubscribed` metric).
- **Dependencies:** FR-013, FR-016, FR-045
- **Implementation Phase:** Phase 6

### FR-026: Durable Subscription Registry
- **Description:** `ServiceBroker.Net.Service` MUST maintain a durable subscription registry in `[sb].[Subscriptions]` mapping logical `MessageType` URNs to subscriber Service Broker service names, automatically upserted when `Client` endpoints register on connect.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Connecting a `Client` hosting `IConsumer<OrderCreated>` on endpoint `billing` registers `(urn:message:orders:order-created:v1 -> //servicebroker.net/services/billing)` in `[sb].[Subscriptions]`.
  2. Multiple `Client` replicas hosting the same endpoint perform idempotent upserts without conflict.
  3. `Service` replicas cache subscription lookups with configurable refresh/invalidation (`SubscriptionCacheTtl`, default 30 seconds, plus immediate local invalidation on `RegisterEndpoint` and explicit refresh API).
- **Dependencies:** FR-007, FR-017, FR-025
- **Implementation Phase:** Phase 6

### FR-027: Native Service Broker Multicast SEND Fan-Out
- **Description:** When publishing to multiple subscribers, `ServiceBroker.Net.Service` MUST use SQL Server's native multi-handle `SEND ON CONVERSATION (@h1, @h2, @hN)` syntax so SQL Server stores the payload once and atomically fans out delivery.
- **Priority:** P1
- **Acceptance Criteria:**
  1. Publishing to `K` subscribers (`K > 1`, up to configurable chunk size of 64 handles per batch) executes a single multi-handle `SEND ON CONVERSATION` statement per chunk.
  2. If a cached handle in the multicast set has transitioned to `ER`/`DI`/`DO`, `Service` detects the failure, refreshes the broken handle(s), and retries the multicast `SEND` transparently.
- **Dependencies:** FR-013, FR-025, FR-026
- **Implementation Phase:** Phase 6

### FR-028: Polymorphic Event Dispatch
- **Description:** The framework MUST support publishing a concrete message type whose envelope carries its full logical type hierarchy (`messageTypes` array of opted-in base types/interfaces), enabling subscribers listening on an interface or base event to receive derived events without duplication.
- **Priority:** P2
- **Acceptance Criteria:**
  1. Publishing `GoldOrderSubmitted : IOrderSubmitted` delivers the message to both a subscriber of `GoldOrderSubmitted` and a subscriber of `IOrderSubmitted` (without duplicating delivery if the same endpoint subscribes to both).
  2. Polymorphic publishing is opt-in or configurable via message topology conventions to avoid unintended coupling to framework interfaces (`IEquatable<T>`, etc.).
- **Dependencies:** FR-002, FR-025, FR-026
- **Implementation Phase:** Phase 6

---

## 8. Request/Response

### FR-029: Strongly Typed Asynchronous Request/Response Client
- **Description:** `ServiceBroker.Net.Client` MUST provide `IRequestClient<TRequest>` supporting `GetResponseAsync<TResponse>(TRequest request, CancellationToken, TimeSpan? timeout)` over gRPC `BrokerService.Request` for asynchronous RPC-style messaging backed by Service Broker dialogs.
- **Priority:** P1
- **Acceptance Criteria:**
  1. Calling `GetResponseAsync<OrderStatusResponse>(new GetOrderStatus(id))` sends the request via `Service` and asynchronously returns `Response<OrderStatusResponse>` when the consumer responds.
  2. Exceeding `timeout` (default 30 seconds) cancels the wait, ends the initiator dialog cleanly in `Service`, and throws `RequestTimeoutException`.
  3. Triggering `CancellationToken` cancels the gRPC call, removes the pending awaiter in `Service`, and ends the initiator dialog cleanly.
- **Dependencies:** FR-015, FR-020, FR-045
- **Implementation Phase:** Phase 7

### FR-030: Dedicated Request Dialog & Service Replica Reply Routing
- **Description:** For each Request/Response invocation, the handling `ServiceBroker.Net.Service` replica MUST open a dedicated Service Broker dialog with `LIFETIME` aligned to the request timeout, originating from that replica's dedicated reply service, so the responding `Client` replies via `ConsumeContext<T>.RespondAsync<TResponse>()` and `Service` routes the response back on the exact `conversation_handle`.
- **Priority:** P1
- **Acceptance Criteria:**
  1. Multiple `Service` and `Client` instances issuing concurrent requests always route replies back to the exact requesting `Service` replica and awaiting `Client` RPC.
  2. Upon `ACK` containing the response, the responder's `Service` executes `SEND` + `END CONVERSATION`; upon receiving the response (and `EndDialog`), the requester's `Service` completes the RPC and ends its side cleanly.
  3. Both dynamic per-replica reply queues (`AutoCreate`) and pre-provisioned static `ReplyEndpointName` (`ValidateOnly`/`None`) are supported (`OQ-03`), with stale reply queues inspectable/cleanable via Management API.
- **Dependencies:** FR-012, FR-029
- **Implementation Phase:** Phase 7

### FR-031: Multi-Response Types & Fault Propagation
- **Description:** `IRequestClient<TRequest>` MUST support discriminated multi-response calls (`GetResponseAsync<T1, T2>`) and MUST propagate terminal consumer faults back to the requester as a typed `RequestFaultException` without waiting for timeout.
- **Priority:** P1
- **Acceptance Criteria:**
  1. A consumer responding with either `OrderFound` or `OrderNotFound` resolves `Response<OrderFound, OrderNotFound>` with the matching branch populated.
  2. If the consumer throws an unhandled exception (after retries, if any), `Client` sends `NACK(Fault)` and `Service` sends a structured `Fault` response message on the request dialog so the requester fails fast with `RequestFaultException` containing sanitized fault metadata.
- **Dependencies:** FR-029, FR-030
- **Implementation Phase:** Phase 7

---

## 9. Transactions, Acknowledgements & Atomic Pipelines

### FR-032: Broker-Side Transactional RECEIVE Semantics
- **Description:** Every `RECEIVE` operation inside `ServiceBroker.Net.Service` MUST execute inside an explicit `SqlTransaction` that commits ONLY after the consuming `Client` sends `ACK` (or after `Service` executes savepoint-isolated delayed retry / DLQ transfer on `NACK`), and rolls back on unhandled crash, disconnect, lease timeout, or doomed SQL transaction.
- **Priority:** P0
- **Acceptance Criteria:**
  1. If either the `Client` or `Service` process terminates abruptly mid-consumption, SQL Server rolls back the transaction and the message remains intact in the Service Broker queue for redelivery.
  2. Once `ConsumeAsync` completes without exception, `Client` transmits `ACK`, and `Service` commits the SQL transaction, the message is permanently removed from the queue.
- **Dependencies:** FR-011, FR-015, FR-046
- **Implementation Phase:** Phase 3 (SQL transport primitive) & Phase 4 (gRPC ACK/NACK integration)

### FR-033: Application-Managed Transactional SEND & PUBLISH *(Superseded)*
- **Status:** **Superseded in v2.0** by [ADR-011](adr/ADR-011.md), `FR-046`, and `FR-047`.
- **Rationale:** In v2.0, `ServiceBroker.Net.Client` connects solely to `ServiceBroker.Net.Service` over gRPC with zero direct SQL Server connections. Direct caller `SqlConnection`/`SqlTransaction` sharing (`ITransactionalBus`) is replaced by server-side atomic batches (`FR-047`) and application-level outbox/idempotency for client domain databases. Identifier `FR-033` is permanently retired.

### FR-034: Consumer Access to Active Receive Transaction *(Superseded)*
- **Status:** **Superseded in v2.0** by [ADR-011](adr/ADR-011.md) and `FR-047`.
- **Rationale:** Because `ServiceBroker.Net.Service` owns the SQL `RECEIVE` transaction across a gRPC boundary, `ConsumeContext.Database` cannot be exposed directly to remote clients. Downstream `context.SendAsync`, `context.PublishAsync`, and `context.RespondAsync` still commit atomically inside the `RECEIVE` transaction via `FR-047`. Identifier `FR-034` is permanently retired.

### FR-035: Ambient TransactionScope Compatibility *(Superseded)*
- **Status:** **Superseded in v2.0** by [ADR-011](adr/ADR-011.md).
- **Rationale:** Client applications do not hold SQL Server connections for Service Broker transport. (Internally inside `ServiceBroker.Net.Service`, autonomous dialog pool creation continues to use `TransactionScopeOption.Suppress` so server rollbacks never corrupt `[sb].[DialogPool]`.) Identifier `FR-035` is permanently retired.

---

## 10. Error Handling, Retries & Poison Messages

### FR-036: Immediate (In-Process) Retry Policies
- **Description:** `ServiceBroker.Net.Client` MUST support configurable immediate retry policies per endpoint or globally (None, Immediate `N`, Interval, Exponential Backoff with Jitter) with exception filtering (`Handle<TException>()`, `Ignore<TException>()`), executing within the active broker delivery lease while discarding any buffered downstream messages between failed attempts.
- **Priority:** P0
- **Acceptance Criteria:**
  1. A consumer throwing a transient exception twice and succeeding on attempt 3 succeeds without dead-lettering; downstream messages buffered during failed attempts 1 & 2 are discarded and never sent to `Service`.
  2. Exceptions matched by `Ignore<TException>()` bypass immediate retries and proceed straight to `NACK(DeadLetter)` (or `NACK(DelayedRedelivery)` if configured).
  3. Configuration validation warns if total immediate retry delay exceeds `30 seconds` (recommending Tier 2 delayed redelivery).
- **Dependencies:** FR-019, FR-046
- **Implementation Phase:** Phase 9

### FR-037: Delayed Redelivery via Native Conversation Timers
- **Description:** The framework MUST support configurable delayed redelivery intervals (e.g., 5s, 30s, 5m) executed inside `ServiceBroker.Net.Service` using native SQL Server Service Broker `BEGIN CONVERSATION TIMER` wakeups (never table polling).
- **Priority:** P1
- **Acceptance Criteria:**
  1. When `Client` exhausts immediate retries and sends `NACK(DelayedRedelivery)`, `Service` rolls back savepoint `sb_msg_i`, schedules a native `BEGIN CONVERSATION TIMER` with the next delay, increments the `sb-redelivery-count` header, and commits the original `RECEIVE` (immediately releasing the conversation group lock!).
  2. After the configured delay elapses, SQL Server delivers `DialogTimer` to `[sb].[q_retry]`, and `DelayedRetryWorker` atomically re-enqueues the message onto the target endpoint queue and ends the timer dialog cleanly.
  3. Scheduled delayed retries survive both `Client` and `Service` restarts because timers are persisted durably inside SQL Server.
- **Dependencies:** FR-012, FR-036, FR-046
- **Implementation Phase:** Phase 9

### FR-038: Native Service Broker Dead-Letter Queue (DLQ)
- **Description:** Every receive endpoint in `ServiceBroker.Net.Service` MUST have a paired native Service Broker Dead-Letter Service and Queue (`q_{endpoint}_dlq`) to which faulted messages (exhausted retries, non-retryable exceptions, deserialization failures, unhandled message types, expired messages per policy, or poison quarantines) are routed transactionally with fault diagnostic headers.
- **Priority:** P0
- **Acceptance Criteria:**
  1. A message whose retries are exhausted (`NACK(DeadLetter)`) is atomically moved by `Service` to the endpoint's DLQ Service Broker service with headers recording `sb-fault-exception-type`, `sb-fault-message`, `sb-fault-stacktrace` (configurable), `sb-fault-timestamp`, `sb-retry-count`, and `sb-original-endpoint`.
  2. Moving a message to DLQ rolls back the message savepoint first, commits the DLQ `SEND` + original `RECEIVE`, and allows subsequent messages on the queue to continue processing unimpeded.
  3. Malformed JSON payloads that fail deserialization are routed directly to DLQ without retrying.
- **Dependencies:** FR-007, FR-036, FR-046
- **Implementation Phase:** Phase 9

### FR-039: Poison Message & Queue-Disablement Protection
- **Description:** `ServiceBroker.Net.Service` MUST protect against hard poison messages (client crashes/disconnects, lease timeouts, oversized downstream settlements, or doomed `XACT_STATE() = -1` SQL rollbacks) while defaulting endpoint queues to `POISON_MESSAGE_HANDLING (STATUS = OFF)` (`EnableNativePoisonMessageHandling = false`) and keeping native `POISON_MESSAGE_HANDLING (STATUS = ON)` on dead-letter and system queues (`q_<broker>_bus`, `q_retry`, `q_scheduler`, `q_tsql_initiator`, `q_reply_*`). Operators MAY opt individual endpoint queues into `EnableNativePoisonMessageHandling = true`. `ServiceBroker.Net.Service` MUST detect and alert if any queue becomes disabled (`is_receive_enabled = 0`).
- **Priority:** P0
- **Acceptance Criteria:**
  1. If a SQL transaction becomes uncommittable (`XACT_STATE() = -1`) or a client crashes/drops mid-delivery, `Service` rolls back the outer transaction cleanly rather than crashing the worker loop.
  2. Repeated unrecoverable rollbacks on the same `(ConversationHandle, MessageSequenceNumber)` trigger `PoisonMessageGuard` quarantine to DLQ (default threshold `3 < 5`). Deterministic `MessageTooLargeException` failures during batch settlement roll back only the batch-plan savepoint (`sb_batch_plan`), quarantine the failing owner message, and commit healthy messages in the same transaction without rolling back the outer `RECEIVE`.
  3. Endpoint queues default to `POISON_MESSAGE_HANDLING (STATUS = OFF)` in both `Service` and `Client` (including temporary endpoints) so concurrent workers and multi-replica deployments do not aggregate rollbacks into an unintended queue-wide shutdown. Dead-letter queues (`q_<endpoint>_dlq`) and system queues retain `STATUS = ON`.
  4. `AutoCreate` provisioning MUST NOT execute `ALTER QUEUE` inside its provisioning transaction or while holding `sp_getapplock` (`GenerateProvisioningStatements` emits only `CREATE QUEUE`, while `GenerateProvisioningScript` retains `ALTER QUEUE` for operator scripts). After commit, `QueuePoisonHandlingReconciler` compares each queue against `sys.service_queues.is_poison_message_handling_enabled` and alters differing queues individually in autocommit mode with `SET LOCK_TIMEOUT 500;` (always resetting `SET LOCK_TIMEOUT -1;` even on error) within a ~2 s startup/registration budget, never modifying queue `STATUS`. Queues hitting lock contention (`1222`/`1205`) or exceeding the budget log Warning `EventId 1023` once with the manual SQL and retry via the hosted `QueuePoisonHandlingReconcilerWorker` (every 10 s) using the live topology; when altered later it logs Information `EventId 1024`. Non-lock failures (e.g., missing permissions) log Warning `EventId 1025` without stopping startup. Transient SQL connection loss (including killed sessions such as error `596` or closed connections) is rethrown from `TryAlterQueueAutocommitAsync` rather than dropping pending queues: startup/registration sets a pending full rescan and logs Warning `EventId 1025`, single-queue temporary renewal defers the queue with Warning `EventId 1023`, and background retries keep queues pending while logging Warning `EventId 4017` and Information `EventId 4018` on recovery. `QueuePoisonHandlingReconcilerWorker` runs in all provisioning modes: in `AutoCreate` it reconciles durable and temporary queues, while in `ValidateOnly` and `None` modes it retries strictly deferred temporary-endpoint updates (`AllowTemporaryEndpointDdl = true`) and never alters durable queues. A queue that is never idle keeps its old setting until a quiet moment. `ValidateOnly` mode MUST NOT alter durable queues or fail validation on a mismatch; instead it logs Warning `EventId 1022` (`QueuePoisonMessageHandlingMismatch`) with the exact remediation SQL.
  5. If SQL Server disables a queue (`is_receive_enabled = 0`), `Service` detects SQL error `9617` (or catalog check), logs a Critical event (`EventId 5001`), emits a metric, surfaces the alert in the Monitoring WebUI, and transitions `ServiceBrokerHealthCheck` to `Unhealthy`.
- **Dependencies:** FR-032, FR-038, FR-046
- **Implementation Phase:** Phase 9

---

## 11. Observability, Health Checks & Operations

### FR-040: OpenTelemetry Tracing & Metrics
- **Description:** Both `ServiceBroker.Net.Client` and `ServiceBroker.Net.Service` MUST instrument send, publish, receive, consume, retry, and dead-letter operations using `System.Diagnostics.ActivitySource` (`ServiceBroker.Net`) following OpenTelemetry Messaging Semantic Conventions (propagating W3C `traceparent`/`tracestate` across both gRPC headers and JSON envelope headers) and `System.Diagnostics.Metrics.Meter` (`ServiceBroker.Net`).
- **Priority:** P1
- **Acceptance Criteria:**
  1. Producer `Activity` (kind `Producer`) in `Client` injects `traceparent`/`tracestate` into the envelope and gRPC call; `Service` preserves/links the trace context into SQL Service Broker.
  2. Consumer `Activity` (kind `Consumer`) in `Client` extracts parent context and creates a linked/child span covering message processing.
  3. Counters and histograms are emitted on both `Client` and `Service` for sent, published, received, consumed, retried, dead-lettered messages, processing duration, active gRPC streams, and active SQL workers.
- **Dependencies:** FR-014, FR-019, FR-038, FR-045
- **Implementation Phase:** Phase 10

### FR-041: Structured Logging & Sensitive Data Redaction
- **Description:** Both `ServiceBroker.Net.Client` and `ServiceBroker.Net.Service` MUST emit structured logs via `Microsoft.Extensions.Logging` using compile-time `[LoggerMessage]` definitions and MUST NOT log raw message payloads or SQL connection string credentials by default.
- **Priority:** P1
- **Acceptance Criteria:**
  1. All lifecycle events (startup, provisioning, client connect/disconnect, dialog rotation, retries, dead-lettering, queue disablement, shutdown) produce structured logs with `Endpoint`, `MessageId`, `MessageType`, `CorrelationId`, and `ConversationHandle`.
  2. Message payload bodies are never logged unless explicitly enabled via a debug diagnostic option.
- **Dependencies:** FR-018, FR-038
- **Implementation Phase:** Phase 10

### FR-042: Health Checks Integration
- **Description:** `ServiceBroker.Net.Service` MUST expose `/health/live` and `/health/ready` (`AddServiceBrokerHealthCheck()`) reporting SQL connectivity, Service Broker enabled status, receive queue enabled status (`is_receive_enabled`), worker liveness, and configurable thresholds for `sys.transmission_queue` backlog or DLQ depth; `ServiceBroker.Net.Client` MUST provide `AddServiceBrokerClientHealthCheck()` reporting gRPC broker connectivity and active consume stream liveness.
- **Priority:** P1
- **Acceptance Criteria:**
  1. `Service` health check returns `Healthy` when DB is reachable, broker is enabled, all active queues are enabled, and workers are healthy.
  2. `Service` health check returns `Unhealthy` when a receive queue is disabled (`is_receive_enabled = 0`), Service Broker is disabled, or DB connectivity is lost.
  3. `Service` health check returns `Degraded` when `sys.transmission_queue` contains messages with non-empty `transmission_status` errors or exceeds configured warning thresholds.
  4. `Client` health check returns `Healthy` when connected to `ServiceBroker.Net.Service` with active streams and `Unhealthy`/`Degraded` when disconnected or reconnecting.
- **Dependencies:** FR-006, FR-039, FR-045
- **Implementation Phase:** Phase 10

### FR-043: Operational CLI Tool (`servicebroker-cli`) *(Superseded)*
- **Status:** **Superseded in v2.0** by [ADR-012](adr/ADR-012.md), `FR-048` (Monitoring & Operations WebUI), `FR-049` (Management REST/OpenAPI API), and `FR-051` (TestBench MCP Server).
- **Rationale:** All CLI capabilities (`script`, `validate`, `inspect`, `dlq peek/replay/purge`, `subscriptions`, and gated administrative `cleanup-dialogs`) are served directly by `ServiceBroker.Net.Service`'s Management REST API and integrated WebUI without requiring a separate CLI binary or distributing SQL credentials to workstations. Identifier `FR-043` is permanently retired.

### FR-044: Message Expiration (TTL) & Cross-Database / Encryption Hooks
- **Description:** The framework MUST support optional per-message `TimeToLive` (skipping expired messages upon receive according to policy) and server-side configuration hooks in `ServiceBroker.Net.Service` for Service Broker dialog `ENCRYPTION = ON | OFF`, `TO SERVICE '<targetService>', '<brokerInstanceGuid>'`, and custom `WITH RELATED_CONVERSATION_GROUP`.
- **Priority:** P2
- **Acceptance Criteria:**
  1. A message whose `expiresAt` UTC timestamp has passed before consumption is skipped (routed to DLQ or discarded per endpoint `ExpiredMessagePolicy`) without invoking `IConsumer<T>`.
  2. `Service` endpoint routing options allow specifying a remote `BrokerInstanceGuid` and `EnableDialogEncryption = true` for cross-database / cross-instance Service Broker topologies.
- **Dependencies:** FR-004, FR-013, FR-038
- **Implementation Phase:** Phase 12

---

## 12. Client–Server Transport, WebUI, Management API, TestBench & Containers (v2.0)

### FR-045: gRPC (HTTP/2) Client–Server Transport & Endpoint Registration
- **Description:** `ServiceBroker.Net.Service` MUST expose a versioned gRPC service (`servicebroker.v1.BrokerService`) over HTTP/2, and `ServiceBroker.Net.Client` MUST communicate exclusively via this gRPC transport (`Send`, `SendBatch`, `Publish`, `PublishBatch`, `Request`, `RegisterEndpoint`, `ConsumeStream`) with automatic reconnect and zero `Microsoft.Data.SqlClient` dependency.
- **Priority:** P0
- **Acceptance Criteria:**
  1. `ServiceBroker.Net.Client` and `ServiceBroker.Net.Abstractions` have zero package reference to `Microsoft.Data.SqlClient`.
  2. On startup (and after any reconnect), `Client` calls `RegisterEndpoint` declaring its receive endpoints, consumer URN subscriptions, and retry/DLQ policies, then opens bidirectional `ConsumeStream`(s).
  3. All unary and streaming calls propagate cancellation, deadlines, and W3C trace headers over HTTP/2.
- **Dependencies:** FR-004, FR-010, FR-011
- **Implementation Phase:** Phase 4 (core gRPC RPCs & streaming) & Phase 5 (reconnect resilience)

### FR-046: Broker-Held Transactional `RECEIVE` with Streaming Explicit `ACK`/`NACK` & Delivery Leases
- **Description:** `ServiceBroker.Net.Service` MUST hold each SQL `RECEIVE` transaction (and conversation group lock) open while streaming a message over gRPC to a `Client`, committing only on explicit `ACK`, routing via savepoint to `DialogTimer`/DLQ/Fault on explicit `NACK`, enforcing a configurable `DeliveryLeaseTimeout` (extendable via client heartbeats up to `MaxDeliveryLeaseDuration`), and rolling back immediately on client disconnect or lease expiry.
- **Priority:** P0
- **Acceptance Criteria:**
  1. `Service` never dequeues from SQL Server unless at least one connected `Client` has positive flow-control credit on `ConsumeStream`.
  2. Client `ACK` commits the SQL `RECEIVE` transaction; client `NACK(DelayedRedelivery | DeadLetter | Fault)` rolls back savepoint `sb_msg_i`, executes the target Service Broker action, and commits cleanly (`0` SQL rollbacks).
  3. Abruptly killing a `Client` process or exceeding `DeliveryLeaseTimeout` rolls back the SQL transaction cleanly so the message redelivers without loss (`NFR-001`) and increments `PoisonMessageGuard`.
  4. Long-running legitimate consumers keep leases alive via automatic `Client` heartbeat frames up to `MaxDeliveryLeaseDuration`.
- **Dependencies:** FR-032, FR-045
- **Implementation Phase:** Phase 4 (core ACK/NACK & lease) & Phase 8 (full lease renewal, disconnect & batch rollback)

### FR-047: Atomic Consume-and-Forward & Multi-Message Batch Transactions
- **Description:** Downstream `context.SendAsync`, `context.PublishAsync`, and `context.RespondAsync` calls made inside a `Client` consumer MUST buffer on the active `ConsumeContext` and transmit atomically with the gRPC `ACK` frame so `ServiceBroker.Net.Service` commits the incoming `RECEIVE` and all downstream `SEND`/`PUBLISH`/`RESPOND` operations inside **one single ACID SQL Server transaction**; standalone `SendBatchAsync` and `PublishBatchAsync` MUST similarly commit atomically in a single SQL transaction.
- **Priority:** P0
- **Acceptance Criteria:**
  1. If a consumer calls `context.PublishAsync(evt)` and then throws before completing, the buffered downstream message is discarded and never transmitted to `Service`.
  2. When a consumer succeeds and sends `ACK` carrying downstream commands/events, `Service` executes all downstream `SEND`/`PUBLISH` statements on the exact `RECEIVE` `SqlTransaction`; if any SQL error occurs prior to `COMMIT`, both `RECEIVE` and downstream sends roll back atomically.
  3. `SendBatchAsync` / `PublishBatchAsync` commits all messages in the batch atomically or commits zero messages on failure.
- **Dependencies:** FR-045, FR-046
- **Implementation Phase:** Phase 8

### FR-048: Unauthenticated Pipeline Monitoring & Operations WebUI
- **Description:** `ServiceBroker.Net.Service` MUST host an embedded, unauthenticated browser WebUI to monitor live message pipelines and execute operational actions (DLQ inspect/replay/purge, subscription management, T-SQL script export, gated dialog cleanup), displaying **metadata only by default** with payload inspection strictly opt-in (`NFR-011`, [ADR-012](adr/ADR-012.md)).
- **Priority:** P1
- **Acceptance Criteria:**
  1. Navigating to the `ServiceBroker.Net.Service` HTTP WebUI endpoint renders without login/authentication and displays live pipeline topology (endpoints, subscriptions, queues, DLQs, retry queue, connected gRPC clients, worker counts), queue depths, `is_receive_enabled`, `sys.conversation_endpoints` histogram, `sys.transmission_queue` errors, and health status.
  2. Operators can inspect DLQ metadata, replay selected or batched DLQ messages transactionally back to the source endpoint, purge DLQ messages, remove obsolete subscriptions, and download offline T-SQL provisioning + `--grant-role` scripts.
  3. Raw message payloads (`payload` / `rawBodyBase64`) are hidden/redacted by default unless `ManagementOptions.EnablePayloadInspection = true` is explicitly configured; SQL credentials are never exposed.
- **Dependencies:** FR-038, FR-042, FR-049
- **Implementation Phase:** Phase 11

### FR-049: Service Management & Diagnostics HTTP REST/OpenAPI API
- **Description:** `ServiceBroker.Net.Service` MUST expose a versioned HTTP REST API (`/api/v1/...`, documented via `Microsoft.AspNetCore.OpenApi`) backing the Monitoring WebUI and replacing `ServiceBroker.Net.Cli` (`FR-043`), supporting topology script generation, live validation, catalog inspection, DLQ operations, subscription management, and explicitly gated administrative `cleanup-dialogs`.
- **Priority:** P1
- **Acceptance Criteria:**
  1. `GET /api/v1/topology/script` (with optional `?grantRole=<roleName>`) returns deterministic, credential-free, idempotent T-SQL (`NFR-020`).
  2. `POST /api/v1/topology/validate` executes live `ValidateOnly` audit and reports missing objects or schema mismatches.
  3. `GET /api/v1/diagnostics/overview` returns endpoints, queues, depths, `is_receive_enabled`, `sys.conversation_endpoints` states, `sys.transmission_queue` errors, and connected gRPC client streams.
  4. `GET /api/v1/endpoints/{name}/dlq`, `POST .../dlq/replay`, and `DELETE .../dlq` safely peek, transactionally replay, and purge native DLQ queues.
  5. `GET /api/v1/subscriptions` and `DELETE /api/v1/subscriptions` list and permanently retire obsolete rows in `[sb].[Subscriptions]`.
  6. `POST /api/v1/admin/cleanup-dialogs` executes `END CONVERSATION WITH CLEANUP` **only** when `ManagementOptions.AllowAdministrativeDialogCleanup = true`, `confirmForce = true`, and `olderThanMinutes > 0` are all satisfied.
- **Dependencies:** FR-007, FR-026, FR-038, FR-042
- **Implementation Phase:** Phase 11

### FR-050: `ServiceBroker.Net.TestBench` E2E Orchestration REST API
- **Description:** `ServiceBroker.Net.TestBench` MUST expose an OpenAPI-documented HTTP REST API (`/api/testbench/...`) connected to **both** SQL Server (`Microsoft.Data.SqlClient`) and `ServiceBroker.Net.Service` (`ServiceBroker.Net.Client` + Management API) so automated E2E tests in `ServiceBroker.Net.Tests` can seed test data/messages, attach controllable test consumers, inspect live SQL Service Broker DMVs directly, and trigger deterministic fault injections (`KILL <spid>`, queue disablement, `NEW_BROKER`, broken dialogs).
- **Priority:** P1
- **Acceptance Criteria:**
  1. E2E tests can seed messages (single, batch, partitioned, malformed, expired), register dynamic test consumers with controllable behavior (succeed, fail `N` times, delay, respond, fault), and query captured deliveries via REST.
  2. E2E tests can query direct SQL inside-view endpoints (`sys.conversation_endpoints`, `sys.transmission_queue`, `sys.service_queues`, `[sb].[DialogPool]`, `[sb].[Subscriptions]`, `[sb].[DelayedRetryState]`) correlated with `ServiceBroker.Net.Service` diagnostics.
  3. Destructive SQL fault-injection endpoints enforce test-database safety guards (`NFR-022`).
- **Dependencies:** FR-045, FR-049
- **Implementation Phase:** Phase 11

### FR-051: `ServiceBroker.Net.TestBench` MCP Server (Streamable HTTP for AI Agents)
- **Description:** `ServiceBroker.Net.TestBench` MUST expose a Model Context Protocol (MCP) server over **Streamable HTTP** (`/mcp`, using `ModelContextProtocol.AspNetCore`) allowing AI Agents to connect to the live ServiceBroker.NET environment, inspect message pipelines and SQL Service Broker internals, seed/publish test messages, replay DLQs, and run guarded E2E verification probes.
- **Priority:** P1
- **Acceptance Criteria:**
  1. MCP clients connect to `http://<testbench-host>:<port>/mcp` over Streamable HTTP and discover documented MCP tools covering pipeline overview, SQL DMV inspection, queue/DLQ inspection, test message seeding/publishing, and guarded test-scenario execution.
  2. MCP tools reuse the same underlying TestBench services and safety guards (`NFR-022`) as the REST API (`FR-050`) with zero duplicated business logic.
- **Dependencies:** FR-050
- **Implementation Phase:** Phase 11

### FR-052: Containerized Deployment Stacks (`Service` Stack & `TestBench` Stack)
- **Description:** The repository MUST provide production Linux Dockerfiles and Docker Compose definitions separating:
  1. **Service Stack:** `ServiceBroker.Net.Service` ASP.NET Core Linux container + **optional** bundled SQL Server 2022 Linux container (via Compose profile), while supporting any **external** SQL Server / Azure SQL MI instance via standard configuration (`ConnectionStrings__ServiceBroker`).
  2. **TestBench Stack:** `ServiceBroker.Net.TestBench` ASP.NET Core Linux container (shipping only REST API + Streamable HTTP MCP) attaching to SQL Server and `ServiceBroker.Net.Service` via configurable connection/URL environment variables.
- **Priority:** P0
- **Acceptance Criteria:**
  1. `docker build` succeeds cleanly for both `ServiceBroker.Net.Service` and `ServiceBroker.Net.TestBench` Linux images running as non-root users (`NFR-021`).
  2. Starting the Service Stack with the optional local SQL profile boots MSSQL (with `ENABLE_BROKER`) and `ServiceBroker.Net.Service` to `/health/ready = 200 OK`; starting `ServiceBroker.Net.Service` against an external SQL Server instance works identically without starting a local MSSQL container.
  3. Starting the TestBench Stack connects to both MSSQL and `ServiceBroker.Net.Service` and serves healthy REST OpenAPI + `/mcp` endpoints.
- **Dependencies:** FR-006, FR-042, FR-048, FR-050, FR-051
- **Implementation Phase:** Phase 1 (foundational Dockerfiles/Compose), Phase 11 (full WebUI + TestBench stacks), Phase 12 (production hardening)
