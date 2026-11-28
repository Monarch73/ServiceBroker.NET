# 01 - Functional Requirements

**Document ID:** `SPEC-01`  
**Status:** Draft (Baseline Specification v1.0)  
**Scope:** Complete functional requirements catalog with unique identifiers, priorities, acceptance criteria, dependencies, and implementation phase mappings.

---

## 1. Conventions

- **Requirement IDs:** `FR-001` through `FR-044`. Identifiers are permanent and MUST NOT be reused.
- **Normative Keywords:** `MUST`, `MUST NOT`, `SHOULD`, `MAY` follow RFC 2119.
- **Priority Levels:**
  - **P0 (Critical):** Essential for core messaging correctness and v1.0 viability.
  - **P1 (High):** Essential for production readiness and developer productivity in v1.0.
  - **P2 (Medium):** Important operational or advanced capability scheduled in later v1.0 phases.
- **Phases:** Refer to [12 - Implementation Roadmap](12-roadmap.md) (`Phase 1` through `Phase 12`).

---

## 2. Message Contracts & Serialization

### FR-001: Strongly Typed Message Contracts
- **Description:** The framework MUST support strongly typed .NET message contracts (`class` or `record`) without requiring messages to inherit from a base class or implement a marker interface.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Plain C# `record` and `class` types with public properties or primary constructors can be sent, published, and consumed without implementing framework interfaces.
  2. Messages can optionally be decorated with `[MessageType("urn:message:<namespace>:<name>:v<version>")]` to override default type identifier conventions.
- **Dependencies:** None
- **Implementation Phase:** Phase 3

### FR-002: Stable Logical Message Type Identifiers
- **Description:** The framework MUST identify message types on the wire using stable, CLR-independent logical identifiers (URN format) and MUST NOT emit .NET assembly-qualified type names (`AssemblyQualifiedName`) as wire message type identifiers.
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
  1. Messages serialize to UTF-8 JSON bytes (`varbinary(max)` in Service Broker) using `System.Text.Json` with camelCase property naming by default.
  2. Users can customize `JsonSerializerOptions` via configuration callbacks.
  3. Replacing `IMessageSerializer` via DI routes all envelope/payload serialization through the custom implementation.
- **Dependencies:** FR-001
- **Implementation Phase:** Phase 3

### FR-004: Standardized Message Envelope
- **Description:** The framework MUST wrap all application payloads in a standardized JSON envelope containing `messageId`, `messageType`, `schemaVersion`, `correlationId`, `causationId`, `conversationId`, `sentAt`, `expiresAt`, `sourceService`, `destinationService`, `contentType`, `headers`, and `payload`.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Every message transmitted via `SEND` conforms to the schema defined in [05 - Message Protocol](05-message-protocol.md).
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
  3. Registered `IMessageUpcaster` components can transform a v1 JSON payload to a v2 contract prior to deserialization.
- **Dependencies:** FR-002, FR-003, FR-004
- **Implementation Phase:** Phase 3

---

## 3. Topology Provisioning & Management

### FR-006: Platform Boundary & Service Broker Readiness Verification
- **Description:** The framework MUST verify at startup that the target database engine is within supported platform boundaries (`SERVERPROPERTY('EngineEdition') IN (2, 3, 4, 8)` — SQL Server on Windows/Linux or Azure SQL Managed Instance) and that Service Broker is enabled (`sys.databases.is_broker_enabled = 1`), failing fast with actionable diagnostics otherwise.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Connecting to a database with `is_broker_enabled = 0` throws `ServiceBrokerNotEnabledException` containing the database name and remediation SQL (`ALTER DATABASE [<DatabaseName>] SET ENABLE_BROKER`).
  2. Connecting to an unsupported engine (specifically Azure SQL Database `EngineEdition = 5`, Synapse/Fabric `6`/`11`, or SQL Edge `9`) throws `ServiceBrokerUnsupportedEngineException` explaining that native Service Broker requires SQL Server (Windows/Linux) or Azure SQL Managed Instance.
  3. Connecting to SQL Server Express (`EngineEdition = 4`) succeeds and logs an informational/warning diagnostic noting single-database/dev scope.
- **Dependencies:** None
- **Implementation Phase:** Phase 2

### FR-007: Automatic Idempotent Topology Provisioning
- **Description:** The framework MUST automatically and idempotently provision all required Service Broker objects (schema, message types, contracts, queues, services, DLQ queues/services, and framework metadata tables) when auto-provisioning is enabled.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Running topology provisioning against an empty database creates all configured Service Broker objects cleanly.
  2. Running topology provisioning repeatedly (including concurrently from multiple starting app instances protected by `sp_getapplock`) succeeds with zero errors and no object recreation.
  3. All provisioned objects follow the naming conventions defined in [04 - Service Broker Integration](04-service-broker.md).
- **Dependencies:** FR-006
- **Implementation Phase:** Phase 2

### FR-008: Configurable Provisioning Modes
- **Description:** The framework MUST support three provisioning modes: `AutoCreate` (default for dev), `ValidateOnly` (verify objects exist without executing DDL), and `None` (skip provisioning and validation).
- **Priority:** P1
- **Acceptance Criteria:**
  1. In `ValidateOnly` mode, the runtime principal needs zero DDL permissions (`CREATE QUEUE`, etc.); missing objects raise `TopologyValidationException` listing every missing object.
  2. In `None` mode, no catalog queries or DDL statements execute during startup.
  3. In `AutoCreate` mode, missing objects are created and existing objects are verified.
- **Dependencies:** FR-007
- **Implementation Phase:** Phase 2

### FR-009: Topology Schema Versioning & Migrations
- **Description:** The framework MUST track its internal metadata schema version in `[sb].[SchemaVersions]` and apply idempotent, forward-only upgrades when the framework version advances.
- **Priority:** P1
- **Acceptance Criteria:**
  1. Provisioning records the applied schema version, timestamp, and framework version in `[sb].[SchemaVersions]`.
  2. If the database schema version is newer than the running library supports, startup fails with `IncompatibleSchemaVersionException`.
  3. Forward migrations execute inside a transaction guarded by `sp_getapplock`.
- **Dependencies:** FR-007
- **Implementation Phase:** Phase 2

---

## 4. Core Messaging & Service Broker Transport

### FR-010: Asynchronous Point-to-Point Sending
- **Description:** The framework MUST support sending strongly typed messages asynchronously to a specific named receive endpoint (`ISendEndpoint.Send<T>`).
- **Priority:** P0
- **Acceptance Criteria:**
  1. Calling `SendAsync<T>` serializes the envelope and executes native Service Broker `SEND ON CONVERSATION` targeting the endpoint's Service Broker service.
  2. The sent message arrives in the target endpoint's native Service Broker queue and is retrievable via `RECEIVE`.
  3. Calling `SendAsync` with a non-existent or invalid endpoint name surfaces a clear exception.
- **Dependencies:** FR-001, FR-004, FR-007
- **Implementation Phase:** Phase 3

### FR-011: Native Service Broker Message Receiving
- **Description:** The framework MUST receive messages exclusively via native Service Broker `WAITFOR (RECEIVE TOP (@batchSize) <columns> FROM [<schema>].[q_<endpoint>]), TIMEOUT @timeoutMs` commands against Service Broker queues and MUST NOT poll ordinary SQL tables.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Queue readers execute `WAITFOR (RECEIVE)` with configurable wait timeout (default 5,000 ms).
  2. When a queue is empty, the reader blocks efficiently inside SQL Server until either a message arrives or the timeout elapses, consuming negligible CPU.
  3. Cancellation tokens interrupt active `WAITFOR` waits promptly during shutdown.
- **Dependencies:** FR-007
- **Implementation Phase:** Phase 3

### FR-012: Native Service Broker System Message Handling
- **Description:** The framework MUST automatically recognize and handle Service Broker system message types (`EndDialog`, `Error`, `DialogTimer`) on every queue without passing them to user consumers.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Receiving `http://schemas.microsoft.com/SQL/ServiceBroker/EndDialog` executes `END CONVERSATION @handle` and commits cleanly.
  2. Receiving `http://schemas.microsoft.com/SQL/ServiceBroker/Error` parses the XML error payload (error code and description), logs a structured error, invokes error diagnostics/callbacks, executes `END CONVERSATION @handle`, and commits cleanly.
  3. Receiving `http://schemas.microsoft.com/SQL/ServiceBroker/DialogTimer` dispatches to the internal timer handler (dialog recycling or delayed retry) and never invokes user `IConsumer<T>`.
- **Dependencies:** FR-011
- **Implementation Phase:** Phase 3

### FR-013: Managed Dialog Lifecycle & Pooled Dialog Recycling
- **Description:** The framework MUST manage Service Broker dialog lifetimes using a pool of reusable dialogs per `(InitiatorService, TargetService)` pair with graceful periodic recycling, and MUST NEVER invoke `END CONVERSATION WITH CLEANUP` in runtime paths.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Repeated `SendAsync` calls reuse existing open dialogs from `[sb].[DialogPool]` instead of opening a new dialog per message.
  2. Dialogs exceeding configured `MaxMessagesPerDialog` or `MaxDialogAge` are gracefully rotated: new messages route to a replacement dialog while the retiring dialog executes standard `END CONVERSATION` handshake.
  3. After sending 10,000 messages in integration tests, `sys.conversation_endpoints` does not accumulate leaked `DI` or `CO` endpoints.
  4. Static analysis / code review confirms zero occurrences of `WITH CLEANUP` in runtime assemblies.
- **Dependencies:** FR-010, FR-012
- **Implementation Phase:** Phase 5

### FR-014: Message Context & Header Propagation
- **Description:** The framework MUST allow producers to attach custom headers, `CorrelationId`, `CausationId`, `TimeToLive`, and `PartitionKey` on send/publish, and MUST automatically propagate `CorrelationId` and set `CausationId` when a consumer sends or publishes downstream messages via `ConsumeContext<T>`.
- **Priority:** P1
- **Acceptance Criteria:**
  1. Custom key-value headers set via `SendContext` / `PublishContext` are readable in `ConsumeContext<T>.Headers`.
  2. Sending or publishing a downstream message via `ConsumeContext<T>` automatically inherits the incoming `CorrelationId` (if not explicitly overridden) and sets `CausationId` to the incoming `MessageId`.
- **Dependencies:** FR-004, FR-010
- **Implementation Phase:** Phase 3 (basic headers) & Phase 4 (ConsumeContext propagation)

---

## 5. Consumers, Pipeline & Dependency Injection

### FR-015: Strongly Typed Consumer Programming Model
- **Description:** The framework MUST provide an `IConsumer<TMessage>` interface with `Task ConsumeAsync(ConsumeContext<TMessage> context, CancellationToken cancellationToken = default)` for processing incoming messages.
- **Priority:** P0
- **Acceptance Criteria:**
  1. A class implementing `IConsumer<OrderSubmitted>` receives deserialized `OrderSubmitted` instances wrapped in `ConsumeContext<OrderSubmitted>`.
  2. A single consumer class may implement multiple `IConsumer<T>` interfaces for different message types.
  3. Messages on a queue whose `messageType` has no registered consumer on that endpoint follow the configured unhandled-message policy (`MoveToDeadLetter` by default, or `Discard` / `LogAndDiscard`).
- **Dependencies:** FR-001, FR-004, FR-011
- **Implementation Phase:** Phase 4

### FR-016: Dependency Injection & Scoped Consumer Lifetime
- **Description:** The framework MUST integrate with `Microsoft.Extensions.DependencyInjection` via `services.AddServiceBroker(configure)` and MUST create a new `IServiceScope` per received message (or per message within a received batch) so scoped services (for example, repositories and database contexts) are cleanly isolated and disposed.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Each message execution resolves `IConsumer<T>` and its dependencies from a fresh `AsyncServiceScope`.
  2. `IAsyncDisposable` and `IDisposable` scoped dependencies are deterministically disposed after message processing completes or fails.
  3. `IBus`, `IPublishEndpoint`, `ISendEndpointProvider`, and `IRequestClient<T>` are resolvable from DI with documented lifetimes (see [06 - Public API Specification](06-public-api.md)).
- **Dependencies:** FR-015
- **Implementation Phase:** Phase 4

### FR-017: Consumer Registration & Endpoint Mapping
- **Description:** The framework MUST support both explicit consumer registration (`cfg.AddConsumer<TConsumer>()`) and assembly scanning (`cfg.AddConsumers(assemblies)`), as well as explicit and convention-based receive endpoint configuration (`cfg.ReceiveEndpoint("orders", configure)`).
- **Priority:** P1
- **Acceptance Criteria:**
  1. Explicitly registered consumers bind to configured receive endpoints.
  2. Convention-based endpoint naming (`IEndpointNameFormatter`, default kebab-case) maps consumers to endpoints automatically when `ConfigureEndpoints()` is invoked.
  3. Duplicate or conflicting endpoint/consumer configurations throw a descriptive `ServiceBrokerConfigurationException` at startup.
- **Dependencies:** FR-016
- **Implementation Phase:** Phase 4

### FR-018: Hosted Background Consumption & Graceful Shutdown
- **Description:** The framework MUST run receive endpoint workers via `IHostedService` and MUST support graceful shutdown that stops accepting new `RECEIVE` batches, allows in-flight message transactions to complete within `ShutdownTimeout`, and cleanly cancels idle `WAITFOR` loops.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Stopping the `IHost` cancels idle `WAITFOR` commands within 1 second.
  2. In-flight consumer executions are allowed to finish and commit their SQL transactions up to `ShutdownTimeout` (default 30 seconds).
  3. If a consumer exceeds `ShutdownTimeout`, its `CancellationToken` is signaled and its uncommitted SQL transaction rolls back cleanly so messages remain durably in the queue.
- **Dependencies:** FR-011, FR-016
- **Implementation Phase:** Phase 4

### FR-019: Composable Middleware Pipeline (Filters)
- **Description:** The framework MUST provide an extensible filter/middleware pipeline (`IConsumeFilter`, `ISendFilter`, `IPublishFilter`) allowing users and framework features to intercept message dispatch and consumption.
- **Priority:** P1
- **Acceptance Criteria:**
  1. Multiple registered filters execute in deterministic registration order (FIFO wrapping).
  2. Filters can inspect/modify headers, short-circuit execution, measure timings, or handle exceptions.
  3. Framework features (logging, telemetry, retries) compose cleanly through the same pipeline architecture.
- **Dependencies:** FR-015, FR-016
- **Implementation Phase:** Phase 4

---

## 6. Concurrency, Ordering & Resiliency

### FR-020: Configurable Concurrent Workers per Endpoint
- **Description:** The framework MUST allow configuring the maximum number of concurrent receive workers (`ConcurrencyLimit`) per receive endpoint so multiple messages from distinct conversation groups process in parallel.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Configuring `ConcurrencyLimit = 8` spawns up to 8 independent worker loops with dedicated SQL connections receiving from the endpoint queue.
  2. Integration tests confirm concurrent execution of messages sent across distinct dialogs in the dialog pool.
  3. Setting `ConcurrencyLimit = 1` enforces strict single-worker processing on that instance.
- **Dependencies:** FR-013, FR-018
- **Implementation Phase:** Phase 5

### FR-021: Conversation-Group-Scoped Receive Batching
- **Description:** The framework MUST support configurable `ReceiveBatchSize` (`RECEIVE TOP (@batchSize)`) so a worker can retrieve and process multiple sequential messages from the same locked conversation group within a single SQL round-trip.
- **Priority:** P1
- **Acceptance Criteria:**
  1. When `ReceiveBatchSize > 1`, `RECEIVE TOP (@batchSize)` retrieves up to `N` messages belonging to the locked conversation group in `message_sequence_number` order.
  2. Default `ReceiveBatchSize = 1` prioritizes simple per-message transaction semantics; values `> 1` process each message in order within the batch transaction (using per-message savepoints when enabled in Phase 9).
- **Dependencies:** FR-011, FR-020
- **Implementation Phase:** Phase 5

### FR-022: Ordered Partitioned Delivery via PartitionKey
- **Description:** The framework MUST allow producers to specify a `PartitionKey` on send/publish so that all messages sharing the same `PartitionKey` route to the same dialog (and thus the same Service Broker conversation group), guaranteeing strict FIFO processing order for that key.
- **Priority:** P1
- **Acceptance Criteria:**
  1. Sending 100 messages with `PartitionKey = "order-42"` processes them strictly in sequence (`1..100`), even with `ConcurrencyLimit = 8` and multiple worker instances.
  2. Messages with different partition keys (`"order-42"` vs. `"order-99"`) process concurrently across distinct dialog pool slots.
- **Dependencies:** FR-013, FR-020
- **Implementation Phase:** Phase 5

### FR-023: Multi-Instance Competing Consumers
- **Description:** Multiple deployed application instances connected to the same SQL Server database MUST safely act as competing consumers on the same Service Broker queue without duplicate concurrent processing of the same message or conversation group.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Two or more independent worker hosts consuming from the same queue process 1,000 published messages with every message delivered and committed exactly once under normal operation (no double execution).
  2. Messages belonging to the same conversation group are never processed concurrently by two instances.
- **Dependencies:** FR-013, FR-020
- **Implementation Phase:** Phase 5

### FR-024: Transient Database Outage Recovery
- **Description:** Receive workers and dialog pool managers MUST detect transient SQL Server errors and connection outages, transition to an exponential backoff retry loop (with jitter), and automatically resume processing once SQL Server recovers without requiring an application restart.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Simulated transient SQL Server failures (connection drop, timeout, database restart) do not crash the host process.
  2. Workers back off exponentially (e.g., 500 ms up to 30 s with jitter) and log structured warnings.
  3. Within 5 seconds of SQL Server availability returning (post-backoff), workers resume consuming queued messages cleanly.
- **Dependencies:** FR-018, FR-020
- **Implementation Phase:** Phase 5

---

## 7. Publish/Subscribe

### FR-025: Asynchronous Event Publishing
- **Description:** The framework MUST provide `IPublishEndpoint.PublishAsync<TMessage>(TMessage message, CancellationToken cancellationToken)` to broadcast domain events to all currently subscribed receive endpoints without the publisher knowing subscriber names.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Publishing an event with 3 subscribed endpoints delivers an independent copy of the event to all 3 endpoint queues.
  2. Publishing an event with 0 subscribers succeeds without error (optional warning/metric logged for unsubscribed event).
- **Dependencies:** FR-013, FR-016
- **Implementation Phase:** Phase 6

### FR-026: Durable Subscription Registry
- **Description:** The framework MUST maintain a durable subscription registry in `[sb].[Subscriptions]` mapping logical `MessageType` URNs to subscriber Service Broker service names, automatically upserted on startup when consumers are registered.
- **Priority:** P0
- **Acceptance Criteria:**
  1. Starting an application with `IConsumer<OrderCreated>` on endpoint `billing` registers `(urn:message:orders:order-created:v1 -> //servicebroker.net/services/billing)` in `[sb].[Subscriptions]`.
  2. Multiple application instances hosting the same endpoint perform idempotent upserts without conflict.
  3. Publishers cache subscription lookups with configurable refresh/invalidation (`SubscriptionCacheTtl`, default 30 seconds, plus explicit refresh API).
- **Dependencies:** FR-007, FR-017, FR-025
- **Implementation Phase:** Phase 6

### FR-027: Native Service Broker Multicast SEND Fan-Out
- **Description:** When publishing to multiple subscribers, the framework MUST use SQL Server's native multi-handle `SEND ON CONVERSATION (@h1, @h2, @hN)` syntax so SQL Server stores the payload once and atomically fans out delivery.
- **Priority:** P1
- **Acceptance Criteria:**
  1. Publishing to `K` subscribers (`K > 1`, up to configurable chunk size of 64 handles per batch) executes a single multi-handle `SEND ON CONVERSATION` statement per chunk.
  2. If a cached handle in the multicast set has transitioned to `ER`/`DI`/`DO`, the publisher detects the failure, refreshes the broken handle(s), and retries the multicast `SEND` transparently.
- **Dependencies:** FR-013, FR-025, FR-026
- **Implementation Phase:** Phase 6

### FR-028: Polymorphic Event Dispatch
- **Description:** The framework MUST support publishing a concrete message type whose envelope carries its full logical type hierarchy (`messageTypes` array of base types/interfaces opting in or configured), enabling subscribers listening on an interface or base event to receive derived events.
- **Priority:** P2
- **Acceptance Criteria:**
  1. Publishing `GoldOrderSubmitted : IOrderSubmitted` delivers the message to both a subscriber of `GoldOrderSubmitted` and a subscriber of `IOrderSubmitted` (without duplicating delivery if the same endpoint subscribes to both).
  2. Polymorphic publishing is opt-in or configurable via message topology conventions to avoid unintended coupling to framework interfaces (`IEquatable<T>`, etc.).
- **Dependencies:** FR-002, FR-025, FR-026
- **Implementation Phase:** Phase 6

---

## 8. Request/Response

### FR-029: Strongly Typed Asynchronous Request/Response Client
- **Description:** The framework MUST provide `IRequestClient<TRequest>` supporting `GetResponseAsync<TResponse>(TRequest request, CancellationToken, RequestTimeout?)` for asynchronous RPC-style messaging over Service Broker.
- **Priority:** P1
- **Acceptance Criteria:**
  1. Calling `GetResponseAsync<OrderStatusResponse>(new GetOrderStatus(id))` sends the request and asynchronously returns `Response<OrderStatusResponse>` when the consumer responds.
  2. Exceeding `RequestTimeout` (default 30 seconds) cancels the wait, ends the initiator dialog cleanly, and throws `RequestTimeoutException`.
  3. Triggering `CancellationToken` cancels the pending awaiter and ends the initiator dialog cleanly.
- **Dependencies:** FR-015, FR-020
- **Implementation Phase:** Phase 7

### FR-030: Dedicated Request Dialog & Reply Routing
- **Description:** Each Request/Response invocation MUST open a dedicated Service Broker dialog with `LIFETIME` aligned to the request timeout, originating from the caller instance's dedicated reply service, so the consumer replies via `ConsumeContext<T>.RespondAsync<TResponse>()` on the exact `conversation_handle`.
- **Priority:** P1
- **Acceptance Criteria:**
  1. Multiple application instances issuing concurrent requests always receive their own replies on their own instance reply queue.
  2. Upon sending the response, the responder ends its side of the dialog (`END CONVERSATION`); upon receiving the response (and `EndDialog`), the requester ends its side cleanly.
  3. Stale reply services/queues from previously crashed instances are identifiable and safely swept by an opt-in cleanup routine or CLI command.
- **Dependencies:** FR-012, FR-029
- **Implementation Phase:** Phase 7

### FR-031: Multi-Response Types & Fault Propagation
- **Description:** `IRequestClient<TRequest>` MUST support discriminated multi-response calls (`GetResponseAsync<T1, T2>`) and MUST propagate consumer faults back to the requester as a typed `RequestFaultException` without waiting for timeout.
- **Priority:** P1
- **Acceptance Criteria:**
  1. A consumer responding with either `OrderFound` or `OrderNotFound` resolves `Response<OrderFound, OrderNotFound>` with the matching branch populated.
  2. If the consumer throws an unhandled exception (after retries, if any), the framework sends a structured `Fault` response message on the request dialog so the requester fails fast with `RequestFaultException` containing sanitized fault metadata.
- **Dependencies:** FR-029, FR-030
- **Implementation Phase:** Phase 7

---

## 9. Transaction Integration

### FR-032: Transactional RECEIVE Semantics
- **Description:** Every `RECEIVE` operation MUST execute inside an explicit `SqlTransaction` that commits ONLY after consumer processing (or DLQ/retry transfer) succeeds, and rolls back on unhandled crash or doomed transaction.
- **Priority:** P0
- **Acceptance Criteria:**
  1. If the worker process terminates abruptly mid-consumption, SQL Server rolls back the transaction and the message remains intact in the Service Broker queue for redelivery.
  2. Once `ConsumeAsync` completes without exception and `CommitAsync` succeeds, the message is permanently removed from the queue.
- **Dependencies:** FR-011, FR-015
- **Implementation Phase:** Phase 3 (transport primitive) & Phase 4 (consumer integration)

### FR-033: Application-Managed Transactional SEND & PUBLISH
- **Description:** The framework MUST allow application code to enlist `ISendEndpoint.SendAsync` and `IPublishEndpoint.PublishAsync` directly into an existing application `SqlConnection` and `SqlTransaction` (via `ITransactionalBus` / `SqlTransaction` binding or `DbContext` integration helper).
- **Priority:** P0
- **Acceptance Criteria:**
  1. Inserting a row into an application table and calling `PublishAsync` using the same `SqlTransaction` commits both atomically on `CommitAsync()`.
  2. Calling `RollbackAsync()` on the application transaction rolls back BOTH the table insert and the Service Broker `SEND`, leaving zero messages in any queue.
- **Dependencies:** FR-010, FR-025
- **Implementation Phase:** Phase 8

### FR-034: Consumer Access to Active Receive Transaction
- **Description:** `ConsumeContext<T>` MUST expose the active receive `SqlConnection` and `SqlTransaction` (via `ConsumeContext.Database`) so consumers can perform atomic domain database updates and downstream sends/publishes inside the same transaction that owns the `RECEIVE`.
- **Priority:** P0
- **Acceptance Criteria:**
  1. A consumer updates a business table using `context.Database.Connection` and `context.Database.Transaction` and publishes a follow-up event via `context.PublishAsync`.
  2. On success, the `RECEIVE`, business table update, and follow-up `SEND` commit as a single atomic unit.
  3. On consumer exception, both the business table update and the follow-up `SEND` are rolled back completely.
- **Dependencies:** FR-015, FR-032, FR-033
- **Implementation Phase:** Phase 8

### FR-035: Ambient TransactionScope Compatibility
- **Description:** The framework SHOULD support participating in an active ambient `System.Transactions.TransactionScope` targeting the same SQL Server database without triggering MSDTC escalation when reusing the active connection.
- **Priority:** P2
- **Acceptance Criteria:**
  1. Sending/publishing inside a `TransactionScope` with `TransactionScopeAsyncFlowOption.Enabled` commits or rolls back with the ambient transaction when using a single SQL Server connection.
  2. Documentation explicitly warns about MSDTC escalation if multiple distinct connections are opened within one `TransactionScope`.
- **Dependencies:** FR-033
- **Implementation Phase:** Phase 8

---

## 10. Error Handling, Retries & Poison Messages

### FR-036: Immediate (In-Process) Retry Policies
- **Description:** The framework MUST support configurable immediate retry policies per endpoint or globally (None, Immediate `N`, Interval, Exponential Backoff with Jitter) with exception filtering (`Handle<TException>()`, `Ignore<TException>()`).
- **Priority:** P0
- **Acceptance Criteria:**
  1. A consumer throwing a transient exception twice and succeeding on attempt 3 succeeds without dead-lettering, using a SQL savepoint rollback before each retry attempt so partial DB writes from failed attempts do not leak.
  2. Exceptions matched by `Ignore<TException>()` bypass immediate retries and proceed straight to dead-lettering (or delayed retry if configured).
- **Dependencies:** FR-019, FR-034
- **Implementation Phase:** Phase 9

### FR-037: Delayed Redelivery via Native Conversation Timers
- **Description:** The framework MUST support configurable delayed redelivery intervals (e.g., 5s, 30s, 5m) implemented using native SQL Server Service Broker `BEGIN CONVERSATION TIMER` wakeups (never table polling).
- **Priority:** P1
- **Acceptance Criteria:**
  1. When immediate retries are exhausted and delayed retries remain, the consumer transaction rolls back user changes via savepoint, schedules a native `BEGIN CONVERSATION TIMER` with the next delay, increments the `sb-redelivery-count` header, and commits the original `RECEIVE` (releasing the conversation group lock!).
  2. After the configured delay elapses, SQL Server delivers `DialogTimer` to the retry queue, which atomically re-enqueues the message onto the target endpoint queue and ends the timer dialog cleanly.
  3. Scheduled delayed retries survive application restarts because timers are persisted durably inside SQL Server.
- **Dependencies:** FR-012, FR-034, FR-036
- **Implementation Phase:** Phase 9

### FR-038: Native Service Broker Dead-Letter Queue (DLQ)
- **Description:** Every receive endpoint MUST have a paired native Service Broker Dead-Letter Service and Queue (`q_{endpoint}_dlq`) to which faulted messages (exhausted retries, non-retryable exceptions, deserialization failures, or unhandled message types) are routed transactionally with fault diagnostic headers.
- **Priority:** P0
- **Acceptance Criteria:**
  1. A message whose retries are exhausted is atomically moved to the endpoint's DLQ Service Broker service with headers recording `sb-fault-exception-type`, `sb-fault-message`, `sb-fault-stacktrace` (configurable), `sb-fault-timestamp`, `sb-retry-count`, and `sb-original-endpoint`.
  2. Moving a message to DLQ rolls back the consumer's business savepoint first, commits the DLQ `SEND` + original `RECEIVE`, and allows subsequent messages on the queue to continue processing unimpeded.
  3. Malformed JSON payloads that fail deserialization are routed directly to DLQ without retrying.
- **Dependencies:** FR-007, FR-034, FR-036
- **Implementation Phase:** Phase 9

### FR-039: Poison Message & Queue-Disablement Protection
- **Description:** The framework MUST protect against hard poison messages (crashes or doomed `XACT_STATE() = -1` rollbacks that bypass savepoints) while retaining SQL Server's native `POISON_MESSAGE_HANDLING (STATUS = ON)` safety net, and MUST detect and alert if a queue becomes disabled (`is_receive_enabled = 0`).
- **Priority:** P0
- **Acceptance Criteria:**
  1. If a transaction becomes uncommittable (`XACT_STATE() = -1`, e.g., deadlock or severe SQL error), the framework rolls back the entire transaction cleanly and records/applies retry backoff rather than crashing the worker loop.
  2. Repeated unrecoverable failures on the same `message_sequence_number` / `conversation_handle` trigger quarantine to DLQ before hitting SQL Server's 5-rollback queue shutdown threshold whenever the process remains alive.
  3. If SQL Server disables a queue (`is_receive_enabled = 0`), the worker detects SQL error `9617` (or catalog check), logs a Critical event, emits a metric, and transitions the health check to `Unhealthy`.
- **Dependencies:** FR-032, FR-038
- **Implementation Phase:** Phase 9

---

## 11. Observability, Health Checks & Operations

### FR-040: OpenTelemetry Tracing & Metrics
- **Description:** The framework MUST instrument send, publish, receive, consume, retry, and dead-letter operations using `System.Diagnostics.ActivitySource` (`ServiceBroker.Net`) following OpenTelemetry Messaging Semantic Conventions (propagating W3C `traceparent`/`tracestate` in envelope headers) and `System.Diagnostics.Metrics.Meter` (`ServiceBroker.Net`).
- **Priority:** P1
- **Acceptance Criteria:**
  1. Producer `Activity` (kind `Producer`) injects `traceparent`/`tracestate` into envelope headers.
  2. Consumer `Activity` (kind `Consumer`) extracts parent context and creates a linked/child span covering message processing.
  3. Counters and histograms are emitted for sent, published, received, consumed, retried, dead-lettered messages, processing duration, and active workers.
- **Dependencies:** FR-014, FR-019, FR-038
- **Implementation Phase:** Phase 10

### FR-041: Structured Logging & Sensitive Data Redaction
- **Description:** The framework MUST emit structured logs via `Microsoft.Extensions.Logging` using compile-time `[LoggerMessage]` definitions and MUST NOT log raw message payloads or SQL connection string credentials by default.
- **Priority:** P1
- **Acceptance Criteria:**
  1. All lifecycle events (startup, provisioning, dialog rotation, retries, dead-lettering, queue disablement, shutdown) produce structured logs with `Endpoint`, `MessageId`, `MessageType`, `CorrelationId`, and `ConversationHandle`.
  2. Message payload bodies are never logged unless explicitly enabled via a debug diagnostic option.
- **Dependencies:** FR-018, FR-038
- **Implementation Phase:** Phase 10

### FR-042: Health Checks Integration
- **Description:** The framework MUST provide `IHealthCheck` registration (`AddServiceBrokerHealthCheck()`) reporting database connectivity, Service Broker enabled status, receive queue enabled status (`is_receive_enabled`), active worker liveness, and configurable thresholds for `sys.transmission_queue` backlog or DLQ depth.
- **Priority:** P1
- **Acceptance Criteria:**
  1. Health check returns `Healthy` when DB is reachable, broker is enabled, all configured queues are enabled, and workers are active.
  2. Health check returns `Unhealthy` when a receive queue is disabled (`is_receive_enabled = 0`), Service Broker is disabled, or all workers for an endpoint have faulted.
  3. Health check returns `Degraded` when `sys.transmission_queue` contains messages with non-empty `transmission_status` errors or exceeds configured warning thresholds.
- **Dependencies:** FR-006, FR-039
- **Implementation Phase:** Phase 10

### FR-043: Operational CLI Tool (`servicebroker-cli`)
- **Description:** The framework MUST provide a .NET CLI tool (`ServiceBroker.Net.Cli`) for operational and DBA workflows: generating idempotent T-SQL provisioning scripts, validating live topology, inspecting queue/DLQ depth and `sys.transmission_queue` errors, replaying DLQ messages back to their original endpoint, and performing explicit administrative `END CONVERSATION WITH CLEANUP` on orphaned dialogs.
- **Priority:** P2
- **Acceptance Criteria:**
  1. `servicebroker-cli script` outputs deterministic, idempotent T-SQL scripts executable by DBAs without running the application.
  2. `servicebroker-cli inspect` displays queues, message counts, `is_receive_enabled`, `sys.conversation_endpoints` state breakdown, and `sys.transmission_queue` errors.
  3. `servicebroker-cli dlq peek` / `dlq replay` safely inspects and replays messages from a native DLQ queue back to the source service inside a transaction.
  4. `servicebroker-cli cleanup-dialogs --force --older-than <duration>` requires explicit confirmation flags and documents its administrative nature.
- **Dependencies:** FR-007, FR-026, FR-038
- **Implementation Phase:** Phase 11

### FR-044: Message Expiration (TTL) & Cross-Database / Encryption Hooks
- **Description:** The framework MUST support optional per-message `TimeToLive` (skipping expired messages upon receive according to policy) and configuration hooks for Service Broker dialog `ENCRYPTION = ON | OFF`, `TO SERVICE '<targetService>', '<brokerInstanceGuid>'`, and custom `WITH RELATED_CONVERSATION_GROUP`.
- **Priority:** P2
- **Acceptance Criteria:**
  1. A message whose `expiresAt` UTC timestamp has passed before consumption is skipped (routed to DLQ or discarded per endpoint `ExpiredMessagePolicy`) without invoking `IConsumer<T>`.
  2. Endpoint routing options allow specifying a remote `BrokerInstanceGuid` and `EnableDialogEncryption = true` for cross-database / cross-instance Service Broker topologies.
- **Dependencies:** FR-004, FR-013, FR-038
- **Implementation Phase:** Phase 12
