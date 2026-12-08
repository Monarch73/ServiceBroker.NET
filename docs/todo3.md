
  Minor (17)

  Toolchain, Proto, Abstractions & Client (7)

  1. Graceful shutdown race on late deliveries after half-close: src/ServiceBroker.Net.Client/Runtime/ServiceBrokerClientHostedService.cs:127-142,
  src/ServiceBroker.Net.Client/Runtime/ServiceBrokerClientHostedService.cs:359-371 — A DeliveredMessage arriving after SafeCompleteRequestsAsync still runs
  IConsumer<T> before failing SendSettlementAsync. Guard with a per-session requestsClosing flag.
  2. Missing fail-fast ServiceBrokerClientOptions validation: src/ServiceBroker.Net.Client/Configuration/ClientConfiguratorContracts.cs:336-360 — Validate
  ServiceAddress is absolute http/https, ReconnectMinDelay > TimeSpan.Zero, ReconnectMaxDelay >= ReconnectMinDelay, and MaxBatchPayloadBytes >=
  MaxMessageSizeBytes.
  3. Unvalidated MessageTypes entries and SchemaVersion in ValidateEnvelope:
  src/ServiceBroker.Net.Abstractions/Protocol/SystemTextJsonMessageSerializer.cs:280-352 — Validate every URN in envelope.MessageTypes (with count bound) and
  enforce SchemaVersion >= 1.
  4. Phantom Producer Activity spans on empty batches & object registration: src/ServiceBroker.Net.Client/Runtime/ClientBus.cs:73-78,
  src/ServiceBroker.Net.Client/Runtime/ClientBus.cs:236-241 — Defer starting the batch Activity and type registration until at least one message is enumerated.
  5. Stale tracestate header retention in InjectTraceContext: src/ServiceBroker.Net.Abstractions/Diagnostics/ServiceBrokerDiagnostics.cs:228-243 — Remove
  ServiceBrokerHeaders.TraceState when source.TraceStateString is null or empty.
  6. Narrowing TimeSpan durations to int in [LoggerMessage]: src/ServiceBroker.Net.Client/Runtime/MessageDispatcher.cs:257,
  src/ServiceBroker.Net.Client/Runtime/MessageDispatcher.cs:420, src/ServiceBroker.Net.Client/Runtime/ServiceBrokerClientHostedService.cs:79,
  src/ServiceBroker.Net.Client/Runtime/ServiceBrokerClientHostedService.cs:284 — Use long parameters to prevent overflow on large delays.
  7. Tag-casing doc drift & CRLF in non-.cs root/config/proto/deploy files: .github/workflows/publish-nuget.yml:5-6 vs docs/nuget-publishing-spec.md:236; plus
  CRLF line endings in global.json, Directory.Build.props, Directory.Packages.props, .gitattributes, deploy/docker-compose.service.yml,
  deploy/docker-compose.testbench.yml, and protos/servicebroker/v1/broker.proto.

  Service (5)

  8. ReplayDeadLettersAsync caps maxScan to clampedMax * 4: src/ServiceBroker.Net.Service/Management/ServiceBrokerManagementService.cs:356,
  src/ServiceBroker.Net.Service/Management/ServiceBrokerManagementService.cs:384-387 — When MaxCount = 1, scanning stops at 4 messages, missing targeted
  MessageIds deeper in the DLQ. Decouple scan budget from small clampedMax.
  9. BuildRequestFaultEnvelopeBytes omits secret redaction and 2,048-char truncation on FaultMessage:
  src/ServiceBroker.Net.Service/Broker/EndpointReceiveCoordinator.cs:949-991 — Scrub via SensitiveDataRedactor.ScrubSecrets and truncate to 2,048 chars
  (messages > 4,096 chars currently fail ValidateEnvelope and trigger rollback).
  10. TopologyProvisioner.ValidateOnlyAsync does not detect offline NEW_BROKER restores: src/ServiceBroker.Net.Service/Topology/TopologyProvisioner.cs:144-271,
  src/ServiceBroker.Net.Service/Broker/BrokerEngine.cs:116-117 — Compare [sb].[SchemaVersions].[ServiceBrokerGuid] against sys.databases.service_broker_guid
  and proactively purge stale dialog/retry state in ValidateOnly mode.
  11. Non-volatile BrokerEngine._currentModel and CreditWindow over-release race on lease expiry: src/ServiceBroker.Net.Service/Broker/BrokerEngine.cs:28,
  src/ServiceBroker.Net.Service/Broker/EndpointReceiveCoordinator.cs:772-775, src/ServiceBroker.Net.Service/Broker/EndpointReceiveCoordinator.cs:1162-1203 —
  Mark _currentModel volatile and track reclaimed-on-expiry permits separately so late GrantCredits from expired deliveries cannot over-release permits.
  12. Block-scoped dual namespaces in ServiceBrokerHealthCheck.cs & lazy EnablePayloadInspection startup warning:
  src/ServiceBroker.Net.Service/Health/ServiceBrokerHealthCheck.cs:14, src/ServiceBroker.Net.Service/Health/ServiceBrokerHealthCheck.cs:282,
  src/ServiceBroker.Net.Service/Management/ServiceBrokerManagementService.cs:88-91 — Split into two file-scoped namespace files and emit the
  EnablePayloadInspection warning eagerly at startup.

  TestBench & Tests (5)

  13. TestBenchOptions startup validation allows non-HTTP(S) URI schemes and unvalidated SchemaName: src/ServiceBroker.Net.TestBench/Program.cs:9-17 — Require
  http/https schemes and validate SchemaName against TestBenchSafetyGuard.ValidateSqlIdentifier.
  14. TestBenchSafetyGuard.EscapeBracket lacks null/whitespace/\0/length guards: src/ServiceBroker.Net.TestBench/Services/TestBenchSafetyGuard.cs:97 — Mirror
  SqlIdentifierValidator.EscapeBracketIdentifier checks.
  15. TestBenchClientOrchestrator dynamic host overhead, untrimmed endpoint lookups, and unbounded capture buffers:
  src/ServiceBroker.Net.TestBench/Services/TestBenchClientOrchestrator.cs:260, src/ServiceBroker.Net.TestBench/Services/TestBenchClientOrchestrator.cs:317-347,
  src/ServiceBroker.Net.TestBench/Services/TestBenchClientOrchestrator.cs:452-453 — Use Host.CreateEmptyApplicationBuilder(null), .Trim() endpoint names
  consistently, and bound _captured/_perMessageFailureCount.
  16. Phase11ContainerizedE2ETests container/image disposal gaps and cross-test consumer accumulation:
  src/ServiceBroker.Net.Tests/E2E/Phase11ContainerizedE2ETests.cs:45-154 — Dispose images/containers/network in individual try/finally blocks, reset static
  fields, and delete dynamic consumers in test finally blocks.
  17. Minor test hygiene (private-field reflection, undisposed fakes/servers on failure, duplicate UT-10 checks):
  src/ServiceBroker.Net.Tests/Unit/ServiceEngineMajorUnitTests.cs:61-73, src/ServiceBroker.Net.Tests/Unit/Phase10ObservabilityUnitTests.cs:335,
  src/ServiceBroker.Net.Tests/Unit/ClientAndProtocolMajorUnitTests.cs:744-750,
  src/ServiceBroker.Net.Tests/Integration/Phase7RequestResponseIntegrationTests.cs:40-83,
  src/ServiceBroker.Net.Tests/Integration/Phase10ObservabilityIntegrationTests.cs:208-237,
  src/ServiceBroker.Net.Tests/Unit/Phase11ManagementAndTestBenchUnitTests.cs:41-71.

 Consolidated Clean Code & Clean Architecture Review
  • Overall Verdict: CHANGES_REQUESTED
  • Scope: src/ServiceBroker.Net.Service and src/ServiceBroker.Net.Client (reviewed independently by read-only dotnet-clean-reviewer subagents calibrated
  against docs/spec/03-architecture.md)
  • High-Level Assessment: Outer project-level dependency boundaries are clean—both ServiceBroker.Net.Service and ServiceBroker.Net.Client depend strictly on
  ServiceBroker.Net.Abstractions with no cross-leakage. Internally, however, both projects have significant SRP erosion (God classes and multi-hundred-line
  orchestrators), DIP/LSP violations against concrete types, and duplicated core pipelines that have already started to drift in behavior.
  ──────
  1. src/ServiceBroker.Net.Service
  • Verdict: CHANGES_REQUESTED
  • Summary: Solution-level project boundaries match docs/spec/03-architecture.md cleanly. Internally, layering and SRP break down: EndpointReceiveCoordinator
  (1,365 lines) couples Broker/ directly to Grpc.Core and Protobuf frames inside a 595-line loop, ServiceBrokerManagementService (997 lines) aggregates five
  unrelated operational domains with 10 dependencies, BrokerEngine acts as a Service Locator without the spec-mandated IDialogPool abstraction, and raw ADO.
  NET SQL/DDL plus core rules are duplicated across Broker/, Grpc/, Health/, and Management/.
  Blocker
  None.
  Major
  1. God class & gRPC/Broker boundary violation in EndpointReceiveCoordinator
      • Location: src/ServiceBroker.Net.Service/Broker/EndpointReceiveCoordinator.cs:4-5 (also L141-L353, L355-L949, L1152-L1364)
      • Category: Architecture | SOLID | Complexity
      • Issue: Breaks the internal boundary between Grpc/ and Broker/ by importing Grpc.Core, Google.Protobuf, and ServiceBroker.Net.Protocol.V1, directly
      reading/writing Protobuf frames, and throwing RpcException (L154) while src/ServiceBroker.Net.Service/Grpc/BrokerGrpcService.cs:281-296 is a one-line
      pass-through. RunReceiveWorkerLoopAsync spans 595 lines with up to 8 nesting levels and mixes worker throttling, SQL transactions, WAITFOR (RECEIVE),
      system-message handling, poison quarantine, savepoints, OTel activities, Protobuf serialization, lease tracking, ACK/NACK routing, disabled-queue state,
      and outage backoff—plus four non-trivial nested types.
      • Refactoring: Define transport-agnostic consume-session abstractions and domain settlement models in Broker/ (IConsumeDeliverySession, DeliveryMessage,
      DeliverySettlement) and move Grpc.Core/Protobuf framing into a Grpc/ adapter (GrpcConsumeStreamSession). Extract CreditWindow, PendingDelivery, and a
      cohesive MessageSettlementProcessor into separate files, decomposing RunReceiveWorkerLoopAsync into small, shallow methods.
  2. God service & hidden read-query side effects in ServiceBrokerManagementService
      • Location: src/ServiceBroker.Net.Service/Management/ServiceBrokerManagementService.cs:24-82 (also L158-L274, L281-L517, L549-L651, L799-L982) and
      src/ServiceBroker.Net.Service/Health/ServiceBrokerHealthCheck.cs:106
      • Category: SOLID | Architecture
      • Issue: 997-line service taking 10 constructor dependencies and mixing five concerns: DMV/catalog diagnostics, topology script export/validation, DLQ
      peek/replay/purge (plus header redaction), subscription management, and WITH CLEANUP dialog termination. It triggers a logging side effect in its
      constructor (L78-L81) and mutates _receiveCoordinator state (ClearQueueDisabled, L196) inside a read-only GetOverviewAsync query (the same hidden
      mutation occurs in ServiceBrokerHealthCheck L106).
      • Refactoring: Split into focused feature services (PipelineDiagnosticsService, DeadLetterManagementService, TopologyManagementService,
      DialogMaintenanceService). Move the EnablePayloadInspection warning to startup validation and remove state mutations from read-only diagnostics/health
      queries.
  3. Missing IDialogPool abstraction & BrokerEngine used as a Service Locator
      • Location: src/ServiceBroker.Net.Service/Broker/BrokerEngine.cs:22-93 & src/ServiceBroker.Net.Service/ServiceBrokerServiceExtensions.cs:69-108
      • Category: Architecture | SOLID
      • Issue: docs/spec/03-architecture.md §5 prescribes an IDialogPool abstraction, which is missing—consumers couple directly to concrete DialogPoolManager
      (BrokerEngine, MulticastPublishEndpoint, DeadLetterRouter). BrokerEngine also publicly exposes its internal collaborators (Options, ConnectionFactory,
      Transport, DialogPool, Subscriptions, MulticastPublish) and is used as a Service Locator by BrokerGrpcService, ReplyEndpointManager, DelayedRetryWorker,
      InitiatorBusCleanerWorker, EndpointReceiveCoordinator, ServiceBrokerHealthCheck, and ServiceBrokerManagementService. Combined with sealed concrete
      singletons without interfaces, consumers cannot be unit-tested in isolation.
      • Refactoring: Introduce IDialogPool and focused cross-layer interfaces (ITopologyStateProvider, ISubscriptionRegistry, IRequestCoordinator). Remove
      Service-Locator pass-through properties from BrokerEngine and inject dependencies directly via constructors.
  4. Leaky IServiceBrokerTransport & raw SQL/DDL scattered across Broker/
      • Location: src/ServiceBroker.Net.Service/Transport/IServiceBrokerTransport.cs:1-82, src/ServiceBroker.Net.Service/Broker/DialogPoolManager.cs:295-381,
      src/ServiceBroker.Net.Service/Broker/ReplyEndpointManager.cs:354-426, src/ServiceBroker.Net.Service/Broker/DelayedRetryScheduler.cs:106-124,
      src/ServiceBroker.Net.Service/Broker/DelayedRetryWorker.cs:186-203, src/ServiceBroker.Net.Service/Broker/SubscriptionRegistry.cs:88-113,
      src/ServiceBroker.Net.Service/Broker/MulticastPublishEndpoint.cs:206-224
      • Category: Architecture | SOLID
      • Issue: Every IServiceBrokerTransport method requires sealed Microsoft.Data.SqlClient.SqlConnection and SqlTransaction parameters. Six Broker/ classes
      bypass Transport/ to execute raw SqlCommand queries, repeat new TransactionScope(TransactionScopeOption.Suppress, ...) nine times, and
      ReplyEndpointManager (L372-L419) embeds raw CREATE/DROP QUEUE/SERVICE DDL outside Topology/.
      • Refactoring: Encapsulate table-level persistence behind focused stores (IDialogPoolStore, ISubscriptionStore, IDelayedRetryStore,
      IDynamicReplyTopologyStore) with a shared autonomous-transaction helper, and wrap SqlConnection/SqlTransaction/savepoints behind an internal
      IBrokerTransactionContext.
  5. Heavy duplication of core domain & infrastructure logic (with behavioral drift)
      • Location: src/ServiceBroker.Net.Service/Broker/EndpointReceiveCoordinator.cs:976-1018 vs
      src/ServiceBroker.Net.Service/Grpc/BrokerGrpcService.cs:313-357; src/ServiceBroker.Net.Service/Broker/DelayedRetryWorker.cs:63-172,
      src/ServiceBroker.Net.Service/Broker/InitiatorBusCleanerWorker.cs:57-153, src/ServiceBroker.Net.Service/Broker/ReplyEndpointManager.cs:428-602;
      src/ServiceBroker.Net.Service/Health/ServiceBrokerHealthCheck.cs:200-291 vs
      src/ServiceBroker.Net.Service/Management/ServiceBrokerManagementService.cs:799-982; src/ServiceBroker.Net.Service/Broker/DeadLetterRouter.cs:42-43
      (L156-L281); src/ServiceBroker.Net.Service/Broker/BrokerEngine.cs:203 (L251-L275, L355-L435)
      • Category: CleanCode | SOLID
      • Issue:
          • BuildRequestFaultEnvelopeBytes is duplicated and has drifted: EndpointReceiveCoordinator omits secret scrubbing and the 2,048-character message
          truncation performed in BrokerGrpcService.
          • Three background SQL receive workers duplicate ~80 lines of connection/transaction/outage/pool-clear/backoff loop scaffolding.
          • ServiceBrokerHealthCheck and ServiceBrokerManagementService duplicate sys.* DMV queries and permission-fallback handling.
          • Queue/service naming conventions owned by TopologyModel are manually reconstructed across BrokerEngine, ServiceBrokerHealthCheck,
          ServiceBrokerManagementService, and ReplyEndpointManager.
          • DeadLetterRouter duplicates pooled-dialog send-and-recover flow and retains a dead fallback dialog cache (_dlqHandles/GetOrCreateDlqDialogAsync)
          unused in production; BrokerEngine.SendBatchAsync and PublishBatchAsync duplicate transaction/rollback scaffolding.
      • Refactoring: Extract RequestFaultEnvelopeFactory, a shared SqlQueueReceiveLoop/SqlQueueWorkerBase, a SqlBrokerCatalogReader, canonical naming factory
      methods on TopologyModel, and a shared pooled-dialog send-with-recovery helper while requiring IDialogPool in DeadLetterRouter and deleting its dead
      fallback path.
  Minor

  1. Fragmented/misleading configuration validation — src/ServiceBroker.Net.Service/Configuration/SqlServerTransportOptionsValidator.cs:9-48,
  src/ServiceBroker.Net.Service/Infrastructure/ConnectionPoolGuard.cs:25-104, src/ServiceBroker.Net.Service/Broker/BrokerEngine.cs:113,
  src/ServiceBroker.Net.Service/ServiceBrokerServiceExtensions.cs:34-45 (SOLID | CleanCode): ConnectionPoolGuard validates unrelated messaging options and
  runs twice; several options go unvalidated while ManagementOptions calls a no-op .ValidateOnStart().
  2. Startup wiring duplication & port-isolation middleware ordering — src/ServiceBroker.Net.Service/Program.cs:14-105 &
  src/ServiceBroker.Net.Service/ServiceBrokerServiceExtensions.cs:121-153 (CleanCode | Architecture): Duplicated Kestrel dual-port setup and repeated
  sqlConnection checks; UseServiceBrokerPortIsolation runs before UseRouting(), so context.GetEndpoint() is always null and isolation relies solely on the
  hardcoded path prefix.
  3. Repeated exception handling & inconsistent HTTP error payloads — src/ServiceBroker.Net.Service/Management/ManagementApiEndpoints.cs:24-270 (CleanCode |
  Complexity): Nine endpoints repeat identical try/catch blocks and mix RFC 7807 ProblemDetails with ad-hoc anonymous JSON objects. Replace with a single
  IEndpointFilter on the /api/v1 group.
  4. 506-line inline HTML/CSS/JS string & duplicated enum ordinals — src/ServiceBroker.Net.Service/WebUi/MonitoringWebUiEndpoints.cs:41-546 (CleanCode |
  Architecture): Move SPA assets to an <EmbeddedResource> file and serialize DeadLetterReason as strings so the UI does not duplicate enum ordinals.
  5. Colliding LoggerMessage EventIds & magic literals — src/ServiceBroker.Net.Service/Broker/DialogPoolManager.cs:551,
  src/ServiceBroker.Net.Service/Broker/DelayedRetryWorker.cs:229-235, src/ServiceBroker.Net.Service/Broker/InitiatorBusCleanerWorker.cs:157-163,
  src/ServiceBroker.Net.Service/Broker/ReplyEndpointManager.cs:669-675, src/ServiceBroker.Net.Service/Broker/EndpointReceiveCoordinator.cs:1111-1118,
  src/ServiceBroker.Net.Service/Topology/TopologyProvisioner.cs:17, src/ServiceBroker.Net.Service/Topology/TopologyScriptGenerator.cs:65,
  src/ServiceBroker.Net.Service/Management/ServiceBrokerManagementService.cs:599 (CleanCode | Naming): EventId = 4001 collides across five events and 4002
  across four; "2.0.0" version literals, raw SQL error numbers (208, 229, 297, 300, -8494), and lifetime magic numbers (50, -2147483647) should be centralized
  constants.
  ──────
  2. src/ServiceBroker.Net.Client
  • Verdict: CHANGES_REQUESTED
  • Summary: Outer project-level Clean Architecture is solid: ServiceBroker.Net.Client depends strictly on ServiceBroker.Net.Abstractions, keeps generated
  Protobuf/gRPC types internal, and isolates gRPC/Protobuf behind IBrokerGrpcTransport. Internally, cohesion and SOLID break down across large multi-
  responsibility orchestrators (ServiceBrokerClientHostedService, GrpcBrokerTransport, MessageDispatcher, ServiceBrokerClientConfigurator), DIP/LSP violations
  (ServiceBrokerClientHealthCheck and ScopedPublishEndpoint/ScopedSendEndpointProvider), and duplicated outgoing-pipeline and polymorphic-deserialization
  logic.
  Blocker
  None.
  Major
  1. 790-line God class in ServiceBrokerClientHostedService
      • Location: src/ServiceBroker.Net.Client/Runtime/ServiceBrokerClientHostedService.cs:16-790 (notably L267-L419, L463-L544, L546-L610)
      • Category: SOLID | Complexity
      • Issue: Combines five responsibilities (IHostedService lifecycle, per-endpoint stream supervision & reconnect backoff, per-delivery
      execution/settlement/metrics/credits, adaptive lease heartbeating, and health-check state reporting) plus two nested mutable state classes.
      docs/spec/03-architecture.md §2.2 & §4 already anticipate separating the consume stream worker from the hosted service.
      • Refactoring: Extract ConsumeStreamWorker (per-endpoint supervision/reconnect/draining) and DeliveryExecutionCoordinator / DeliveryLeaseHeartbeater,
      reducing ServiceBrokerClientHostedService to thin multi-endpoint lifecycle orchestration.
  2. Monolithic MessageDispatcher.DispatchAsync & 4-parameter outgoing buffer clump
      • Location: src/ServiceBroker.Net.Client/Runtime/MessageDispatcher.cs:23-35 (L68-L409) &
      src/ServiceBroker.Net.Client/Runtime/ClientConsumeContextOfT.cs:30-44 (L240-L282)
      • Category: SOLID | Complexity
      • Issue: DispatchAsync (282 lines) mixes deserialization/upcasting, TTL & unhandled-message policies, per-attempt DI scopes, Tier 1 immediate retries,
      and Tier 2/4/RequestFault NACK classification. Atomic outgoing state (bufferedSends, bufferedPublishes, responseSlot, bufferLock) is threaded as a 4-
      parameter primitive clump across 11–14 parameter signatures with duplicated .Clear() blocks.
      • Refactoring: Decompose DispatchAsync into cohesive helpers (TryDeserializeEnvelope, EvaluateExpiredMessage, EvaluateUnhandledMessage,
      ExecuteAttemptWithRetriesAsync, DeliveryFailureSettlementFactory) and encapsulate the 4 buffer primitives and limit enforcement in an internal
      AtomicOutgoingBuffer class.
  3. DIP/ISP violation in ServiceBrokerClientHealthCheck
      • Location: src/ServiceBroker.Net.Client/Health/ServiceBrokerClientHealthCheck.cs:12-48,
      src/ServiceBroker.Net.Client/Health/ServiceBrokerClientHealthCheckBuilderExtensions.cs:32-39,
      src/ServiceBroker.Net.Client/ServiceBrokerClientServiceCollectionExtensions.cs:95-96
      • Category: Architecture | SOLID
      • Issue: Depends directly on concrete 790-line ServiceBrokerClientHostedService solely to call GetEndpointStates(), forcing DI registration of the
      concrete hosted service as a singleton and coupling Health/ to the background worker.
      • Refactoring: Extract a narrow internal IEndpointStreamStateProvider interface (backed by ServiceBrokerClientHostedService or an
      EndpointStreamStateTracker) and inject it into ServiceBrokerClientHealthCheck.
  4. LSP/DIP violation via IBus downcasting in scoped wrappers
      • Location: src/ServiceBroker.Net.Client/Runtime/ScopedPublishEndpoint.cs:10-52, src/ServiceBroker.Net.Client/Runtime/ScopedSendEndpointProvider.cs:9-25,
      src/ServiceBroker.Net.Client/Runtime/ClientBus.cs:46-88
      • Category: SOLID | Architecture
      • Issue: Both scoped wrappers inject IBus and downcast (bus is ClientBus clientBus) across four methods to reach internal scope-preserving
      backdoors—decorating or replacing IBus silently breaks ambient DI scope propagation for outgoing filters.
      • Refactoring: Extract an internal IScopedClientDispatcher / OutgoingMessageDispatcher accepting an optional active IServiceProvider scope, and have
      ClientBus, ScopedPublishEndpoint, and ScopedSendEndpointProvider delegate to it without downcasting.
  5. Duplicated outgoing message pipeline & polymorphic payload deserialization (with drift)
      • Location: src/ServiceBroker.Net.Client/Runtime/ClientBus.cs:104-180 (L197-L248, L271-L392),
      src/ServiceBroker.Net.Client/Runtime/ClientConsumeContextOfT.cs:117-172 (L307-L362), src/ServiceBroker.Net.Client/Runtime/ClientRequestClient.cs:149-193
      (L229-L243), src/ServiceBroker.Net.Client/Runtime/MessageDispatcher.cs:366-376
      • Category: CleanCode | SOLID
      • Issue: Single/batch filter execution, OTel produce activity setup, EnvelopeFactory.Create, serialization, body-size tagging, and batch-limit
      validation are duplicated across seven call sites and have drifted (ClientConsumeContext/BufferedSendEndpoint omit RecordException on produce
      activities). Polymorphic concrete-type payload deserialization is duplicated verbatim between ClientRequestClient and MessageDispatcher.
      • Refactoring: Extract an internal OutgoingMessagePipeline helper and a shared PolymorphicPayloadDeserializer.
  6. Multi-responsibility GrpcBrokerTransport (622 lines) & repeated RPC exception boilerplate
      • Location: src/ServiceBroker.Net.Client/Transport/GrpcBrokerTransport.cs:16-622 (notably L70-L217 & L363-L621)
      • Category: SOLID | CleanCode
      • Issue: Combines gRPC channel/HTTP2 configuration, unary RPC calls, W3C trace metadata injection, Protobuf ↔ DTO mapping, and a 259-line nested
      GrpcBrokerConsumeStream. All six unary RPC methods repeat identical RpcException translation blocks.
      • Refactoring: Move GrpcBrokerConsumeStream into its own file under Transport/, extract Protobuf conversions into BrokerProtoMapper, and consolidate
      unary RPC error translation into an ExecuteUnaryRpcAsync helper.
  7. Bloated, mutating ServiceBrokerClientConfigurator.BuildSnapshot
      • Location: src/ServiceBroker.Net.Client/Configuration/ServiceBrokerClientConfigurator.cs:10-414 (notably L196-L325 & L357-L413)
      • Category: SOLID | Complexity
      • Issue: Mixes fluent registration, options/endpoint validation, convention materialization, reflection scanning, MessageTypeRegistry population, and a
      57-line nested ReceiveEndpointConfiguratorImpl. BuildSnapshot (130 lines) mutates _endpoints in-place (L256-L262), making snapshot generation non-
      idempotent.
      • Refactoring: Promote ReceiveEndpointConfigurator to its own file, extract ValidateOptions/ValidateEndpoint (or a ClientConfigurationValidator), and
      make BuildSnapshot pure/non-mutating.


  Minor

  1. GrpcChannelOptions leakage in public options — src/ServiceBroker.Net.Client/Configuration/ServiceBrokerClientOptions.cs:1-53 (Architecture): Exposes
  Grpc.Net.Client.GrpcChannelOptions directly on the public options class; prefer transport-agnostic HTTP/TLS hooks or a transport-specific extension method.
  2. Flat 13-param DeliverySettlementRequest & inverted default-interface shims — src/ServiceBroker.Net.Client/Transport/DeliverySettlementRequest.cs:8-21,
  src/ServiceBroker.Net.Client/Transport/IBrokerConsumeStream.cs:8-17, src/ServiceBroker.Net.Client/Transport/IBrokerGrpcTransport.cs:1-27 (CleanCode |
  SOLID): Add typed static factories (or split ACK/NACK types), consolidate to one canonical method per operation, and pass a narrow endpoint descriptor to
  Transport/.
  3. Pass-through ScopedRequestClient<TRequest> & repeated 6–9 singleton ctor clumps — src/ServiceBroker.Net.Client/Runtime/ScopedRequestClient.cs:13-73,
  src/ServiceBroker.Net.Client/Runtime/ClientRequestClient.cs:16-27 (CleanCode | SOLID): Collapse ScopedRequestClient<TRequest> into
  ClientRequestClient<TRequest> and group shared runtime singletons into an internal ClientRuntimeServices bundle.
  4. Reflection instantiation bypassing DI for formatters — src/ServiceBroker.Net.Client/ServiceBrokerClientServiceCollectionExtensions.cs:34-40 (Architecture
  | CleanCode): Activator.CreateInstance(...)! lacks a new() constraint; enforce new() or accept pre-constructed instances.
  5. Triplicated filter-pipeline loop & quadruplicated ambient correlation copying — src/ServiceBroker.Net.Client/Runtime/FilterPipelineExecutor.cs:12-79,
  src/ServiceBroker.Net.Client/Runtime/ClientConsumeContextOfT.cs:125-130, src/ServiceBroker.Net.Client/Runtime/ClientRequestClient.cs:138-143 (CleanCode):
  Unify filter composition into one generic helper and extract ApplyAmbientCorrelation.
  6. Unrestored ambient ConsumeContextAccessor.Current, duplicate lease method, and dead discard —
  src/ServiceBroker.Net.Client/Runtime/MessageDispatcher.cs:393-394, src/ServiceBroker.Net.Client/Runtime/ServiceBrokerClientHostedService.cs:588-592
  (L768-L780) (CleanCode): Restore accessor.Current in finally, merge RegisterDelivery/UpdateLeaseExpiry, and remove _ = ex;.
  7. Java-style *Impl naming & scattered magic literals — src/ServiceBroker.Net.Client/Configuration/RetryConfiguratorImpl.cs:5,
  src/ServiceBroker.Net.Client/Configuration/DelayedRedeliveryConfiguratorImpl.cs:5,
  src/ServiceBroker.Net.Client/Configuration/ServiceBrokerClientConfigurator.cs:275-357, src/ServiceBroker.Net.Client/Runtime/EnvelopeFactory.cs:31-57,
  src/ServiceBroker.Net.Client/Transport/GrpcBrokerTransport.cs:30-556 (Naming | CleanCode): Rename *Impl types to idiomatic .NET names and replace magic
  numbers/strings with named constants in ServiceBrokerClientDefaults and ServiceBroker.Net.Abstractions.
