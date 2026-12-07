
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
