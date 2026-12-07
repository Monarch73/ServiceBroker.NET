1. Deterministic .NET 10 Quality Gates (verify-dotnet10.ps1)

   Step      │ Check                                                       │ Result   │ Details
  ───────────┼─────────────────────────────────────────────────────────────┼──────────┼───────────────────────────────────────────────────────────────────────
   [1/5]     │ .NET 10 SDK Pin (global.json)                               │ PASS     │ Active SDK: 10.0.401
   [2/5]     │ Package Restore                                             │ PASS     │ All projects up-to-date
   [3/5]     │ Formatting & Code Style (dotnet format --verify-no-changes) │ PASS     │ 0 violations
   [4/5]     │ Build (Debug, TreatWarningsAsErrors=true)                   │ PASS     │ 0 Warning(s), 0 Error(s) (25.44s)
   [5/5]     │ Full Test Suite (Debug: Unit, SQL Integration, E2E, Perf)   │ PASS     │ 237 / 237 passed, 0 failed, 0 skipped (3.58 min; total script 4m 46s)
  ──────
  2. Executive Summary
  The codebase passes every deterministic .NET 10 gate cleanly and demonstrates strong fundamentals: clean Abstractions / Client / Service assembly isolation
  (ADR-011), strict SQL identifier allowlisting, XXE-safe XML parsing, TimeProvider adoption, structured [LoggerMessage] + OpenTelemetry instrumentation, and
  real SQL Server + containerized E2E tests.

  However, a fresh full-codebase audit against docs/spec/ and csharp14-dotnet10-standards.md identified 2 Blocker and 19 Major issues that prevent a PASS
  verdict—most critically:
  1. Unenforced dual-port isolation in ServiceBroker.Net.Service, exposing the unauthenticated Management API and WebUI on the gRPC data-plane port (:5001).
  2. Missing endedHandles tracking and unguarded EndConversationAsync in batched receive/system message handling that can trigger SQL Server's 5-rollback
  POISON_MESSAGE_HANDLING queue disablement.
  3. Several Service Broker lifecycle, DI disposal/scoping, least-privilege permission, secret-redaction, TestBench safety/fault-injection, CI workflow, and
  test-reliability defects detailed below.
   Reviewer Scope                                                 │ Verdict              │       Blocker        │        Major         │        Minor
  ────────────────────────────────────────────────────────────────┼──────────────────────┼──────────────────────┼──────────────────────┼──────────────────────
   Toolchain, Proto, Abstractions & Client                        │ CHANGES_REQUESTED    │          0           │          7           │          7
   Service (Engine, Transport, Topology, gRPC, Management, WebUI) │ CHANGES_REQUESTED    │          2           │          6           │          5
   TestBench & Tests (Unit, Integration, E2E, Performance)        │ CHANGES_REQUESTED    │          0           │          6           │          5
  ──────
  3. Findings

  Blocker (2)

  B1. Unenforced dual-port isolation exposes unauthenticated Management API & WebUI on the gRPC data-plane port

  • Location: src/ServiceBroker.Net.Service/Program.cs:15-35, src/ServiceBroker.Net.Service/Program.cs:72-89
  • Category: Security | Spec (SPEC-10 §3, ADR-012 §3, NFR-021)
  • Issue: Kestrel binds :5000 (HTTP control plane) and :5001 (gRPC data plane), but all endpoints (MapServiceBrokerGrpc, MapServiceBrokerManagementApi,
  MapServiceBrokerWebUi, MapOpenApi, MapServiceBrokerHealthChecks) are mapped onto the shared router without port filtering. Any client restricted by
  firewall/NetworkPolicy to :5001 can call unauthenticated Management API routes (DELETE /api/v1/endpoints/{name}/dlq, DELETE /api/v1/subscriptions, POST
  /api/v1/admin/cleanup-dialogs, GET /api/v1/topology/script) and / over HTTP/2—defeating ADR-012's network-isolation boundary. Conversely, :5000 also accepts
  gRPC calls.
  • Concrete Fix: When httpPort != grpcPort, add middleware checking HttpContext.Connection.LocalPort (never the spoofable Host header): allow only gRPC
  (servicebroker.v1.BrokerService) routes on grpcPort and reject gRPC routes on httpPort with 404 Not Found (preserving shared routing when httpPort ==
  grpcPort or explicitUrls/WebApplicationFactory is used).
  B2. Missing endedHandles tracking & unguarded EndConversationAsync in batched receive can disable production queues via POISON_MESSAGE_HANDLING
  • Location: src/ServiceBroker.Net.Service/Broker/EndpointReceiveCoordinator.cs:464-473,
  src/ServiceBroker.Net.Service/Broker/EndpointReceiveCoordinator.cs:641-653, src/ServiceBroker.Net.Service/Broker/EndpointReceiveCoordinator.cs:693-705,
  src/ServiceBroker.Net.Service/Transport/ServiceBrokerSystemMessageHandler.cs:52-94
  • Category: Correctness (SQL Server Service Broker)
  • Issue: When ReceiveBatchSize > 1 receives [Request, EndDialog] on the same handle H in one batch (e.g., requester timed out and called END CONVERSATION H),
  processing batch[0] ends H on reply/fault, then batch[1] invokes _systemHandler.TryHandleAsync, which unconditionally calls EndConversationAsync(H) again.
  Unlike DelayedRetryWorker and ReplyEndpointManager, EndpointReceiveCoordinator does not track endedHandles, and ServiceBrokerSystemMessageHandler does not
  catch SqlTransientErrorDetector.IsDialogStateError(ex) (8426/8429). The exception escapes outside the inner try/catch (bypassing PoisonMessageGuard), rolls
  back the outer RECEIVE transaction 5 consecutive times, and causes SQL Server to disable the endpoint queue (is_receive_enabled = 0). The unguarded
  EndConversationAsync also affects InitiatorBusCleanerWorker on concurrent handle closure.
  • Concrete Fix: Track a per-batch HashSet<Guid> endedHandles in EndpointReceiveCoordinator.RunReceiveWorkerLoopAsync and skip redundant EndDialog/Error
  system messages for handles already ended in the transaction; catch SqlException ex when SqlTransientErrorDetector.IsDialogStateError(ex) around
  EndConversationAsync in ServiceBrokerSystemMessageHandler.TryHandleAsync.
  ──────
  Major (19)
  Service Engine, Transport, Topology & Management (6)
  1. CleanupOrphanedDialogsAsync uses security_timestamp, bypassing OlderThanMinutes for all ENCRYPTION = OFF dialogs
      • Location: src/ServiceBroker.Net.Service/Management/ServiceBrokerManagementService.cs:589-637
      • Category: Correctness (SQL Server Service Broker | ADR-012)
      • Issue: For WITH ENCRYPTION = OFF dialogs (the default for all same-instance dialogs), sys.conversation_endpoints.security_timestamp is 1900-01-01
      00:00:00.000 in ER, DI, and DO states, so security_timestamp < DATEADD(MINUTE, -@olderThanMinutes, SYSUTCDATETIME()) matches every ER/DI/DO
      dialog—including freshly created active/rotating dialogs—and terminates them WITH CLEANUP. Additionally, lines 632–637 call
      InvalidateHandleAsync(schemaName, handle) without connection/transaction, leaving stale rows in [sb].[DialogPool].
      • Fix: Exclude CD dialogs, evaluate staleness without matching 1900-01-01 (join [sb].[DialogPool] for CreatedAtUtc/ExpiresAtUtc, check lifetime, and
      require security_timestamp > '1900-01-01'), and delete cleaned handles from [sb].[DialogPool] in the same transaction.
  2. EndpointReceiveCoordinator.RunStreamSessionAsync never enforces ShutdownTimeout during SIGTERM or DrainRequest while deliveries are in-flight
      • Location: src/ServiceBroker.Net.Service/Broker/EndpointReceiveCoordinator.cs:179-181,
      src/ServiceBroker.Net.Service/Broker/EndpointReceiveCoordinator.cs:286-309
      • Category: Correctness | Spec (SPEC-03 §7.1, NFR-019)
      • Issue: Line 289 awaits Task.WhenAny(allWorkers, readerTask). When ApplicationStopping or DrainRequest cancels stopAcceptingCts, neither allWorkers
      (busy with an in-flight delivery) nor readerTask (client still connected/heartbeating) completes, so execution blocks at line 289 indefinitely and never
      reaches allWorkers.WaitAsync(_engine.Options.ShutdownTimeout, ...) at line 300.
      • Fix: Include a task triggered by stopAcceptingCts.Token in Task.WhenAny(allWorkers, readerTask, stopAcceptingTask) so ShutdownTimeout is immediately
      enforced and abortCts cancels + rolls back expired workers.
  3. TopologyScriptGenerator.GenerateLeastPrivilegeGrantScript omits GRANT SELECT on DLQs, and PeekDeadLettersAsync applies TOP before filtering system
  messages
      • Location: src/ServiceBroker.Net.Service/Topology/TopologyScriptGenerator.cs:106-116,
      src/ServiceBroker.Net.Service/Management/ServiceBrokerManagementService.cs:307-334
      • Category: Security / Correctness | Spec (NFR-009, SPEC-10 §2.2, FR-049)
      • Issue: GRANT RECEIVE on a SQL Server queue does not grant SELECT, so PeekDeadLettersAsync (SELECT TOP (@maxCount) ... FROM [sb].[q_{ep}_dlq]) fails
      with SQL error 229 under the generated least-privilege role. Furthermore, TOP (@maxCount) runs without WHERE message_type_name = @dlqMessageType, so >=
      maxCount system messages at the queue head hide real DLQ entries.
      • Fix: Emit GRANT SELECT ON {qualifiedQueue} TO {escapedRole}; for DLQ queues when includeDlqReceiveGrant is true, and filter WHERE message_type_name =
      @dlqMessageType in PeekDeadLettersAsync.
  4. ServiceBrokerHealthCheck blindly clears runtime 9617 disabled-queue flags when sys.service_queues returns 0 rows
      • Location: src/ServiceBroker.Net.Service/Health/ServiceBrokerHealthCheck.cs:71-115,
      src/ServiceBroker.Net.Service/Health/ServiceBrokerHealthCheck.cs:146, src/ServiceBroker.Net.Service/Health/ServiceBrokerHealthCheck.cs:195-220
      • Category: Correctness | Reliability (FR-039, FR-042, SPEC-10 §2.2)
      • Issue: Under least-privilege permissions without VIEW DEFINITION ON SCHEMA::[sb], sys.service_queues silently returns 0 rows without error; lines
      95–106 interpret 0 disabled rows as "all queues re-enabled," clearing active 9617 runtime flags and reporting Healthy. Also, line 146 skips DLQ depth
      checks when model.Endpoints.Count == 0 (e.g., right after service restart before clients reconnect).
      • Fix: Only clear ClearQueueDisabled(ep) when ep's queue is explicitly returned with is_receive_enabled = 1; otherwise retain Unhealthy for unconfirmed
      runtimeDisabled endpoints. Remove && model.Endpoints.Count > 0 at line 146.
  5. BrokerGrpcService leaves RequestFaultException unmapped in Request and leaves all exceptions unmapped in ConsumeStream
      • Location: src/ServiceBroker.Net.Service/Grpc/BrokerGrpcService.cs:223-283, src/ServiceBroker.Net.Service/Broker/ReplyEndpointManager.cs:488-514
      • Category: Correctness | Spec (SPEC-05 §8, SPEC-08 §6.3, §7.2)
      • Issue: RequestFaultException from ReplyEndpointManager is unmapped in BrokerGrpcService.MapToRpcException, degrading into opaque StatusCode.Unknown.
      Likewise, ConsumeStream does not wrap RunStreamSessionAsync in TryMapToRpcException, so configuration/topology/transient SQL errors during stream
      startup surface as StatusCode.Unknown instead of InvalidArgument/FailedPrecondition/Unavailable.
      • Fix: Catch RequestFaultException in Request and return a canonical fault BrokerResponseMessage (IsFault = true, scrubbed payload); wrap ConsumeStream
      in TryMapToRpcException and map IncompatibleSchemaVersionException to StatusCode.FailedPrecondition.
  6. DeadLetterRouter leaks permanent CO Service Broker dialogs across every service restart
      • Location: src/ServiceBroker.Net.Service/Broker/DeadLetterRouter.cs:39, src/ServiceBroker.Net.Service/Broker/DeadLetterRouter.cs:186-232,
      src/ServiceBroker.Net.Service/Broker/DeadLetterRouter.cs:282-291
      • Category: Correctness (SQL Server Service Broker | ADR-003, NFR-002)
      • Issue: DLQ dialog handles are stored only in memory (_dlqHandles), opened with default ~68-year lifetime, and never ended on Dispose(). Every restart
      that dead-letters a message permanently leaks 1 CO conversation endpoint per DLQ in sys.conversation_endpoints.
      • Fix: Persist and reuse DLQ dialog handles in [sb].[DialogPool] (keyed with model.DlqContractUri, rotating and purging on NEW_BROKER identically to
      DialogPoolManager) or close them gracefully during hosted shutdown.

  ──────
  Toolchain, Proto, Abstractions & Client (7)
  7. GrpcBrokerTransport singleton only implements IAsyncDisposable, crashing synchronous DI/host disposal
      • Location: src/ServiceBroker.Net.Client/Transport/IBrokerGrpcTransport.cs:109, src/ServiceBroker.Net.Client/Transport/IBrokerGrpcTransport.cs:134,
      src/ServiceBroker.Net.Client/Transport/IBrokerGrpcTransport.cs:423-427,
      src/ServiceBroker.Net.Client/ServiceBrokerClientServiceCollectionExtensions.cs:84-86
      • Category: Correctness
      • Issue: GrpcBrokerTransport is a DI singleton implementing only IAsyncDisposable (whose body is purely synchronous _channel.Dispose()). Synchronous
      using var host = builder.Build(); host.Run(); or ServiceProvider.Dispose() throws InvalidOperationException at shutdown.
      • Fix: Implement IDisposable alongside IAsyncDisposable on GrpcBrokerTransport (or IBrokerGrpcTransport : IAsyncDisposable, IDisposable) with idempotent
      Interlocked.Exchange guarding _channel.Dispose().
  8. Scoped ISendEndpointProvider, IPublishEndpoint, and IRequestClient<TRequest> discard the active DI scope when resolving ISendFilter / IPublishFilter
      • Location: src/ServiceBroker.Net.Client/Runtime/ClientBus.cs:82, src/ServiceBroker.Net.Client/Runtime/ClientBus.cs:163,
      src/ServiceBroker.Net.Client/Runtime/ClientBus.cs:245, src/ServiceBroker.Net.Client/Runtime/ClientBus.cs:306,
      src/ServiceBroker.Net.Client/Runtime/ClientBus.cs:355-383, src/ServiceBroker.Net.Client/Runtime/ClientRequestClient.cs:145-149,
      src/ServiceBroker.Net.Client/Runtime/ClientRequestClient.cs:246-289
      • Category: Spec | Correctness (SPEC-06 §3.3)
      • Issue: Outside a consumer scope (e.g., ASP.NET Core HTTP requests), ScopedSendEndpointProvider and ScopedPublishEndpoint delegate to singleton
      ClientBus which creates a fresh AsyncServiceScope. ScopedRequestClient<TRequest> always creates a fresh AsyncServiceScope, even inside IConsumer<T> or
      HTTP request scopes. Scoped filters injecting per-request tenant/user state therefore receive uninitialized instances.
      • Fix: Inject the scoped IServiceProvider into ScopedSendEndpointProvider, ScopedPublishEndpoint, and ScopedRequestClient<TRequest> to resolve filters
      from the active scope (creating a new AsyncServiceScope only when invoked directly via singleton IBus).
  9. Typed payload deserialization failures are dead-lettered as NonRetryableException instead of DeserializationFailed
      • Location: src/ServiceBroker.Net.Client/Runtime/MessageDispatcher.cs:310-332, src/ServiceBroker.Net.Client/Runtime/MessageDispatcher.cs:362
      • Category: Spec | Correctness (SPEC-08 §1, FR-038 AC 3)
      • Issue: When envelope deserialization succeeds but _serializer.DeserializePayload throws MessageSerializationException at L362, MessageDispatcher
      routes to DLQ with DeadLetterReason.NonRetryableException instead of DeadLetterReason.DeserializationFailed.
      • Fix: Classify unwrapped is MessageSerializationException as DeadLetterReason.DeserializationFailed before falling back to RetryExhausted /
      NonRetryableException.
  10. SensitiveDataRedactor.ScrubSecrets leaks portions of unquoted SQL passwords containing commas or spaces when not terminated by ;
      • Location: src/ServiceBroker.Net.Abstractions/Diagnostics/SensitiveDataRedactor.cs:61-65
      • Category: Security (NFR-011, SPEC-10 §6)
      • Issue: SqlPasswordRegex() requires a trailing semicolon (?=;), which SqlConnectionStringBuilder.ToString() omits. Fallback KeyValueSecretRegex() stops
      at commas or spaces ([^;,\s"']+), leaking the remainder of passwords like Password=My,Strong!Pass as Password=[REDACTED],Strong!Pass.
      • Fix: Allow semicolon-delimited connection-string Password/Pwd parameters to redact through ;, \r, \n, or end-of-string ($), and add unit tests for
      trailing unquoted passwords containing commas and spaces.
  11. Packed NuGet README and root README.md advertise .NET 11 (net11.0) while packages target net10.0
      • Location: src/ServiceBroker.Net.Client/README.md:3, src/ServiceBroker.Net.Client/README.md:26, README.md:5, README.md:9, README.md:369
      • Category: Spec
      • Issue: The README embedded in ServiceBroker.Net.Client.nupkg and the root README.md advertise .NET 11 / net11.0, contradicting global.json (10.0.401),
      Directory.Build.props (net10.0), Dockerfiles, and CI workflows.
      • Fix: Update both READMEs to specify .NET 10 (net10.0) and .NET 10 SDK prerequisites.
  12. deploy/docker-compose.service.yml header documents the wrong environment variable for external SQL Server
      • Location: deploy/docker-compose.service.yml:4, deploy/docker-compose.service.yml:34
      • Category: Correctness
      • Issue: Line 4 instructs users to pass ConnectionStrings__ServiceBroker=..., but line 34 reads ${SERVICEBROKER_SQL_CONNECTION:-...}, causing
      ConnectionStrings__ServiceBroker to be silently ignored and fall back to Server=mssql,1433;...Password=;.
      • Fix: Update line 4 to SERVICEBROKER_SQL_CONNECTION=... (matching README.md) or support ${SERVICEBROKER_SQL_CONNECTION:-
      ${ConnectionStrings__ServiceBroker:-...}}.
  13. NuGet publish workflow interpolates OIDC API key in shell script, omits Abstractions .nuspec boundary checks, and uses mutable action tags
      • Location: .github/workflows/publish-nuget.yml:35-40, .github/workflows/publish-nuget.yml:122-158, .github/workflows/publish-nuget.yml:216-284
      • Category: Security | Spec (ADR-011, NFR-022, REL-04)
      • Issue: ${{ steps.nuget_login.outputs.NUGET_API_KEY }} (and version outputs) are interpolated directly inside run: shell commands instead of via env:;
      the .nuspec verification gate inspects only Client.nupkg and never checks Abstractions.nupkg; and third-party actions (NuGet/login@v1, etc.) use mutable
      tags under id-token: write / contents: write / attestations: write.
      • Fix: Pass secrets and outputs via env:, extend the PowerShell .nuspec verification to inspect Abstractions.*.nupkg as well, and pin GitHub Actions to
      full commit SHAs.

  ──────
  TestBench & Tests (6)
  14. TestBenchSqlInspector executes SET NEW_BROKER while connected to the target database instead of master
      • Location: src/ServiceBroker.Net.TestBench/Services/TestBenchSqlInspector.cs:188-190,
      src/ServiceBroker.Net.TestBench/Services/TestBenchSqlInspector.cs:245-253
      • Category: Correctness
      • Issue: InjectGuardedFaultAsync("new-broker") opens a connection with InitialCatalog = dbName and executes ALTER DATABASE [dbName] SET NEW_BROKER WITH
      ROLLBACK IMMEDIATE; on that same connection, which fails in SQL Server because the executing session itself holds a connection to the target database.
      • Fix: Connect to InitialCatalog = "master" for "new-broker" and add an integration/E2E test covering POST /api/testbench/faults/new-broker.
  15. Unscrubbed SQL/connection-string exceptions can leak secrets through TestBench MCP tools and REST endpoints
      • Location: src/ServiceBroker.Net.TestBench/Services/TestBenchSqlInspector.cs:33-34, src/ServiceBroker.Net.TestBench/Mcp/TestBenchMcpTools.cs:41-139,
      src/ServiceBroker.Net.TestBench/Api/TestBenchRestEndpoints.cs:41-135
      • Category: Security (NFR-011, SPEC-10 §6.4)
      • Issue: QueryDiagnosticsAsync constructs SqlConnectionStringBuilder without catching/redacting malformed strings, and REST endpoints (other than
      /sql/diagnostics) and all 8 MCP tools do not catch/scrub SqlException/HttpRequestException/FormatException/RequestTimeoutException—especially risky
      since TestBench defaults to ASPNETCORE_ENVIRONMENT=Development.
      • Fix: Wrap SqlConnectionStringBuilder parsing with redaction in QueryDiagnosticsAsync, map RequestTimeoutException cleanly, and enforce consistent
      SensitiveDataRedactor.ScrubSecrets exception handling across all TestBench REST endpoints and MCP tools.
  16. Resource disposal leaks, shutdown races, silent input handling, and missing FR-050 expired seeding in TestBenchClientOrchestrator
      • Location: src/ServiceBroker.Net.TestBench/Services/TestBenchClientOrchestrator.cs:104-123,
      src/ServiceBroker.Net.TestBench/Services/TestBenchClientOrchestrator.cs:248-257,
      src/ServiceBroker.Net.TestBench/Services/TestBenchClientOrchestrator.cs:329-376,
      src/ServiceBroker.Net.TestBench/Services/TestBenchClientOrchestrator.cs:473-480, src/ServiceBroker.Net.TestBench/Services/TestBenchSqlInspector.cs:147
      • Category: Correctness | Spec (FR-050)
      • Issue: RemoveConsumerAsync and DisposeAsync skip Host.Dispose() (and semaphore disposal) if StopAsync throws, and DisposeAsync does not synchronize
      with _consumerGate/_producerGate; DynamicConsumerBehavior.Update silently treats unknown behavior typos as "succeed" and ignores structural changes on
      update; SeedMessagesRequest/SeedMessagesAsync lacks TimeToLive/expired-message seeding (FR-050 AC-1), raw-corrupt ignores Count, and
      SeedCorruptRawBytesAsync throws ArgumentNullException (HTTP 500) on null payload.
      • Fix: Wrap StopAsync/Dispose in try/finally under gate synchronization with a _disposed guard; validate Behavior against an allowlist (and
      handle/reject structural updates); add optional TimeToLive support and null-guard rawText.
  17. IT-REL-06 (NFR-001 crash-recovery test) has a false-positive accounting bug and omits service/process kill verification
      • Location: src/ServiceBroker.Net.Tests/Integration/Phase9ReliabilityIntegrationTests.cs:314-373,
      src/ServiceBroker.Net.Tests/Integration/Phase9ReliabilityIntegrationTests.cs:853-869
      • Category: Tests | Correctness (NFR-001, SPEC-11 IT-REL-06)
      • Issue: CrashRecoveryConsumer records state.CompletedIds[context.MessageId] inside ConsumeAsync before ACK/SQL commit. Messages rolled back when
      client1's transport is aborted are already counted as completed, allowing the test to pass even if rolled-back messages were never redelivered, and the
      test never asserts [sb].[q_rel6_crash_orders] is empty (COUNT(*) == 0) or tests Service/process crash recovery.
      • Fix: Verify SQL queue & DLQ depth reach 0, track truly committed completions (e.g., via downstream forwarded queue or post-commit verification), and
      cover Service/process crash recovery.
  18. Concurrency races, process-global pool clearing, unfiltered MeterListener, and container/DB leaks under MethodLevel parallel tests
      • Location: src/ServiceBroker.Net.Tests/Unit/Phase5ConcurrencyAndResiliencyUnitTests.cs:213-214,
      src/ServiceBroker.Net.Tests/Fixtures/SqlServerTestFixture.cs:59-88, src/ServiceBroker.Net.Tests/Fixtures/SqlServerTestFixture.cs:135,
      src/ServiceBroker.Net.Tests/Integration/Phase12ProductionReadinessIntegrationTests.cs:195,
      src/ServiceBroker.Net.Tests/Integration/Phase12ProductionReadinessIntegrationTests.cs:343-415,
      src/ServiceBroker.Net.Tests/Integration/TopologyProvisioningIntegrationTests.cs:265,
      src/ServiceBroker.Net.Tests/Integration/Phase10ObservabilityIntegrationTests.cs:50-65,
      src/ServiceBroker.Net.Tests/Integration/Phase5ConcurrencyAndReliabilityIntegrationTests.cs:393-454
      • Category: Tests | Correctness
      • Issue: Under [assembly: Parallelize(Scope = ExecutionScope.MethodLevel)]:
          • Phase5ConcurrencyAndResiliencyUnitTests:214 races between _secondStreamTcs signaling and EndpointStreamState.Connected transition.
          • SqlConnection.ClearAllPools() is called globally across parallel tests; SqlServerTestFixture reads s_masterConnectionString without Volatile.Read
          and leaks container if StartAsync throws.
          • CoreMessagingLifecycleSucceedsOnSqlServer2019CompatibilityMatrix leaks external sb_test_sql2019_* DBs and leaks sql2019Container if StartAsync
          throws.
          • Phase10ObservabilityIntegrationTests aggregates process-global metrics without filtering by test endpoint/message-type tags.
          • TransientSqlKillAndServiceRestartRecoverAutomaticallyWithinSla rebinds a released ephemeral port while parallel tests bind port 0.
      • Fix: Await EndpointStreamState.Connected; replace ClearAllPools() with targeted ClearPool(...); use Volatile.Read/Volatile.Write and try/finally
      disposal for containers and external SQL 2019 DBs; filter MeterListener callbacks by test tags; and mark the fixed-port rebind test [DoNotParallelize].
  19. Weakened performance/integration assertions and untested TestBench contracts against SPEC-09 & SPEC-11
      • Location: src/ServiceBroker.Net.Tests/Performance/Phase12PerformanceTests.cs:58-118,
      src/ServiceBroker.Net.Tests/Performance/Phase12PerformanceTests.cs:165-197, src/ServiceBroker.Net.Tests/Performance/Phase12PerformanceTests.cs:270-316,
      src/ServiceBroker.Net.Tests/Integration/ClientServiceMessagingIntegrationTests.cs:151-196,
      src/ServiceBroker.Net.Tests/E2E/Phase11ContainerizedE2ETests.cs:411-491
      • Category: Spec | Tests (SPEC-09, SPEC-11, NFR-004–NFR-008)
      • Issue: Perf03 asserts only > 50 msg/s without checking batch10Rate > batch1Rate; Perf06 waits 3s on a 5s ReceiveWaitTimeout and checks non-empty batch
      count instead of SQL round-trips/sec across a timeout cycle; Perf01 omits MessageDispatcher allocation measurement (< 8 KB/msg, NFR-006) and
      payload/filter matrix; IT-MSG-06 still uses an obsolete single-consumer workaround (SetTargetCount(1)) instead of 4 concurrent slow consumers across
      Client + Service shutdown; TestBench REST error contracts (400/403/404/503), DELETE /consumers/{endpoint}, raw-corrupt/break-dialog/reset-test-db/new-
      broker, and MCP execution of peek_dlq/replay_dlq/inject_guarded_fault have no test coverage; and there is no static guard test enforcing zero WITH
      CLEANUP in automated messaging runtime paths (SPEC-11 §5).
      • Fix: Tighten Phase12PerformanceTests (explicit baseline vs CI thresholds, GC.GetAllocatedBytesForCurrentThread(), SQL DMV batch-request delta over > 1
      WAITFOR cycle, batch10Rate > batch1Rate); upgrade IT-MSG-06 to 4 concurrent consumers + both shutdown paths; add TestBench REST/MCP tests and a static
      WITH CLEANUP guard test.

  ──────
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
