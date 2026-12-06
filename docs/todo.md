 1. Deterministic Quality Gate Summary

   Check                                                      │ Status │ Details
  ────────────────────────────────────────────────────────────┼────────┼────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────────
   verify-dotnet10.ps1 (SDK Pin)                              │ FAILED │ Active SDK is 11.0.100 (net11.0, LangVersion=latest, Microsoft.* 11.0.0). global.json and docs/spec/README.md:5 target
                                                              │        │ .NET 11, while AGENTS.md mandates .NET 10 (10.0.401) and references a missing .editorconfig.
   dotnet restore                                             │ PASSED │ All 5 projects restored cleanly.
   dotnet format --verify-no-changes --no-restore             │ FAILED │ 171 whitespace violations across 3 files: src/ServiceBroker.Net.TestBench/Services/TestBenchClientOrchestrator.cs (86),
                                                              │        │ src/ServiceBroker.Net.TestBench/Services/TestBenchSqlInspector.cs (84),
                                                              │        │ src/ServiceBroker.Net.Tests/Unit/MessageSerializerAndUpcasterTests.cs (1).
   dotnet build --no-restore -c Debug                         │ PASSED │ 0 Warnings, 0 Errors (TreatWarningsAsErrors=true, AnalysisLevel=latest-recommended, EnforceCodeStyleInBuild=true).
   dotnet test --no-build -c Debug --filter TestCategory=Unit │ PASSED │ 142 passed, 0 failed, 0 skipped (8.78s). Integration/E2E/Performance tests require SQL Server/Docker Testcontainers and
                                                              │        │ were not run.

  Scope note: git status shows no active code diff (only staged deletion of AGENTS.md), so the independent reviewers audited the entire 5-project solution (Abstractions, Client, Service,
  TestBench, Tests) against docs/spec/ and C:/work/agent-coding/.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md.
  ──────
  2. Independent Review Verdict
  Verdict: CHANGES_REQUESTED

  Summary: The solution has clean architectural boundaries (Abstractions/Client have zero SQL dependencies), parameterized T-SQL, XXE-safe XML parsing, and 142 passing unit tests with zero
  compiler warnings. However, independent read-only auditing identified 6 Blockers, 22 Major, and 11 Minor findings spanning SDK/format gate failures, shutdown/drain concurrency bugs on both
  Client and Service, silent DLQ data loss/corruption on replay, a TestBench safety-guard bypass, secret redaction gaps, and missing SPEC-06 API surface.
  ──────
  3. Severity-Grouped Findings

  Blocker (6)
  1. SDK/Toolchain Contradiction, Missing .editorconfig, and 171 dotnet format Violations — Standards / Spec
      • global.json:1-7, Directory.Build.props:3-4, Directory.Packages.props:8-15, AGENTS.md:3-15
      • Issue: The codebase, specs, and CI workflow target .NET 11 (11.0.100/net11.0), conflicting with AGENTS.md (.NET 10/10.0.401) and causing verify-dotnet10.ps1 to fail at Step 1. Root .
      editorconfig is missing, and dotnet format --verify-no-changes fails with 171 whitespace violations.
      • Fix: Align AGENTS.md/verification script with .NET 11 (or retarget to .NET 10 if intended), add a root .editorconfig, run dotnet format, and enforce dotnet format --verify-no-changes in
      .github/workflows/publish-nuget.yml.
  2. EndpointReceiveCoordinator Drain Timeout Catches Wrong Exception Type & Disposes Primitives In Use — Correctness
      • src/ServiceBroker.Net.Service/Broker/EndpointReceiveCoordinator.cs:184-188, L299-L338
      • Issue: await allWorkers.WaitAsync(drainTimer.Token) throws TaskCanceledException (OperationCanceledException), never TimeoutException. On ShutdownTimeout, catch (TimeoutException) is
      bypassed, leaving worker tasks running with open SQL connections/transactions while credits, writeLock, stopAcceptingCts, and abortCts are disposed. Line 187 also fires-and-forgets
      TrySendDrainingAsync using writeLock without awaiting it before disposal.
      • Fix: Use await allWorkers.WaitAsync(_engine.Options.ShutdownTimeout, _timeProvider) (or catch OperationCanceledException when drainTimer.IsCancellationRequested), guarantee abortCts.
      CancelAsync() + abandonment + await allWorkers in finally before disposal, and await/guard the draining frame task before disposing writeLock.
  3. Silent Permanent Data Loss & Envelope Corruption in ReplayDeadLettersAsync — Correctness / Spec (FR-049, SPEC-08 §5)
      • src/ServiceBroker.Net.Service/Management/ServiceBrokerManagementService.cs:409-458
      • Issue: (1) ReceiveBatchAsync already dequeues unparseable DLQ messages on the active transaction; when TryDeserializeDlq returns null, the message is omitted from preservedDlqEntries and
      permanently deleted when the transaction commits. (2) Preserved entries are re-routed through DeadLetterRouter.SendToDeadLetterAsync, which re-wraps DeadLetterEnvelope JSON into
      RawBodyBase64 when OriginalEnvelope is null, overwrites original metadata, and falsely increments DLQ fault metrics/error logs.
      • Fix: Re-send both unparseable and unselected raw DLQ payloads verbatim onto the DLQ dialog (via a dedicated RequeueRawDeadLetterAsync helper) within the same transaction without re-
      wrapping or incrementing DLQ fault counters.
  4. TestBenchSafetyGuard Bypass in SeedCorruptRawBytesAsync — Security / Spec (NFR-022, SPEC-10 §7)
      • src/ServiceBroker.Net.TestBench/Services/TestBenchSqlInspector.cs:140-171
      • Issue: SeedCorruptRawBytesAsync injects corrupt bytes directly into SQL Server without calling TestBenchSafetyGuard.EnsureDestructiveAllowed, allowing POST /api/testbench/messages/seed
      (mode: "raw-corrupt") or MCP seed_test_messages to bypass the AllowedTestDatabasePrefix (sb_test_) guardrail on non-test databases.
      • Fix: Call TestBenchSafetyGuard.EnsureDestructiveAllowed("raw-corrupt", _options.SqlConnectionString, _options) at entry and map TestBenchSafetyException to HTTP 403 Forbidden in
      src/ServiceBroker.Net.TestBench/Api/TestBenchRestEndpoints.cs.
  5. ServiceBrokerClientHostedService.StartAsync Fails Host Startup on Broker Outage & Leaks Streams — Spec (FR-024, SPEC-03 §7.2) / Correctness
      • src/ServiceBroker.Net.Client/Runtime/ServiceBrokerClientHostedService.cs:58-98
      • Issue: StartAsync awaits RegisterEndpointAsync and OpenConsumeStreamAsync inline during startup. A temporary broker outage fails host startup instead of entering non-blocking reconnect
      backoff; if endpoint #2 fails after endpoint #1 opens a stream, StopAsync never runs, leaking endpoint #1's stream, supervisor task, and CTS instances.
      • Fix: Initialize all EndpointStreamSession instances first and perform initial connect inside RunEndpointSupervisorAsync (with immediate attempt 0 before exponential backoff), cleaning up
      any started resources if synchronous validation fails.
  6. Client Graceful Shutdown Races, Missed Late Deliveries, and Premature Disposal — Correctness
      • src/ServiceBroker.Net.Client/Runtime/ServiceBrokerClientHostedService.cs:40-56, L100-L195, L252-L298, src/ServiceBroker.Net.Client/Transport/IBrokerGrpcTransport.cs:479-500
      • Issue: StopAsync takes a single snapshot of InFlightTasks.Values immediately after DrainRequest, missing late deliveries still arriving on ReadDeliveriesAsync. EndpointStreamSession.State
      is non-volatile and mutated concurrently by RunEndpointSupervisorAsync and StopAsync (risking double ActiveGrpcStreams decrement), _sessions is mutated unsynchronized against
      GetEndpointStates(), and streams/_writeLock/_abortExecutionCts are disposed while in-flight tasks/writers can still access them.
      • Fix: Use a thread-safe collection for _sessions and Interlocked state transitions; await PumpTask drain completion and loop until InFlightTasks.IsEmpty before CompleteRequestsAsync() and
      stream/CTS disposal; guard GrpcBrokerConsumeStream.DisposeAsync() against concurrent writers and double disposal.
  ──────
  Major (22)

  Security & Redaction
  1. Unscrubbed DLQ Headers & Untruncated Fault Metadata — Security / Spec (NFR-011, SPEC-10 §6.2)
      • src/ServiceBroker.Net.Service/Broker/DeadLetterRouter.cs:197-221, src/ServiceBroker.Net.Service/Management/ServiceBrokerManagementService.cs:669-687
      • EnrichEnvelopeWithFaultHeaders stores raw, unscrubbed, untruncated fault.Message and fault.StackTrace in headers, and MapDeadLetterToSummaryDto returns OriginalEnvelope.Headers unscrubbed
      on unauthenticated GET /api/v1/endpoints/{name}/dlq.
      • Fix: Scrub and truncate sb-fault-message to 2,048 chars (omit stack trace unless opted in), and scrub/redact sensitive headers in MapDeadLetterToSummaryDto.
  2. Secret Redaction Bypass for Quoted Values & Unscrubbed Deserialization Faults — Security (NFR-011)
      • src/ServiceBroker.Net.Abstractions/Diagnostics/SensitiveDataRedactor.cs:59-60, src/ServiceBroker.Net.Client/Runtime/MessageDispatcher.cs:74
      • KeyValueSecretRegex fails to match quoted connection-string passwords (Password="My;Secret", Pwd='secret'), Authorization: Basic ..., and JSON "password":"..."; MessageDispatcher skips
      ScrubSecrets on deserialization errors.
      • Fix: Extend KeyValueSecretRegex for quoted/JSON/Basic secret patterns and apply ScrubSecrets at MessageDispatcher.cs:74.
  3. Reserved sb-* Headers Not Protected From User Overwrite — Security / Spec (SPEC-05 §4)
      • src/ServiceBroker.Net.Client/Runtime/ClientConsumeContext.cs:299-300, src/ServiceBroker.Net.Client/Runtime/ClientRequestClient.cs:140-141,
      src/ServiceBroker.Net.Abstractions/Protocol/SystemTextJsonMessageSerializer.cs:231-243
      • User callbacks/filters can overwrite sb-message-kind, sb-redelivery-count, sb-fault-*, etc. (and ValidateEnvelope omits empty/oversized header key checks).
      • Fix: Reject user-supplied sb-* headers in SendContext/EnvelopeFactory, apply framework headers after user callbacks, and validate header keys.
  4. Missing WebUI Security Headers & Silent JS Error Swallowing — Security / Correctness (ADR-012)
      • src/ServiceBroker.Net.Service/WebUi/MonitoringWebUiEndpoints.cs:20-31, L477-L507
      • Unauthenticated destructive WebUI lacks X-Frame-Options: DENY, Content-Security-Policy: frame-ancestors 'none', X-Content-Type-Options: nosniff, and Referrer-Policy: no-referrer; JS
      deleteSub/validateTopology ignore !res.ok.
      • Fix: Add defensive security headers on / and surface non-2xx responses in client JS.
  5. Unredacted Connection String Exception & Unhandled SqlExceptions in Management Endpoints — Security / Reliability (NFR-011)
      • src/ServiceBroker.Net.TestBench/Services/TestBenchSafetyGuard.cs:42-46, src/ServiceBroker.Net.Service/Management/ManagementApiEndpoints.cs:71-208
      • TestBenchSafetyGuard returns raw SqlConnectionStringBuilder ArgumentException.Message in HTTP 403 JSON; ManagementApiEndpoints only catches SqlException on /diagnostics/overview, letting
      SQL errors (including 208 missing queue) escape as HTTP 500s on other routes.
      • Fix: Redact connection-string parse errors and map SqlException consistently across all management endpoints (404 for 208, scrubbed 503 ProblemDetails for others).

  Service Engine, Transactions & Concurrency

  6. BrokerEngine.RegisterEndpointAsync Mutates Registry Before Provisioning Succeeds — Correctness
      • src/ServiceBroker.Net.Service/Broker/BrokerEngine.cs:164-185
      • A failed ProvisionAsync (e.g., typo in ValidateOnly mode or transient SQL failure) leaves the invalid endpoint permanently in _registeredEndpoints, poisoning all future registrations.
      • Fix: Validate/provision using a candidate list and commit to _registeredEndpoints only after ProvisionAsync succeeds.
  7. Credit Starvation, PendingDelivery Lease-Expiry Race, and Unbounded Client Credits — Correctness / Concurrency (FR-046)
      • src/ServiceBroker.Net.Service/Broker/EndpointReceiveCoordinator.cs:200-206, L517-L561, L1072-L1124
      • LeaseExpired / failed writes leak semaphore credits (wedging ConcurrencyLimit = 1); WaitForSettlementAsync doesn't complete _tcs on timeout (so Heartbeat can still emit LeaseExtended after
      rollback); credits.Release(AdditionalCredits) can throw SemaphoreFullException or exceed initialCredits.
      • Fix: Resolve _tcs atomically with LeaseExpired on timeout, reconcile credits cleanly after write/lease expiry, and cap granted credits against initialCredits.
  8. Unconditional SqlConnection.ClearPool & Missing Poison Guard on Non-SQL Downstream Failures — Correctness / Reliability (FR-039, SPEC-08)
      • src/ServiceBroker.Net.Service/Broker/EndpointReceiveCoordinator.cs:563-593, L769-L828, src/ServiceBroker.Net.Service/Broker/DelayedRetryWorker.cs:133-147,
      src/ServiceBroker.Net.Service/Broker/InitiatorBusCleanerWorker.cs:114-128, src/ServiceBroker.Net.Service/Broker/ReplyEndpointManager.cs:514-528
      • Workers clear the entire SQL connection pool on deadlocks/app errors, and non-SqlException downstream Ack errors bypass _poisonGuard (risking 5 rollbacks -> disabled queue).
      • Fix: Restrict ClearPool to non-deadlock transient SqlExceptions, and record non-SQL delivery failures in _poisonGuard.
  9. Torn-Read Race on _knownBrokerGuid & Stale Handle Repopulation on NEW_BROKER — Correctness / Concurrency
      • src/ServiceBroker.Net.Service/Broker/DialogPoolManager.cs:35-36, L379-L442
      • 16-byte Guid _knownBrokerGuid is read/written without synchronization, and _slots.Clear() runs before DELETE FROM [sb].[DialogPool] commits.
      • Fix: Synchronize _knownBrokerGuid (boxed Volatile or Lock) and clear _slots after committing the table purge.
  10. ReplyEndpointManager Unbounded Shutdown, Stop/Init Race, and Pre-Commit TCS Completion — Correctness / Concurrency (NFR-019)
      • src/ServiceBroker.Net.Service/Broker/ReplyEndpointManager.cs:91-124, L240-L294, L480-L504
      • StopAsync ignores its CancellationToken, EnsureInitializedAsync can race with StopAsync to spawn an orphaned worker, and pending.Tcs.TrySetResult fires before transaction.CommitAsync.
      • Fix: Propagate cancellationToken during stop, guard initialization with _stopping inside _initGate, and complete TCS instances only after commit.
  11. ServiceBroker.Net.Service Reports /health/ready = 200 Healthy When Misconfigured — Correctness / Configuration
      • src/ServiceBroker.Net.Service/Program.cs:39-83
      • When ConnectionStrings:ServiceBroker is missing, registration is skipped silently and /health/ready returns 200 Healthy (0 checks registered) while the service is non-functional.
      • Fix: Fail fast on startup or register an unhealthy "ready" health check when the connection string is absent.
  12. CleanupOrphanedDialogsAsync SQL LIKE Underscore Wildcard, Unpurged Pool Handles, and Race Error 8426 — Correctness / Security
      • src/ServiceBroker.Net.Service/Management/ServiceBrokerManagementService.cs:582-626
      • LIKE @servicePrefix treats _ in ServicePrefix as a wildcard; cleaned handles aren't invalidated in DialogPoolManager; auto-purged CD handles abort the batch with SQL error 8426.
      • Fix: Use LEFT(far_service, LEN(@prefix)) = @prefix, ignore IsDialogStateError per handle, and call InvalidateDialogHandleAsync.
  13. Unused SlowConsumerWarningThreshold, Double-Invoked Options Callback, and Missing ValidateOnStart — Spec (SPEC-09 §4) / Standards
      • src/ServiceBroker.Net.Service/Configuration/SqlServerTransportOptions.cs:48, src/ServiceBroker.Net.Service/ServiceBrokerServiceExtensions.cs:33-47
      • SlowConsumerWarningThreshold is never enforced in EndpointReceiveCoordinator; AddServiceBrokerService double-invokes configure on a throwaway instance and omits IValidateOptions<T> +
      ValidateOnStart().
      • Fix: Log structured slow-consumer warnings using TimeProvider, configure GrpcServiceOptions via IOptions<SqlServerTransportOptions>, and add startup options validation.
  14. TestBenchClientOrchestrator Captive HttpClient, Leaked IHost, and Unsynchronized Behavior Mutation — Correctness / Standards
      • src/ServiceBroker.Net.TestBench/Services/TestBenchClientOrchestrator.cs:23-44, L255-L296, L366-L402, L427-L440
      • Singleton caches one HttpClient from IHttpClientFactory, leaks IHost if StartAsync throws, and mutates DynamicConsumerBehavior fields without synchronization.
      • Fix: Create named clients per request via configured AddHttpClient, dispose IHost on failed start, and swap an immutable config record via Volatile.


  Client SDK & Protocol

  15. Missing IServiceBrokerClientConfigurator.AddRequestClient<TRequest> API — Spec (SPEC-06 §3.2, §6.1)
      • src/ServiceBroker.Net.Client/Runtime/ClientRequestClient.cs:240-260, src/ServiceBroker.Net.Client/ServiceBrokerClientServiceCollectionExtensions.cs:87
      • AddRequestClient<TRequest>(string destinationEndpoint, TimeSpan? timeout = null) is missing, and ScopedRequestClient<TRequest> hardcodes destinationEndpoint: null, defaultTimeout: null.
      • Fix: Add the configurator method, store per-request-type routing/timeout in ClientConfigurationSnapshot, and resolve it in ScopedRequestClient<TRequest>.
  16. In-Flight Deliveries Not Cancelled When gRPC Stream Drops — Correctness
      • src/ServiceBroker.Net.Client/Runtime/ServiceBrokerClientHostedService.cs:252-298, L320-L370
      • Deliveries use the host-wide token instead of a per-stream linked CTS, so consumers/heartbeats keep running against a disposed stream after a reconnect drop.
      • Fix: Link a per-stream CTS for each stream's deliveries and cancel it when the stream breaks before disposing the stream.
  17. ServerDraining and LeaseExtended gRPC Server Frames Silently Ignored — Spec / Correctness
      • src/ServiceBroker.Net.Client/Transport/IBrokerGrpcTransport.cs:363-368
      • Non-Delivery frames are dropped, so ServerDraining never pauses credit replenishment and LeaseExtended is ignored.
      • Fix: Surface ServerDraining and LeaseExtended from IBrokerConsumeStream to ServiceBrokerClientHostedService.
  18. Stream/Handler Leaks, DateTime.UtcNow, and TimeoutMs Overflow in GrpcBrokerTransport — Correctness / Standards
      • src/ServiceBroker.Net.Client/Transport/IBrokerGrpcTransport.cs:110-125, L247-L252, L281-L299
      • Failed WriteAsync in OpenConsumeStreamAsync leaks call; replaced default SocketsHttpHandler leaks; TimeoutMs overflows int for timeouts > 24.85 days; DateTime.UtcNow bypasses TimeProvider.
      • Fix: Dispose call on write failure, lazily create/dispose default handler, inject TimeProvider, and clamp TimeoutMs to [1, int.MaxValue].
  19. Premature Metrics, Premature Batch Activity Disposal, and Missing MaxBatchPayloadBytes Guard on Atomic ACK — Correctness / Reliability
      • src/ServiceBroker.Net.Client/Runtime/ClientBus.cs:83-120, L230-L267, src/ServiceBroker.Net.Client/Runtime/ClientConsumeContext.cs:236-261, L380-L405
      • Sent/published counters increment before transport commit (over-counting on retries/failures); batch Activity spans close before the batch gRPC call executes; buffered downstream
      sends/publishes don't enforce MaxBatchPayloadBytes.
      • Fix: Record metrics post-commit, span the actual batch transport call, and enforce cumulative MaxBatchPayloadBytes on buffered downstream messages.
  20. ClientRequestClient<TRequest> Skips MessageUpcasterPipeline & Throws ArgumentException on Empty Fault Messages — Correctness / Spec (FR-005)
      • src/ServiceBroker.Net.Client/Runtime/ClientRequestClient.cs:195-213, src/ServiceBroker.Net.Abstractions/Exceptions/ServiceBrokerExceptions.cs:323-337
      • Replies bypass upcasting, and an empty remote exception message causes RequestFaultException's guard to throw ArgumentException.
      • Fix: Run MessageUpcasterPipeline.UpcastIfNeeded on reply envelopes and normalize empty fault messages/types.
  21. SchemaVersion Mismatch on Single-Arg [MessageType], Upcaster Version Math, and Partial _byUrn Registration — Correctness
      • src/ServiceBroker.Net.Abstractions/Protocol/MessageTypeAttribute.cs:18-57, src/ServiceBroker.Net.Abstractions/Protocol/MessageTypeRegistry.cs:200-239,
      src/ServiceBroker.Net.Abstractions/Protocol/SystemTextJsonMessageSerializer.cs:400-406
      • [MessageType("urn:...:v3")] leaves Version = 1; multi-version upcaster jumps compute SchemaVersion = version + hops; failed base/interface registration leaves an orphan in _byUrn.
      • Fix: Parse :v(\d+) from explicit URNs and upcasted target URNs, and roll back _byUrn if base/interface registration fails.
  22. Exponential Retry 0 ms Bug When minInterval == 0 & DLQ Reason Misclassification — Correctness
      • src/ServiceBroker.Net.Client/Configuration/RetryPolicies.cs:196-205, src/ServiceBroker.Net.Client/Runtime/MessageDispatcher.cs:291-293
      • minMs * Math.Pow(2.0, ...) stays 0 ms when minInterval == TimeSpan.Zero and delta == null; an explicitly ignored exception occurring after a prior delayed redelivery is misclassified as
      RetryExhausted instead of NonRetryableException.
      • Fix: Use stepMs (Math.Max(1.0, minMs)) when minMs == 0, and classify as NonRetryableException whenever neither policy allows the exception.