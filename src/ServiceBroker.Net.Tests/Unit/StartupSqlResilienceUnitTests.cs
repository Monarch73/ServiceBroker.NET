using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Security.Authentication;
using Grpc.Core;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Grpc;
using ServiceBroker.Net.Service.Health;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests verifying cross-platform startup SQL error classification, bounded ambiguous-login retries,
/// single-flight startup coordination with quiet EventId 1026/1027 logging, background static reply endpoint
/// attachment, readiness gating, <c>PoolBlockingPeriod=NeverBlock</c>, and gRPC <c>Unavailable</c> mapping.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class StartupSqlResilienceUnitTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    [DataRow(-2)]
    [DataRow(-1)]
    [DataRow(0)]
    [DataRow(2)]
    [DataRow(40)]
    [DataRow(53)]
    [DataRow(64)]
    [DataRow(121)]
    [DataRow(233)]
    [DataRow(258)]
    [DataRow(596)]
    [DataRow(1225)]
    [DataRow(1231)]
    [DataRow(1232)]
    [DataRow(10051)]
    [DataRow(10053)]
    [DataRow(10054)]
    [DataRow(10060)]
    [DataRow(10061)]
    [DataRow(10064)]
    [DataRow(10065)]
    [DataRow(11001)]
    [DataRow(11002)]
    [DataRow(11004)]
    [DataRow(18401)]
    public void CrossPlatformTransientErrors_ClassifyAsTransientAndMapToUnavailable(int sqlErrorNumber)
    {
        var ex = new FakeSqlCodeException(sqlErrorNumber, $"Transient error {sqlErrorNumber}");

        Assert.IsTrue(SqlTransientErrorDetector.IsTransient(ex));
        Assert.IsTrue(SqlTransientErrorDetector.ShouldClearConnectionPool(ex));
        Assert.AreEqual(SqlStartupErrorCategory.TransientConnection, SqlTransientErrorDetector.ClassifyStartupError(ex));

        RpcException? rpcEx = BrokerGrpcService.MapToRpcException(ex);
        Assert.IsNotNull(rpcEx);
        Assert.AreEqual(StatusCode.Unavailable, rpcEx.StatusCode);
    }

    [TestMethod]
    [DataRow(4060)]
    [DataRow(4064)]
    [DataRow(18456)]
    public void AmbiguousLoginErrors_ClassifyAsAmbiguousLoginClearPoolAndMapToUnavailable(int sqlErrorNumber)
    {
        var ex = new FakeSqlCodeException(sqlErrorNumber, $"Login error {sqlErrorNumber} Password=SecretValue123");

        Assert.IsFalse(SqlTransientErrorDetector.IsTransient(ex), "Ambiguous login errors must not be unconditionally transient.");
        Assert.IsTrue(SqlTransientErrorDetector.IsAmbiguousLoginError(ex));
        Assert.IsTrue(SqlTransientErrorDetector.ShouldClearConnectionPool(ex));
        Assert.AreEqual(SqlStartupErrorCategory.AmbiguousLogin, SqlTransientErrorDetector.ClassifyStartupError(ex));

        RpcException? rpcEx = BrokerGrpcService.MapToRpcException(ex);
        Assert.IsNotNull(rpcEx);
        Assert.AreEqual(StatusCode.Unavailable, rpcEx.StatusCode);
        Assert.AreEqual(SqlTransientErrorDetector.SqlUnavailableClientMessage, rpcEx.Status.Detail);
        Assert.DoesNotContain("SecretValue123", rpcEx.Status.Detail, StringComparison.Ordinal);
    }

    [TestMethod]
    [DataRow(-2146893054)] // 0x80090302 SEC_E_UNSUPPORTED_FUNCTION
    [DataRow(-2146893042)] // 0x8009030E SEC_E_NO_CREDENTIALS
    [DataRow(-2146893022)] // 0x80090322 SEC_E_WRONG_PRINCIPAL
    [DataRow(-2146893019)] // 0x80090325 SEC_E_UNTRUSTED_ROOT
    [DataRow(-2146893018)] // 0x80090326 SEC_E_ILLEGAL_MESSAGE
    [DataRow(-2146893017)] // 0x80090327 SEC_E_CERT_UNKNOWN
    [DataRow(-2146893016)] // 0x80090328 SEC_E_CERT_EXPIRED
    [DataRow(-2146893007)] // 0x80090331 SEC_E_ALGORITHM_MISMATCH
    [DataRow(-2146762495)] // 0x800B0101 CERT_E_EXPIRED
    [DataRow(-2146762487)] // 0x800B0109 CERT_E_UNTRUSTEDROOT
    [DataRow(-2146762486)] // 0x800B010A CERT_E_CHAINING
    [DataRow(-2146762484)] // 0x800B010C CERT_E_REVOKED
    [DataRow(-2146762481)] // 0x800B010F CERT_E_CN_NO_MATCH
    [DataRow(-2146762480)] // 0x800B0110 CERT_E_WRONG_USAGE
    public void CertificateAndTlsErrors_EvenWithClass20_AreBoundedAndMapToNeutralUnavailable(int sqlErrorNumber)
    {
        SqlException sqlEx = CreateSqlException(sqlErrorNumber, errorClass: 20, $"TLS failure {sqlErrorNumber} for server.internal");

        Assert.IsTrue(SqlTransientErrorDetector.IsCertificateOrTlsError(sqlEx));
        Assert.IsFalse(SqlTransientErrorDetector.IsTransient(sqlEx), "TLS/cert errors must NOT be classified as unbounded transient even at Class 20.");
        Assert.AreEqual(SqlStartupErrorCategory.AmbiguousLogin, SqlTransientErrorDetector.ClassifyStartupError(sqlEx));
        Assert.IsTrue(SqlTransientErrorDetector.ShouldClearConnectionPool(sqlEx));

        RpcException? rpcEx = BrokerGrpcService.MapToRpcException(sqlEx);
        Assert.IsNotNull(rpcEx);
        Assert.AreEqual(StatusCode.Unavailable, rpcEx.StatusCode);
        Assert.AreEqual(SqlTransientErrorDetector.SqlUnavailableClientMessage, rpcEx.Status.Detail);
        Assert.DoesNotContain("server.internal", rpcEx.Status.Detail, StringComparison.Ordinal);
    }

    [TestMethod]
    public void AuthenticationExceptionInnerException_IsTreatedAsCertificateOrTlsError()
    {
        var ex = new InvalidOperationException("Login failed", new System.Security.Authentication.AuthenticationException("Remote cert invalid"));

        Assert.IsTrue(SqlTransientErrorDetector.IsCertificateOrTlsError(ex));
        Assert.IsFalse(SqlTransientErrorDetector.IsTransient(ex));
        Assert.AreEqual(SqlStartupErrorCategory.AmbiguousLogin, SqlTransientErrorDetector.ClassifyStartupError(ex));
    }

    [TestMethod]
    public async Task NotifyTopologyInitialized_WakesWaitingStartupCoordinatorImmediately()
    {
        var model = TopologyModel.Build(new TopologyOptions());
        var options = new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_ut;",
            SqlReconnectMinDelay = TimeSpan.FromSeconds(15),
            SqlReconnectMaxDelay = TimeSpan.FromSeconds(30),
        };
        var waitingEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var provider = new ScriptedStartupProvider(model, () =>
        {
            waitingEntered.TrySetResult();
            return new FakeSqlCodeException(10061, "Connection refused");
        });
        var logCapture = new RecordingLoggerProvider();
        using var loggerFactory = LoggerFactory.Create(b => b.SetMinimumLevel(LogLevel.Information).AddProvider(logCapture));

        Task<ITopologyModel?> initTask = SqlQueueReceiveLoop.TryInitializeTopologyAsync(
            provider,
            options,
            loggerFactory.CreateLogger("WakeTest"),
            TimeProvider.System,
            TestContext.CancellationToken);

        await waitingEntered.Task.WaitAsync(TimeSpan.FromSeconds(3), TestContext.CancellationToken);
        await Task.Delay(TimeSpan.FromMilliseconds(100), TestContext.CancellationToken);
        Assert.IsTrue(SqlQueueReceiveLoop.IsStartupWaitingForSql(provider));

        var sw = System.Diagnostics.Stopwatch.StartNew();
        SqlQueueReceiveLoop.NotifyTopologyInitialized(provider);
        ITopologyModel? resolved = await initTask.WaitAsync(TimeSpan.FromSeconds(2), TestContext.CancellationToken);
        sw.Stop();

        Assert.AreSame(model, resolved);
        Assert.IsFalse(SqlQueueReceiveLoop.IsStartupWaitingForSql(provider));
        Assert.IsLessThan(1_000, sw.ElapsedMilliseconds, $"Expected immediate wakeup on NotifyTopologyInitialized (took {sw.ElapsedMilliseconds} ms).");
        Assert.IsTrue(logCapture.Entries.Any(static e => e.EventId == ServiceBrokerLogEventIds.BrokerStartupSqlReady));
    }

    [TestMethod]
    public void StartupBackoff_IsCappedAtFiveSecondsEvenWhenSqlReconnectMaxDelayIsHigher()
    {
        Assert.AreEqual(TimeSpan.FromSeconds(5), SqlQueueReceiveLoop.MaxStartupRetryDelay);
    }

    [TestMethod]
    public void Class20SqlExceptionWithUnlistedErrorNumber_IsTreatedAsTransientConnection()
    {
        SqlException sqlEx = CreateSqlException(99999, errorClass: 20, "Synthetic class 20 network error");

        Assert.IsTrue(SqlTransientErrorDetector.IsTransient(sqlEx));
        Assert.IsTrue(SqlTransientErrorDetector.ShouldClearConnectionPool(sqlEx));
        Assert.AreEqual(SqlStartupErrorCategory.TransientConnection, SqlTransientErrorDetector.ClassifyStartupError(sqlEx));

        RpcException? rpcEx = BrokerGrpcService.MapToRpcException(sqlEx);
        Assert.IsNotNull(rpcEx);
        Assert.AreEqual(StatusCode.Unavailable, rpcEx.StatusCode);
    }

    [TestMethod]
    [DataRow(229)]
    [DataRow(297)]
    [DataRow(300)]
    [DataRow(208)]
    [DataRow(547)]
    [DataRow(2627)]
    public void NonTransientSqlErrors_ClassifyAsPermanentAndDoNotMapToUnavailable(int sqlErrorNumber)
    {
        var ex = new FakeSqlCodeException(sqlErrorNumber, $"Permanent SQL error {sqlErrorNumber}");

        Assert.AreEqual(SqlStartupErrorCategory.Permanent, SqlTransientErrorDetector.ClassifyStartupError(ex));
        Assert.IsFalse(SqlTransientErrorDetector.IsTransient(ex));
        Assert.IsFalse(SqlTransientErrorDetector.ShouldClearConnectionPool(ex));
        Assert.IsNull(BrokerGrpcService.MapToRpcException(ex));
    }

    [TestMethod]
    public void DomainConfigurationErrors_ClassifyAsPermanent()
    {
        Exception[] permanentErrors =
        [
            new ServiceBrokerConfigurationException("bad config"),
            new TopologyValidationException("missing", ["QUEUE:[sb].[q_orders]"]),
            new IncompatibleSchemaVersionException(9, 6),
            new ServiceBrokerNotEnabledException("OrdersDb"),
            new ServiceBrokerUnsupportedEngineException(5, "Azure SQL DB"),
            new ObjectDisposedException("SemaphoreSlim"),
        ];

        foreach (Exception ex in permanentErrors)
        {
            Assert.AreEqual(SqlStartupErrorCategory.Permanent, SqlTransientErrorDetector.ClassifyStartupError(ex), ex.GetType().Name);
        }
    }

    [TestMethod]
    public async Task SingleFlightStartupCoordinator_LogsOneWarningNoStackTraceAndOneReadyInfoAcrossFiveWaiters()
    {
        var model = TopologyModel.Build(new TopologyOptions());
        var logCapture = new RecordingLoggerProvider();
        using var loggerFactory = LoggerFactory.Create(b => b.SetMinimumLevel(LogLevel.Debug).AddProvider(logCapture));
        ILogger logger = loggerFactory.CreateLogger("StartupUnitTest");
        var options = new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_ut;",
            SqlReconnectMinDelay = TimeSpan.FromMilliseconds(15),
            SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(30),
            SqlStartupLoginRetryTimeout = TimeSpan.FromSeconds(10),
        };

        int calls = 0;
        var provider = new ScriptedStartupProvider(model, () =>
        {
            int n = Interlocked.Increment(ref calls);
            return n <= 3
                ? new FakeSqlCodeException(10061, "Connection refused Password=TopSecretPassword99")
                : null;
        });

        Task<ITopologyModel?>[] waiters = Enumerable.Range(0, 5)
            .Select(_ => SqlQueueReceiveLoop.TryInitializeTopologyAsync(provider, options, logger, TimeProvider.System, TestContext.CancellationToken))
            .ToArray();

        ITopologyModel?[] results = await Task.WhenAll(waiters);

        Assert.IsTrue(results.All(r => ReferenceEquals(r, model)));
        Assert.AreEqual(4, calls, "Single-flight startup must invoke InitializeAsync strictly once per attempt across all waiters.");

        var waitLogs = logCapture.Entries.Where(static e => e.EventId == ServiceBrokerLogEventIds.BrokerStartupWaitingForSql).ToList();
        Assert.AreEqual(1, waitLogs.Count, "Expected exactly one EventId 1026 warning across all retries and waiters.");
        Assert.AreEqual(LogLevel.Warning, waitLogs[0].Level);
        Assert.IsNull(waitLogs[0].Exception, "EventId 1026 must omit the Exception object to avoid stack trace spam.");
        Assert.DoesNotContain("TopSecretPassword99", waitLogs[0].Message, StringComparison.Ordinal);

        var readyLogs = logCapture.Entries.Where(static e => e.EventId == ServiceBrokerLogEventIds.BrokerStartupSqlReady).ToList();
        Assert.AreEqual(1, readyLogs.Count, "Expected exactly one EventId 1027 ready info log.");
        Assert.AreEqual(LogLevel.Information, readyLogs[0].Level);
    }

    [TestMethod]
    public async Task AmbiguousLoginRetry_TimesOutWithClearErrorAndResetsClockAfterTransientConnectionError()
    {
        var model = TopologyModel.Build(new TopologyOptions());
        var options = new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_ut;",
            SqlReconnectMinDelay = TimeSpan.FromMilliseconds(1),
            SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(5),
            SqlStartupLoginRetryTimeout = TimeSpan.FromSeconds(5),
        };

        // 1. Timeout exceeded -> throws clear redacted ServiceBrokerConfigurationException
        var timeoutClock = new AdvancingTimeProvider(TimeSpan.FromSeconds(2));
        var failingLoginProvider = new ScriptedStartupProvider(
            model,
            () => new FakeSqlCodeException(18456, "Login failed Password=SuperSecretPassword42"));

        ServiceBrokerConfigurationException ex = await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(() =>
            SqlQueueReceiveLoop.TryInitializeTopologyAsync(
                failingLoginProvider,
                options,
                new RecordingLoggerProvider().CreateLogger("ut"),
                timeoutClock,
                TestContext.CancellationToken));

        Assert.Contains("18456", ex.Message, StringComparison.Ordinal);
        Assert.Contains("SqlStartupLoginRetryTimeout", ex.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("SuperSecretPassword42", ex.Message, StringComparison.Ordinal);

        // 2. Ambiguous login followed by transient network error resets login timer, then succeeds on brief 4060
        var resetClock = new AdvancingTimeProvider(TimeSpan.FromSeconds(3));
        int step = 0;
        var recoveringProvider = new ScriptedStartupProvider(model, () =>
        {
            step++;
            return step switch
            {
                1 => new FakeSqlCodeException(4060, "Cannot open db"),
                2 => new FakeSqlCodeException(1225, "Connection refused"),
                3 => new FakeSqlCodeException(4060, "Cannot open db while starting"),
                _ => null,
            };
        });

        ITopologyModel? resolved = await SqlQueueReceiveLoop.TryInitializeTopologyAsync(
            recoveringProvider,
            options,
            new RecordingLoggerProvider().CreateLogger("ut"),
            resetClock,
            TestContext.CancellationToken);

        Assert.AreSame(model, resolved);
        Assert.AreEqual(4, step);
    }

    [TestMethod]
    public async Task ReplyEndpointManager_StaticEndpointAttachesInBackground_FailsEarlyRequestsWithUnavailable_AndStopsPromptly()
    {
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_ut;",
            ProvisioningMode = ProvisioningMode.ValidateOnly,
            ReplyEndpointName = "static-bg",
            SqlReconnectMinDelay = TimeSpan.FromMilliseconds(20),
            SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(50),
        });
        TopologyModel model = TopologyModel.Build(options.Value.ToTopologyOptions());

        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var provider = new ScriptedStartupProvider(model, () =>
            gate.Task.IsCompleted
                ? null
                : new FakeSqlCodeException(1225, "SQL refused"));

        var replyWorker = new ReplyReceiveWorker(
            new NoOpTransactionFactory(),
            new NoOpTransport(),
            options,
            new SystemTextJsonMessageSerializer(),
            new ServiceBrokerSystemMessageHandler(new NoOpTransport()),
            new PendingRequestRegistry(),
            Microsoft.Extensions.Logging.Abstractions.NullLogger<ReplyReceiveWorker>.Instance);

        using var manager = new ReplyEndpointManager(
            provider,
            new NoOpDynamicReplyStore(),
            options,
            replyWorker,
            new PendingRequestRegistry(),
            Microsoft.Extensions.Logging.Abstractions.NullLogger<ReplyEndpointManager>.Instance);

        var startSw = System.Diagnostics.Stopwatch.StartNew();
        await manager.StartAsync(TestContext.CancellationToken);
        startSw.Stop();
        Assert.IsLessThan(500, startSw.ElapsedMilliseconds, "StartAsync must return immediately without blocking Kestrel.");

        await Task.Delay(TimeSpan.FromMilliseconds(80), TestContext.CancellationToken);
        await Assert.ThrowsExactlyAsync<BrokerUnavailableException>(() => manager.EnsureInitializedAsync(TestContext.CancellationToken));

        var stopSw = System.Diagnostics.Stopwatch.StartNew();
        await manager.StopAsync(TestContext.CancellationToken);
        stopSw.Stop();
        Assert.IsLessThan(1_000, stopSw.ElapsedMilliseconds, "StopAsync must complete promptly while startup retry is active.");

        // Permanent error must fault ExecuteTask so host stops immediately.
        var permanentProvider = new ScriptedStartupProvider(model, () => new TopologyValidationException("Missing.", ["QUEUE:[sb].[q_reply_static_bg]"]));
        using var permanentManager = new ReplyEndpointManager(
            permanentProvider,
            new NoOpDynamicReplyStore(),
            options,
            replyWorker,
            new PendingRequestRegistry(),
            Microsoft.Extensions.Logging.Abstractions.NullLogger<ReplyEndpointManager>.Instance);

        await permanentManager.StartAsync(TestContext.CancellationToken);
        await Assert.ThrowsExactlyAsync<TopologyValidationException>(async () =>
            await (permanentManager.ExecuteTask ?? Task.CompletedTask).WaitAsync(TimeSpan.FromSeconds(3), TestContext.CancellationToken));
        await permanentManager.StopAsync(TestContext.CancellationToken);
    }

    [TestMethod]
    public async Task ServiceBrokerHealthCheck_StaysUnhealthyUntilTopologyAndStaticReplyEndpointAreInitialized()
    {
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_ut;",
            ProvisioningMode = ProvisioningMode.ValidateOnly,
            ReplyEndpointName = "static-hc",
        });
        TopologyModel model = TopologyModel.Build(options.Value.ToTopologyOptions());
        var provider = new ScriptedStartupProvider(model, static () => null);
        var catalog = new HealthyCatalogStore();
        using var pipelineState = new ReceivePipelineState(options);
        var lifetime = new StubHostLifetime();
        var replyHost = new MutableReplyEndpointHost();

        var hc = new ServiceBrokerHealthCheck(provider, catalog, pipelineState, lifetime, replyEndpointHost: replyHost);

        // 1. Topology not initialized -> Unhealthy without calling SQL catalog
        HealthCheckResult initPending = await hc.CheckHealthAsync(new HealthCheckContext(), TestContext.CancellationToken);
        Assert.AreEqual(HealthStatus.Unhealthy, initPending.Status);
        Assert.Contains("initializing", initPending.Description ?? string.Empty, StringComparison.OrdinalIgnoreCase);
        Assert.AreEqual(0, catalog.ReadCount);

        // 2. Topology initialized, static reply endpoint not yet attached -> Unhealthy
        await provider.InitializeAsync(TestContext.CancellationToken);
        HealthCheckResult replyPending = await hc.CheckHealthAsync(new HealthCheckContext(), TestContext.CancellationToken);
        Assert.AreEqual(HealthStatus.Unhealthy, replyPending.Status);
        Assert.Contains("reply endpoint", replyPending.Description ?? string.Empty, StringComparison.OrdinalIgnoreCase);
        Assert.AreEqual(0, catalog.ReadCount);

        // 3. Both ready -> Healthy
        replyHost.ReplyServiceUri = model.StaticReplyServiceUri;
        HealthCheckResult ready = await hc.CheckHealthAsync(new HealthCheckContext(), TestContext.CancellationToken);
        Assert.AreEqual(HealthStatus.Healthy, ready.Status);
        Assert.AreEqual(1, catalog.ReadCount);
    }

    [TestMethod]
    public void SqlConnectionFactory_PreservesExactConnectionStringPoolIdentity()
    {
        const string original = "Server=127.0.0.1,1433;Database=sb_ut;User Id=sa;Password=abc;";
        var defaultFactory = new SqlConnectionFactory(original);
        Assert.AreEqual(original, GetPrivateConnectionString(defaultFactory));

        const string explicitBlocking = "Server=127.0.0.1,1433;Database=sb_ut;User Id=sa;Password=abc;Pool Blocking Period=AlwaysBlock;";
        var explicitFactory = new SqlConnectionFactory(explicitBlocking);
        Assert.AreEqual(explicitBlocking, GetPrivateConnectionString(explicitFactory));
    }

    [TestMethod]
    public void SqlServerTransportOptionsValidator_ValidatesSqlStartupLoginRetryTimeout()
    {
        var validator = new SqlServerTransportOptionsValidator();
        var defaults = new SqlServerTransportOptions { ConnectionString = "Server=localhost;Database=sb_ut;" };
        Assert.AreEqual(TimeSpan.FromSeconds(60), defaults.SqlStartupLoginRetryTimeout);
        Assert.IsTrue(validator.Validate(null, defaults).Succeeded);

        defaults.SqlStartupLoginRetryTimeout = TimeSpan.Zero;
        Assert.IsTrue(validator.Validate(null, defaults).Succeeded);

        defaults.SqlStartupLoginRetryTimeout = TimeSpan.FromSeconds(-1);
        Assert.IsTrue(validator.Validate(null, defaults).Failed);
    }

    [TestMethod]
    public void FormatSafeSummary_TlsErrorWithInnerAuthenticationException_IncludesScrubbedSingleLineBoundedReason()
    {
        const string outerMessage =
            "A connection was successfully established with the server, but then an error occurred during the pre-login handshake. (provider: TCP Provider, error: 35 - An internal exception was caught)";
        var directInner = new AuthenticationException("Certificate name mismatch\r\nPassword=SuperSecret123;\nExtra detail");
        var directEx = new FakeSqlCodeException(0, outerMessage, directInner);

        string directSummary = SqlTransientErrorDetector.FormatSafeSummary(directEx);
        Assert.Contains("Certificate name mismatch", directSummary, StringComparison.Ordinal);
        Assert.DoesNotContain("SuperSecret123", directSummary, StringComparison.Ordinal);
        Assert.DoesNotContain('\r', directSummary);
        Assert.DoesNotContain('\n', directSummary);

        // gRPC client error must remain strictly neutral and never expose the certificate reason.
        RpcException? rpcEx = BrokerGrpcService.MapToRpcException(directEx);
        Assert.IsNotNull(rpcEx);
        Assert.AreEqual(StatusCode.Unavailable, rpcEx.StatusCode);
        Assert.AreEqual(SqlTransientErrorDetector.SqlUnavailableClientMessage, rpcEx.Status.Detail);
        Assert.DoesNotContain("Certificate name mismatch", rpcEx.Status.Detail, StringComparison.Ordinal);

        // Long inner TLS reason must be truncated to a bounded length and stay single-line.
        string longReason = "RemoteCertificateChainErrors " + new string('x', 400) + "\r\ntail";
        var longEx = new FakeSqlCodeException(0, outerMessage, new AuthenticationException(longReason));
        string longSummary = SqlTransientErrorDetector.FormatSafeSummary(longEx);
        Assert.Contains("RemoteCertificateChainErrors", longSummary, StringComparison.Ordinal);
        Assert.Contains("...", longSummary, StringComparison.Ordinal);
        Assert.DoesNotContain('\r', longSummary);
        Assert.DoesNotContain('\n', longSummary);
        Assert.IsLessThan(outerMessage.Length + 320, longSummary.Length);

        // Nested inner AuthenticationException must still be surfaced.
        var nestedEx = new FakeSqlCodeException(
            0,
            outerMessage,
            new IOException("Wrapper failure", new AuthenticationException("The remote certificate is invalid: NotTimeValid")));
        string nestedSummary = SqlTransientErrorDetector.FormatSafeSummary(nestedEx);
        Assert.Contains("NotTimeValid", nestedSummary, StringComparison.Ordinal);

        // Non-TLS SQL errors must not append unrelated inner exception messages.
        var nonTlsEx = new FakeSqlCodeException(53, "Network error", new InvalidOperationException("Internal secret detail"));
        string nonTlsSummary = SqlTransientErrorDetector.FormatSafeSummary(nonTlsEx);
        Assert.DoesNotContain("Internal secret detail", nonTlsSummary, StringComparison.Ordinal);
    }

    private static string GetPrivateConnectionString(SqlConnectionFactory factory)
    {
        FieldInfo field = typeof(SqlConnectionFactory).GetField("_connectionString", BindingFlags.Instance | BindingFlags.NonPublic)!;
        return (string)field.GetValue(factory)!;
    }

    private static SqlException CreateSqlException(int errorNumber, byte errorClass, string message)
    {
        ConstructorInfo sqlErrorCtor = typeof(SqlError)
            .GetConstructors(BindingFlags.NonPublic | BindingFlags.Instance)
            .OrderByDescending(static c => c.GetParameters().Length)
            .First(static c =>
            {
                ParameterInfo[] p = c.GetParameters();
                return p.Length >= 8 && p[0].ParameterType == typeof(int) && p[1].ParameterType == typeof(byte) && p[2].ParameterType == typeof(byte);
            });
        object?[] args = new object?[sqlErrorCtor.GetParameters().Length];
        args[0] = errorNumber;
        args[1] = (byte)0;
        args[2] = errorClass;
        args[3] = "server";
        args[4] = message;
        args[5] = "proc";
        args[6] = 1;
        args[7] = 0;
        var error = (SqlError)sqlErrorCtor.Invoke(args);

        var collection = (SqlErrorCollection)Activator.CreateInstance(typeof(SqlErrorCollection), nonPublic: true)!;
        typeof(SqlErrorCollection).GetMethod("Add", BindingFlags.NonPublic | BindingFlags.Instance)!.Invoke(collection, [error]);

        MethodInfo createEx = typeof(SqlException).GetMethod(
            "CreateException",
            BindingFlags.NonPublic | BindingFlags.Static,
            null,
            [typeof(SqlErrorCollection), typeof(string)],
            null)!;
        return (SqlException)createEx.Invoke(null, [collection, "16.0.0"])!;
    }

    private sealed class FakeSqlCodeException(int sqlErrorNumber, string message, Exception? innerException = null)
        : Exception(message, innerException), ISqlErrorCodeProvider
    {
        public int SqlErrorNumber => sqlErrorNumber;
    }

    private sealed class ScriptedStartupProvider(ITopologyModel model, Func<Exception?> onInitialize) : ITopologyStateProvider
    {
        private volatile bool _initialized;

        public string ServiceInstanceId => "startup-ut";
        public ITopologyModel CurrentModel => model;
        public bool IsInitialized => _initialized;

        public Task InitializeAsync(CancellationToken cancellationToken = default)
        {
            if (onInitialize() is { } ex)
            {
                return Task.FromException(ex);
            }

            _initialized = true;
            return Task.CompletedTask;
        }

        public Task<EndpointTopologyModel> RegisterEndpointAsync(string endpointName, bool enableNativePoisonHandling = false, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public string ResolveTargetServiceUri(string endpointName) => throw new NotSupportedException();

        public bool TryExtractEndpointName(string serviceUri, [NotNullWhen(true)] out string? endpointName) =>
            TopologyModel.TryExtractEndpointSlugFromServiceUri(serviceUri, out endpointName);
    }

    private sealed class AdvancingTimeProvider(TimeSpan stepPerElapsedRead) : TimeProvider
    {
        private long _ticks;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp()
        {
            long current = Interlocked.Add(ref _ticks, stepPerElapsedRead.Ticks);
            return current;
        }

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period) =>
            new ImmediateTimer(callback, state);

        private sealed class ImmediateTimer : ITimer
        {
            public ImmediateTimer(TimerCallback callback, object? state) =>
                ThreadPool.QueueUserWorkItem(_ => callback(state));

            public bool Change(TimeSpan dueTime, TimeSpan period) => true;
            public void Dispose()
            {
            }
            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }

    private sealed class RecordingLoggerProvider : ILoggerProvider
    {
        public ConcurrentQueue<(LogLevel Level, int EventId, string Message, Exception? Exception)> Entries { get; } = new();
        public ILogger CreateLogger(string categoryName) => new RecordingLogger(Entries);
        public void Dispose()
        {
        }

        private sealed class RecordingLogger(ConcurrentQueue<(LogLevel, int, string, Exception?)> entries) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter) =>
                entries.Enqueue((logLevel, eventId.Id, formatter(state, exception), exception));
        }
    }

    private sealed class StubHostLifetime : IHostApplicationLifetime
    {
        public CancellationToken ApplicationStarted => CancellationToken.None;
        public CancellationToken ApplicationStopping => CancellationToken.None;
        public CancellationToken ApplicationStopped => CancellationToken.None;
        public void StopApplication()
        {
        }
    }

    private sealed class MutableReplyEndpointHost : IReplyEndpointHost
    {
        public string? ReplyQueueName { get; set; }
        public string? ReplyServiceUri { get; set; }
        public bool IsDynamicReplyEndpoint => false;
        public Task<string> EnsureInitializedAsync(CancellationToken cancellationToken = default) =>
            Task.FromResult(ReplyServiceUri ?? string.Empty);
    }

    private sealed class HealthyCatalogStore : IBrokerCatalogStore
    {
        private int _readCount;
        public int ReadCount => Volatile.Read(ref _readCount);
        public string TargetDescription => "ut/db";

        public Task<BrokerReadinessCatalogSnapshot> ReadReadinessSnapshotAsync(
            string schemaName,
            bool checkTransmissionQueue,
            bool checkDeadLetterDepth,
            CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _readCount);
            return Task.FromResult(new BrokerReadinessCatalogSnapshot(
                IsBrokerEnabled: true,
                QueueStatuses: new Dictionary<string, bool>(StringComparer.OrdinalIgnoreCase),
                TransmissionQueueStats: null,
                DeadLetterQueueDepth: null));
        }

        public Task<BrokerDiagnosticsCatalogSnapshot> ReadDiagnosticsSnapshotAsync(
            string schemaName,
            int maxTransmissionQueueErrors,
            CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
    }

    private sealed class NoOpDynamicReplyStore : IDynamicReplyTopologyStore
    {
        public Task CreateDynamicReplyEndpointAsync(string schemaName, string queueName, string serviceUri, string contractUri, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task TryDropDynamicReplyEndpointAsync(string schemaName, string queueName, string serviceUri, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class NoOpTransactionFactory : IBrokerTransactionFactory
    {
        public ValueTask<IBrokerConnectionSession> OpenSessionAsync(bool ensureXactAbortOff = false, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public ValueTask<IBrokerTransactionContext> BeginAutonomousTransactionAsync(CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task ExecuteAutonomousAsync(Func<IBrokerTransactionContext, CancellationToken, Task> action, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<TResult> ExecuteAutonomousAsync<TResult>(Func<IBrokerTransactionContext, CancellationToken, Task<TResult>> action, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
    }

    private sealed class NoOpTransport : IServiceBrokerTransport
    {
        public Task<Guid> BeginDialogAsync(IBrokerTransactionContext transaction, string fromService, string toService, string contract, bool enableEncryption = false, int? lifetimeSeconds = null, string? brokerInstanceSpecifier = null, Guid? relatedConversationGroupId = null, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task SendAsync(IBrokerTransactionContext transaction, Guid conversationHandle, string messageType, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task SendMulticastAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, string messageType, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(IBrokerTransactionContext transaction, string schemaName, string queueName, int batchSize = 1, int waitTimeoutMs = 5000, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task BeginConversationTimerAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int timeoutSeconds, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task EndConversationAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int? errorCode = null, string? errorDescription = null, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
    }
}
