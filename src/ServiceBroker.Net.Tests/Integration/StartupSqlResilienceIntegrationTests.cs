using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Text.Json;
using Grpc.Core;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Health;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Management;
using ServiceBroker.Net.Service.Security;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Tests.Fixtures;

namespace ServiceBroker.Net.Tests.Integration;

/// <summary>
/// Integration tests verifying startup SQL Server resilience across refused, silent, and unknown-host failures,
/// delayed SQL Server availability (with and without static <c>ReplyEndpointName</c>), permanent validation errors,
/// and prompt shutdown while waiting for SQL Server.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed class StartupSqlResilienceIntegrationTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    [DataRow("refused")]
    [DataRow("silent")]
    [DataRow("unknown-host")]
    public async Task Startup_RefusedSilentAndUnknownHost_KeepsHostRunningWithLive200AndReady503AndShutsDownQuickly(string scenario)
    {
        CancellationToken ct = TestContext.CancellationToken;
        using TcpListener? silentListener = scenario == "silent" ? StartSilentTcpListener() : null;
        string connectionString = scenario switch
        {
            "refused" => BuildConnectionString($"127.0.0.1,{GetUnusedLoopbackPort()}", connectTimeoutSeconds: 1),
            "silent" => BuildConnectionString($"127.0.0.1,{((IPEndPoint)silentListener!.LocalEndpoint).Port}", connectTimeoutSeconds: 1),
            "unknown-host" => BuildConnectionString("nonexistent-sb-startup-test.invalid,1433", connectTimeoutSeconds: 1),
            _ => throw new ArgumentOutOfRangeException(nameof(scenario), scenario, null),
        };

        using var logCapture = new LogCaptureProvider();
        await using StartupHost host = await StartupHost.StartAsync(
            connectionString,
            opt =>
            {
                opt.ProvisioningMode = ProvisioningMode.AutoCreate;
                opt.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(100);
                opt.SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(300);
                opt.Endpoints.Add(new EndpointTopologyDefinition("startup-ep"));
            },
            logCapture,
            ct);

        await Task.Delay(TimeSpan.FromSeconds(3), ct);

        Assert.IsFalse(host.Lifetime.ApplicationStopping.IsCancellationRequested, $"Host stopped itself during '{scenario}' SQL outage.");
        Assert.AreEqual(HttpStatusCode.OK, await host.GetStatusAsync("/health/live", ct), "/health/live must return 200 OK while waiting for SQL.");
        Assert.AreEqual(HttpStatusCode.ServiceUnavailable, await host.GetStatusAsync("/health/ready", ct), "/health/ready must return 503 while waiting for SQL.");

        var stopSw = System.Diagnostics.Stopwatch.StartNew();
        await host.StopAsync();
        stopSw.Stop();
        Assert.IsLessThan(3_000, stopSw.ElapsedMilliseconds, $"Shutdown during '{scenario}' retry took too long ({stopSw.ElapsedMilliseconds} ms).");

        var waitWarnings = logCapture.Entries
            .Where(static e => e.EventId == ServiceBrokerLogEventIds.BrokerStartupWaitingForSql)
            .ToList();
        Assert.AreEqual(1, waitWarnings.Count, $"Expected exactly one EventId 1026 startup wait warning for '{scenario}'.");
        Assert.IsNull(waitWarnings[0].Exception, "Startup wait warning must not emit a stack trace exception object.");
    }

    [TestMethod]
    [DataRow(false)]
    [DataRow(true)]
    public async Task Startup_SqlBecomesReachableLater_BecomesReadyWithoutRestartAndDeliversMessage(bool useStaticReplyEndpoint)
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        var realBuilder = new SqlConnectionStringBuilder(testDb.ConnectionString);
        (string realHost, int realPort) = ParseDataSource(realBuilder.DataSource);
        int proxyPort = GetUnusedLoopbackPort();
        var proxyBuilder = new SqlConnectionStringBuilder(testDb.ConnectionString)
        {
            DataSource = $"127.0.0.1,{proxyPort}",
            ConnectTimeout = 2,
        };

        using var logCapture = new LogCaptureProvider();
        using var proxy = new ControllableTcpProxy(proxyPort, realHost, realPort);

        await using StartupHost host = await StartupHost.StartAsync(
            proxyBuilder.ConnectionString,
            opt =>
            {
                opt.ProvisioningMode = ProvisioningMode.AutoCreate;
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(150);
                opt.SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(500);
                if (useStaticReplyEndpoint)
                {
                    opt.ReplyEndpointName = "delayed-rep";
                }

                opt.Endpoints.Add(new EndpointTopologyDefinition("delayed-ep"));
            },
            logCapture,
            ct);

        await Task.Delay(TimeSpan.FromSeconds(4), ct);
        Assert.IsFalse(host.Lifetime.ApplicationStopping.IsCancellationRequested, "Host must remain running while SQL proxy port is closed.");
        Assert.AreEqual(HttpStatusCode.OK, await host.GetStatusAsync("/health/live", ct));
        Assert.AreEqual(HttpStatusCode.ServiceUnavailable, await host.GetStatusAsync("/health/ready", ct));

        if (useStaticReplyEndpoint)
        {
            var serializer = new SystemTextJsonMessageSerializer();
            Guid reqId = Guid.CreateVersion7();
            ReadOnlyMemory<byte> reqBytes = serializer.SerializeEnvelope(new MessageEnvelope
            {
                EnvelopeVersion = MessageEnvelope.CurrentVersion,
                MessageId = reqId,
                MessageType = "urn:message:it-startup:rpc:v1",
                MessageTypes = ["urn:message:it-startup:rpc:v1"],
                SentAt = DateTimeOffset.UtcNow,
                SourceService = "//servicebroker.net/services/broker/bus",
                ContentType = serializer.ContentType,
                Payload = serializer.SerializePayload(new StartupRpcRequest("early"), typeof(StartupRpcRequest)),
            });
            using var transport = new ServiceBroker.Net.Client.Transport.GrpcBrokerTransport(new ServiceBrokerClientOptions
            {
                ServiceAddress = host.GrpcAddress,
            });
            BrokerUnavailableException earlyEx = await Assert.ThrowsExactlyAsync<BrokerUnavailableException>(async () =>
                await transport.RequestAsync(
                    "delayed-ep",
                    reqId,
                    reqBytes,
                    TimeSpan.FromSeconds(2),
                    ct));
            Assert.IsInstanceOfType<RpcException>(earlyEx.InnerException);
            Assert.AreEqual(StatusCode.Unavailable, ((RpcException)earlyEx.InnerException).StatusCode, "Early Request while static reply endpoint is attaching must return Unavailable.");
        }

        // Open TCP proxy -> SQL Server 2022 becomes reachable without restarting the service.
        proxy.Start();

        var readySw = System.Diagnostics.Stopwatch.StartNew();
        await host.WaitForReadyAsync(TimeSpan.FromSeconds(6), ct);
        readySw.Stop();
        TestContext.WriteLine($"[STARTUP-RECOVERY staticReply={useStaticReplyEndpoint}] ready_ms={readySw.ElapsedMilliseconds}");

        Assert.AreEqual(1, logCapture.Entries.Count(static e => e.EventId == ServiceBrokerLogEventIds.BrokerStartupWaitingForSql), "Expected exactly one EventId 1026 wait warning across all workers.");
        await WaitForLogPredicateAsync(
            logCapture,
            static e => e.EventId == ServiceBrokerLogEventIds.BrokerStartupSqlReady,
            TimeSpan.FromSeconds(3),
            ct);
        Assert.AreEqual(1, logCapture.Entries.Count(static e => e.EventId == ServiceBrokerLogEventIds.BrokerStartupSqlReady), "Expected exactly one EventId 1027 ready information log on recovery.");

        var capture = new MessageCapture();
        using IHost clientHost = BuildClientHost(host.GrpcAddress, $"it-startup-{useStaticReplyEndpoint}", capture, cfg =>
        {
            cfg.ReceiveEndpoint("delayed-ep", ep => ep.ConfigureConsumer<StartupPingConsumer>());
        });

        await clientHost.StartAsync(ct);
        try
        {
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            ISendEndpoint ep = await bus.GetSendEndpointAsync("delayed-ep", ct);
            await ep.SendAsync(new StartupPing("hello-after-delay"), ct);
            await capture.Received.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);
            Assert.AreEqual("hello-after-delay", capture.LastValue);

            if (useStaticReplyEndpoint)
            {
                IRequestClient<StartupRpcRequest> reqClient = bus.CreateRequestClient<StartupRpcRequest>("delayed-ep", TimeSpan.FromSeconds(10));
                Response<StartupPong> reply = await reqClient.GetResponseAsync<StartupPong>(new StartupRpcRequest("rpc-after-delay"), ct);
                Assert.AreEqual("echo:rpc-after-delay", reply.Message.Value);
            }
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task Startup_PermanentTopologyValidationError_StopsHostImmediately()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        using var logCapture = new LogCaptureProvider();
        var sw = System.Diagnostics.Stopwatch.StartNew();
        await using StartupHost host = await StartupHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ProvisioningMode = ProvisioningMode.ValidateOnly;
                opt.Endpoints.Add(new EndpointTopologyDefinition("missing-topology-ep"));
            },
            logCapture,
            ct);

        var stoppingTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using CancellationTokenRegistration reg = host.Lifetime.ApplicationStopping.Register(() => stoppingTcs.TrySetResult());
        await stoppingTcs.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
        sw.Stop();
        TestContext.WriteLine($"[STARTUP-PERMANENT] stopped_ms={sw.ElapsedMilliseconds}");
    }

    [TestMethod]
    [DataRow("wrong-password", 18456)]
    [DataRow("missing-database", 4060)]
    public async Task Startup_WrongPasswordAndMissingDatabase_StopHostAfterLoginRetryTimeout(string scenario, int expectedSqlError)
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        var builder = new SqlConnectionStringBuilder(testDb.ConnectionString)
        {
            ConnectTimeout = 2,
        };
        if (scenario == "wrong-password")
        {
            builder.Password = "WrongPassword!99999";
        }
        else
        {
            builder.InitialCatalog = "sb_definitely_missing_db_12345";
        }

        using var logCapture = new LogCaptureProvider();
        var sw = System.Diagnostics.Stopwatch.StartNew();
        await using StartupHost host = await StartupHost.StartAsync(
            builder.ConnectionString,
            opt =>
            {
                opt.ProvisioningMode = ProvisioningMode.AutoCreate;
                opt.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(200);
                opt.SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(400);
                opt.SqlStartupLoginRetryTimeout = TimeSpan.FromSeconds(2);
                opt.Endpoints.Add(new EndpointTopologyDefinition("login-timeout-ep"));
            },
            logCapture,
            ct);

        Assert.AreEqual(HttpStatusCode.OK, await host.GetStatusAsync("/health/live", ct));
        Assert.AreEqual(HttpStatusCode.ServiceUnavailable, await host.GetStatusAsync("/health/ready", ct));

        var stoppingTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using CancellationTokenRegistration reg = host.Lifetime.ApplicationStopping.Register(() => stoppingTcs.TrySetResult());
        await stoppingTcs.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);
        sw.Stop();

        TestContext.WriteLine($"[STARTUP-LOGIN-TIMEOUT scenario={scenario}] stopped_ms={sw.ElapsedMilliseconds}");
        Assert.IsGreaterThanOrEqualTo(1_500, sw.ElapsedMilliseconds, $"Host should wait roughly SqlStartupLoginRetryTimeout before failing '{scenario}' (stopped in {sw.ElapsedMilliseconds} ms).");
        await WaitForLogPredicateAsync(
            logCapture,
            e =>
                (e.Message.Contains("SqlStartupLoginRetryTimeout", StringComparison.Ordinal)
                    && e.Message.Contains(expectedSqlError.ToString(CultureInfo.InvariantCulture), StringComparison.Ordinal))
                || (e.Exception is ServiceBrokerConfigurationException cfgEx
                    && cfgEx.Message.Contains("SqlStartupLoginRetryTimeout", StringComparison.Ordinal)
                    && cfgEx.Message.Contains(expectedSqlError.ToString(CultureInfo.InvariantCulture), StringComparison.Ordinal)),
            TimeSpan.FromSeconds(2),
            ct);
    }

    [TestMethod]
    public async Task Startup_UntrustedServerCertificate_StopsHostAfterLoginRetryTimeout()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        var builder = new SqlConnectionStringBuilder(testDb.ConnectionString)
        {
            Encrypt = SqlConnectionEncryptOption.Mandatory,
            TrustServerCertificate = false,
            ConnectTimeout = 2,
        };

        using var logCapture = new LogCaptureProvider();
        var sw = System.Diagnostics.Stopwatch.StartNew();
        await using StartupHost host = await StartupHost.StartAsync(
            builder.ConnectionString,
            opt =>
            {
                opt.ProvisioningMode = ProvisioningMode.AutoCreate;
                opt.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(150);
                opt.SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(300);
                opt.SqlStartupLoginRetryTimeout = TimeSpan.FromSeconds(2);
                opt.Endpoints.Add(new EndpointTopologyDefinition("tls-ep"));
            },
            logCapture,
            ct);

        var stoppingTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using CancellationTokenRegistration reg = host.Lifetime.ApplicationStopping.Register(() => stoppingTcs.TrySetResult());
        await stoppingTcs.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);
        sw.Stop();

        TestContext.WriteLine($"[STARTUP-TLS-TIMEOUT] stopped_ms={sw.ElapsedMilliseconds}");
        await WaitForLogPredicateAsync(
            logCapture,
            static e =>
                (e.Message.Contains("SqlStartupLoginRetryTimeout", StringComparison.Ordinal)
                    && e.Message.Contains("-2146893019", StringComparison.Ordinal))
                || (e.Exception is ServiceBrokerConfigurationException cfgEx
                    && cfgEx.Message.Contains("SqlStartupLoginRetryTimeout", StringComparison.Ordinal)
                    && cfgEx.Message.Contains("-2146893019", StringComparison.Ordinal)),
            TimeSpan.FromSeconds(2),
            ct);
    }

    [TestMethod]
    public async Task GrpcClient_SqlUnavailableError_ReceivesNeutralTextWhileServerLogsDetails()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        const string secretMissingDb = "sb_secret_missing_db_777";
        var builder = new SqlConnectionStringBuilder(testDb.ConnectionString)
        {
            InitialCatalog = secretMissingDb,
            ConnectTimeout = 2,
        };

        using var logCapture = new LogCaptureProvider();
        await using StartupHost host = await StartupHost.StartAsync(
            builder.ConnectionString,
            opt =>
            {
                opt.ProvisioningMode = ProvisioningMode.AutoCreate;
                opt.SqlReconnectMinDelay = TimeSpan.FromSeconds(10);
                opt.SqlReconnectMaxDelay = TimeSpan.FromSeconds(10);
                opt.SqlStartupLoginRetryTimeout = TimeSpan.FromSeconds(30);
                opt.Endpoints.Add(new EndpointTopologyDefinition("neutral-ep"));
            },
            logCapture,
            ct);

        await WaitForLogPredicateAsync(
            logCapture,
            static e => e.EventId == ServiceBrokerLogEventIds.BrokerStartupWaitingForSql,
            TimeSpan.FromSeconds(10),
            ct);

        var serializer = new SystemTextJsonMessageSerializer();
        Guid msgId = Guid.CreateVersion7();
        ReadOnlyMemory<byte> envBytes = serializer.SerializeEnvelope(new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = msgId,
            MessageType = "urn:message:it-startup:ping:v1",
            MessageTypes = ["urn:message:it-startup:ping:v1"],
            SentAt = DateTimeOffset.UtcNow,
            SourceService = "//servicebroker.net/services/broker/bus",
            ContentType = serializer.ContentType,
            Payload = serializer.SerializePayload(new StartupPing("neutral"), typeof(StartupPing)),
        });

        using var transport = new ServiceBroker.Net.Client.Transport.GrpcBrokerTransport(new ServiceBrokerClientOptions
        {
            ServiceAddress = host.GrpcAddress,
        });
        BrokerUnavailableException ex = await Assert.ThrowsExactlyAsync<BrokerUnavailableException>(async () =>
            await transport.SendAsync(
                new ServiceBroker.Net.Client.Transport.OutgoingTransportMessage(
                    "neutral-ep",
                    PartitionKey: null,
                    ["urn:message:it-startup:ping:v1"],
                    envBytes),
                ct));

        Assert.IsInstanceOfType<RpcException>(ex.InnerException);
        var rpcEx = (RpcException)ex.InnerException;
        Assert.AreEqual(StatusCode.Unavailable, rpcEx.StatusCode);
        Assert.DoesNotContain(secretMissingDb, rpcEx.Status.Detail, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("Cannot open database", rpcEx.Status.Detail, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("Login failed", rpcEx.Status.Detail, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("'sa'", rpcEx.Status.Detail, StringComparison.OrdinalIgnoreCase);
        Assert.IsTrue(
            logCapture.Entries.Any(static e => e.Message.Contains("4060", StringComparison.Ordinal) || e.Message.Contains(secretMissingDb, StringComparison.Ordinal)),
            "Expected server logs to contain the actual redacted SQL error details.");
    }

    [TestMethod]
    public async Task Startup_ParallelClientSendsDuringOutage_FailFastWithUnavailableWithoutQueueing()
    {
        CancellationToken ct = TestContext.CancellationToken;
        using TcpListener silentListener = StartSilentTcpListener();
        string connectionString = BuildConnectionString($"127.0.0.1,{((IPEndPoint)silentListener.LocalEndpoint).Port}", connectTimeoutSeconds: 5);

        using var logCapture = new LogCaptureProvider();
        await using StartupHost host = await StartupHost.StartAsync(
            connectionString,
            opt =>
            {
                opt.ProvisioningMode = ProvisioningMode.AutoCreate;
                opt.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(200);
                opt.SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(500);
                opt.Endpoints.Add(new EndpointTopologyDefinition("fastfail-ep"));
            },
            logCapture,
            ct);

        await WaitForLogPredicateAsync(
            logCapture,
            static e => e.EventId == ServiceBrokerLogEventIds.BrokerStartupWaitingForSql,
            TimeSpan.FromSeconds(10),
            ct);

        var serializer = new SystemTextJsonMessageSerializer();
        using var transport = new ServiceBroker.Net.Client.Transport.GrpcBrokerTransport(new ServiceBrokerClientOptions
        {
            ServiceAddress = host.GrpcAddress,
        });

        var sw = System.Diagnostics.Stopwatch.StartNew();
        Task<BrokerUnavailableException>[] sends = Enumerable.Range(0, 8).Select(async i =>
        {
            Guid msgId = Guid.CreateVersion7();
            ReadOnlyMemory<byte> envBytes = serializer.SerializeEnvelope(new MessageEnvelope
            {
                EnvelopeVersion = MessageEnvelope.CurrentVersion,
                MessageId = msgId,
                MessageType = "urn:message:it-startup:ping:v1",
                MessageTypes = ["urn:message:it-startup:ping:v1"],
                SentAt = DateTimeOffset.UtcNow,
                SourceService = "//servicebroker.net/services/broker/bus",
                ContentType = serializer.ContentType,
                Payload = serializer.SerializePayload(new StartupPing($"ff-{i}"), typeof(StartupPing)),
            });
            return await Assert.ThrowsExactlyAsync<BrokerUnavailableException>(async () =>
                await transport.SendAsync(
                    new ServiceBroker.Net.Client.Transport.OutgoingTransportMessage(
                        "fastfail-ep",
                        PartitionKey: null,
                        ["urn:message:it-startup:ping:v1"],
                        envBytes),
                    ct));
        }).ToArray();

        BrokerUnavailableException[] results = await Task.WhenAll(sends);
        sw.Stop();
        TestContext.WriteLine($"[STARTUP-FASTFAIL-8] elapsed_ms={sw.ElapsedMilliseconds}");

        Assert.IsLessThan(2_000, sw.ElapsedMilliseconds, $"8 parallel sends must fail fast without queueing (took {sw.ElapsedMilliseconds} ms).");
        foreach (BrokerUnavailableException ex in results)
        {
            Assert.IsInstanceOfType<RpcException>(ex.InnerException);
            Assert.AreEqual(StatusCode.Unavailable, ((RpcException)ex.InnerException).StatusCode);
        }
    }

    [TestMethod]
    public async Task Startup_BackoffCappedAtFiveSeconds_BecomesReadyPromptlyAfterOutage()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        var realBuilder = new SqlConnectionStringBuilder(testDb.ConnectionString);
        (string realHost, int realPort) = ParseDataSource(realBuilder.DataSource);
        int proxyPort = GetUnusedLoopbackPort();
        var proxyBuilder = new SqlConnectionStringBuilder(testDb.ConnectionString)
        {
            DataSource = $"127.0.0.1,{proxyPort}",
            ConnectTimeout = 2,
        };

        using var logCapture = new LogCaptureProvider();
        using var proxy = new ControllableTcpProxy(proxyPort, realHost, realPort);

        await using StartupHost host = await StartupHost.StartAsync(
            proxyBuilder.ConnectionString,
            opt =>
            {
                opt.ProvisioningMode = ProvisioningMode.AutoCreate;
                opt.SqlReconnectMinDelay = TimeSpan.FromSeconds(15);
                opt.SqlReconnectMaxDelay = TimeSpan.FromSeconds(30);
                opt.ReplyEndpointName = "wake-rep";
                opt.Endpoints.Add(new EndpointTopologyDefinition("wake-ep"));
            },
            logCapture,
            ct);

        await WaitForLogPredicateAsync(
            logCapture,
            static e => e.EventId == ServiceBrokerLogEventIds.BrokerStartupWaitingForSql,
            TimeSpan.FromSeconds(10),
            ct);

        Assert.AreEqual(HttpStatusCode.ServiceUnavailable, await host.GetStatusAsync("/health/ready", ct));

        // Open SQL proxy while workers sleep in backoff; with the 5s startup cap, /health/ready must recover in <= 8s (vs 15-30s before).
        proxy.Start();

        var readySw = System.Diagnostics.Stopwatch.StartNew();
        await host.WaitForReadyAsync(TimeSpan.FromSeconds(8), ct);
        readySw.Stop();
        TestContext.WriteLine($"[STARTUP-CAP5S] ready_ms={readySw.ElapsedMilliseconds}");
        await WaitForLogPredicateAsync(
            logCapture,
            static e => e.EventId == ServiceBrokerLogEventIds.BrokerStartupSqlReady,
            TimeSpan.FromSeconds(2),
            ct);
    }

    [TestMethod]
    public async Task Startup_ManagementEndpointsWhileWaitingForSql_Return503ProblemDetailsWithNoUnhandledException()
    {
        CancellationToken ct = TestContext.CancellationToken;
        string connectionString = BuildConnectionString($"127.0.0.1,{GetUnusedLoopbackPort()}", connectTimeoutSeconds: 1);

        using var logCapture = new LogCaptureProvider();
        await using StartupHost host = await StartupHost.StartAsync(
            connectionString,
            opt =>
            {
                opt.ProvisioningMode = ProvisioningMode.AutoCreate;
                opt.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(100);
                opt.SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(300);
                opt.Endpoints.Add(new EndpointTopologyDefinition("late"));
            },
            logCapture,
            ct,
            mapManagementApi: true);

        await WaitForLogPredicateAsync(
            logCapture,
            static e => e.EventId == ServiceBrokerLogEventIds.BrokerStartupWaitingForSql,
            TimeSpan.FromSeconds(10),
            ct);

        (HttpMethod Method, string Path, string? JsonBody, string ExpectedTitle)[] checks =
        [
            (HttpMethod.Post, "/api/v1/recurring/x/pause", null, "Recurring schedule pause failed"),
            (HttpMethod.Post, "/api/v1/recurring/x/trigger", null, "Recurring schedule trigger failed"),
            (HttpMethod.Delete, "/api/v1/recurring/x", null, "Recurring schedule deletion failed"),
            (HttpMethod.Post, "/api/v1/endpoints/late/dlq/replay", "{}", "DLQ replay failed"),
            (HttpMethod.Delete, $"/api/v1/scheduled/{Guid.CreateVersion7()}", null, "Scheduled message cancellation failed"),
        ];

        foreach ((HttpMethod method, string path, string? jsonBody, string expectedTitle) in checks)
        {
            using var request = new HttpRequestMessage(method, path);
            if (jsonBody is not null)
            {
                request.Content = new StringContent(jsonBody, Encoding.UTF8, "application/json");
            }

            using HttpResponseMessage response = await host.Http.SendAsync(request, ct);
            string body = await response.Content.ReadAsStringAsync(ct);
            Assert.AreEqual(
                HttpStatusCode.ServiceUnavailable,
                response.StatusCode,
                $"{method} {path} expected 503 while waiting for SQL, got {(int)response.StatusCode}: {body}");

            using JsonDocument doc = JsonDocument.Parse(body);
            string? title = doc.RootElement.TryGetProperty("title", out JsonElement titleEl) ? titleEl.GetString() : null;
            string? detail = doc.RootElement.TryGetProperty("detail", out JsonElement detailEl) ? detailEl.GetString() : null;
            Assert.AreEqual(expectedTitle, title, $"{method} {path} returned unexpected ProblemDetails title: {body}");
            Assert.IsFalse(string.IsNullOrWhiteSpace(detail), $"{method} {path} returned empty ProblemDetails detail: {body}");
        }

        Assert.IsFalse(
            logCapture.Entries.Any(static e => e.Level >= LogLevel.Error),
            $"Unexpected Error/Critical log entries while waiting for SQL: {string.Join(" | ", logCapture.Entries.Where(static e => e.Level >= LogLevel.Error).Select(static e => $"{e.Level}:{e.EventId}:{e.Message}:{e.Exception?.GetType().Name}"))}");
        Assert.IsFalse(
            logCapture.Entries.Any(static e => e.Exception is BrokerUnavailableException),
            "No unhandled BrokerUnavailableException should be logged for management endpoints while waiting for SQL.");
    }

    private static async Task WaitForLogPredicateAsync(
        LogCaptureProvider logCapture,
        Func<(LogLevel Level, int EventId, string Message, Exception? Exception), bool> predicate,
        TimeSpan timeout,
        CancellationToken ct)
    {
        var deadline = DateTimeOffset.UtcNow.Add(timeout);
        while (DateTimeOffset.UtcNow < deadline)
        {
            if (logCapture.Entries.Any(predicate))
            {
                return;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(50), ct).ConfigureAwait(false);
        }

        Assert.Fail($"Expected log entry was not observed within {timeout.TotalSeconds:F1}s.");
    }

    private static string BuildConnectionString(string dataSource, int connectTimeoutSeconds) =>
        new SqlConnectionStringBuilder
        {
            DataSource = dataSource,
            InitialCatalog = "sb_startup_test",
            UserID = "sa",
            Password = "NotARealPassword!123",
            Encrypt = SqlConnectionEncryptOption.Optional,
            TrustServerCertificate = true,
            ConnectTimeout = connectTimeoutSeconds,
            MaxPoolSize = 80,
        }.ConnectionString;

    private static int GetUnusedLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        int port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    private static TcpListener StartSilentTcpListener()
    {
        var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        _ = Task.Run(async () =>
        {
            var sockets = new List<TcpClient>();
            try
            {
                while (true)
                {
                    TcpClient client = await listener.AcceptTcpClientAsync().ConfigureAwait(false);
                    sockets.Add(client);
                }
            }
            catch (ObjectDisposedException)
            {
            }
            catch (SocketException)
            {
            }
            finally
            {
                foreach (TcpClient client in sockets)
                {
                    client.Dispose();
                }
            }
        });
        return listener;
    }

    private static (string Host, int Port) ParseDataSource(string dataSource)
    {
        string trimmed = dataSource.StartsWith("tcp:", StringComparison.OrdinalIgnoreCase)
            ? dataSource[4..]
            : dataSource;
        int comma = trimmed.IndexOf(',', StringComparison.Ordinal);
        if (comma > 0)
        {
            string host = trimmed[..comma];
            int port = int.Parse(trimmed[(comma + 1)..], CultureInfo.InvariantCulture);
            return (host, port);
        }

        return (trimmed, 1433);
    }

    private static IHost BuildClientHost(
        Uri grpcAddress,
        string appName,
        MessageCapture capture,
        Action<IServiceBrokerClientConfigurator> configureEndpoints)
    {
        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.Services.AddSingleton(capture);
        builder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = grpcAddress;
                opt.ApplicationName = appName;
            });
            configureEndpoints(cfg);
        });
        return builder.Build();
    }

    [MessageType("urn:message:it-startup:ping:v1")]
    private sealed record StartupPing(string Value);

    [MessageType("urn:message:it-startup:rpc:v1")]
    private sealed record StartupRpcRequest(string Value);

    [MessageType("urn:message:it-startup:pong:v1")]
    private sealed record StartupPong(string Value);

    private sealed class MessageCapture
    {
        public TaskCompletionSource Received { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public string? LastValue { get; set; }
    }

    private sealed class StartupPingConsumer(MessageCapture capture) : IConsumer<StartupPing>, IConsumer<StartupRpcRequest>
    {
        public Task ConsumeAsync(ConsumeContext<StartupPing> context, CancellationToken cancellationToken = default)
        {
            capture.LastValue = context.Message.Value;
            capture.Received.TrySetResult();
            return Task.CompletedTask;
        }

        public Task ConsumeAsync(ConsumeContext<StartupRpcRequest> context, CancellationToken cancellationToken = default) =>
            context.RespondAsync(new StartupPong($"echo:{context.Message.Value}"), cancellationToken);
    }

    private sealed class ControllableTcpProxy(int listenPort, string targetHost, int targetPort) : IDisposable
    {
        private readonly CancellationTokenSource _cts = new();
        private TcpListener? _listener;

        public void Start()
        {
            _listener = new TcpListener(IPAddress.Loopback, listenPort);
            _listener.Start();
            _ = AcceptLoopAsync(_listener, _cts.Token);
        }

        private async Task AcceptLoopAsync(TcpListener listener, CancellationToken ct)
        {
            try
            {
                while (!ct.IsCancellationRequested)
                {
                    TcpClient incoming = await listener.AcceptTcpClientAsync(ct).ConfigureAwait(false);
                    _ = ForwardAsync(incoming, ct);
                }
            }
            catch (OperationCanceledException)
            {
            }
            catch (ObjectDisposedException)
            {
            }
            catch (SocketException)
            {
            }
        }

        private async Task ForwardAsync(TcpClient incoming, CancellationToken ct)
        {
            using (incoming)
            using (var outgoing = new TcpClient())
            {
                try
                {
                    await outgoing.ConnectAsync(targetHost, targetPort, ct).ConfigureAwait(false);
                    using NetworkStream inStream = incoming.GetStream();
                    using NetworkStream outStream = outgoing.GetStream();
                    Task t1 = inStream.CopyToAsync(outStream, ct);
                    Task t2 = outStream.CopyToAsync(inStream, ct);
                    await Task.WhenAny(t1, t2).ConfigureAwait(false);
                }
                catch
                {
                    // Proxy connection closed during teardown.
                }
            }
        }

        public void Dispose()
        {
            _cts.Cancel();
            _listener?.Stop();
            _cts.Dispose();
        }
    }

    private sealed class LogCaptureProvider : ILoggerProvider
    {
        public ConcurrentQueue<(LogLevel Level, int EventId, string Message, Exception? Exception)> Entries { get; } = new();

        public ILogger CreateLogger(string categoryName) => new CaptureLogger(Entries);

        public void Dispose()
        {
        }

        private sealed class CaptureLogger(ConcurrentQueue<(LogLevel, int, string, Exception?)> entries) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Debug;

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter) =>
                entries.Enqueue((logLevel, eventId.Id, formatter(state, exception), exception));
        }
    }

    private sealed class StartupHost : IAsyncDisposable
    {
        private readonly WebApplication _app;
        private readonly HttpClient _http;
        private bool _stopped;

        private StartupHost(WebApplication app, Uri httpAddress, Uri grpcAddress)
        {
            _app = app;
            HttpAddress = httpAddress;
            GrpcAddress = grpcAddress;
            Lifetime = app.Services.GetRequiredService<IHostApplicationLifetime>();
            _http = new HttpClient { BaseAddress = httpAddress };
        }

        public Uri HttpAddress { get; }
        public Uri GrpcAddress { get; }
        public IHostApplicationLifetime Lifetime { get; }
        public HttpClient Http => _http;

        public static async Task<StartupHost> StartAsync(
            string connectionString,
            Action<SqlServerTransportOptions> configure,
            LogCaptureProvider logCapture,
            CancellationToken ct,
            bool mapManagementApi = false)
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.SetMinimumLevel(LogLevel.Information);
            builder.Logging.AddProvider(logCapture);

            builder.WebHost.ConfigureKestrel(kestrel =>
            {
                kestrel.Listen(IPAddress.Loopback, 0, static listen => listen.Protocols = HttpProtocols.Http1AndHttp2);
                kestrel.Listen(IPAddress.Loopback, 0, static listen => listen.Protocols = HttpProtocols.Http2);
            });

            builder.Services.AddServiceBrokerService(opt =>
            {
                opt.ConnectionString = connectionString;
                configure(opt);
            });
            builder.Services.AddHealthChecks().AddServiceBrokerHealthCheck();

            WebApplication app = builder.Build();
            if (mapManagementApi)
            {
                app.UseServiceBrokerManagementSecurity();
                app.MapServiceBrokerManagementApi();
            }

            app.MapServiceBrokerHealthChecks();
            app.MapServiceBrokerGrpc();
            await app.StartAsync(ct).ConfigureAwait(false);

            IServer server = app.Services.GetRequiredService<IServer>();
            string[] addresses = server.Features.Get<IServerAddressesFeature>()!.Addresses.ToArray();
            return new StartupHost(app, new Uri(addresses[0]), new Uri(addresses[1]));
        }

        public async Task<HttpStatusCode> GetStatusAsync(string path, CancellationToken ct)
        {
            using HttpResponseMessage response = await _http.GetAsync(path, ct).ConfigureAwait(false);
            return response.StatusCode;
        }

        public async Task WaitForReadyAsync(TimeSpan timeout, CancellationToken ct)
        {
            var deadline = DateTimeOffset.UtcNow.Add(timeout);
            HttpStatusCode last = HttpStatusCode.ServiceUnavailable;
            while (DateTimeOffset.UtcNow < deadline)
            {
                last = await GetStatusAsync("/health/ready", ct).ConfigureAwait(false);
                if (last == HttpStatusCode.OK)
                {
                    return;
                }

                await Task.Delay(TimeSpan.FromMilliseconds(150), ct).ConfigureAwait(false);
            }

            Assert.Fail($"/health/ready did not return 200 OK within {timeout.TotalSeconds:F1}s (last={last}).");
        }

        public async Task StopAsync()
        {
            if (!_stopped)
            {
                _stopped = true;
                await _app.StopAsync(CancellationToken.None).ConfigureAwait(false);
            }
        }

        public async ValueTask DisposeAsync()
        {
            await StopAsync().ConfigureAwait(false);
            _http.Dispose();
            await _app.DisposeAsync().ConfigureAwait(false);
        }
    }
}
