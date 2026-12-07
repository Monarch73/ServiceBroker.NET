using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Net;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Health;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Health;
using ServiceBroker.Net.Tests.Fixtures;

namespace ServiceBroker.Net.Tests.Integration;

/// <summary>
/// Phase 10 real SQL Server 2022 + gRPC HTTP/2 + ASP.NET Core HTTP integration tests verifying:
/// <c>IT-OBS-01</c> (end-to-end OpenTelemetry trace propagation across Producer Client -&gt; gRPC -&gt; Service -&gt; SQL Service Broker -&gt; Service -&gt; gRPC -&gt; Consumer Client + metrics + zero payload/secret leakage)
/// and <c>IT-REL-05</c> / <c>FR-042</c> (<c>/health/live</c>, <c>/health/ready</c> transitioning to <c>Unhealthy</c> on disabled SQL queue and recovering on re-enable, plus <c>AddServiceBrokerClientHealthCheck()</c>).
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed class Phase10ObservabilityIntegrationTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task EndToEndOpenTelemetryPropagationLinksAllHopsAndEmitsAccurateMetricsWithoutPayloadLeakage()
    {
        // IT-OBS-01: FR-040, FR-041, NFR-011, NFR-014
        const string secretPayloadValue = "PRIVATE-ORDER-SSN-99887766";

        var capturedActivities = new ConcurrentQueue<Activity>();
        using var activityListener = new ActivityListener
        {
            ShouldListenTo = static source => string.Equals(source.Name, ServiceBrokerDiagnostics.ActivitySourceName, StringComparison.Ordinal),
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = capturedActivities.Enqueue,
        };
        ActivitySource.AddActivityListener(activityListener);

        var metricCounts = new ConcurrentDictionary<string, long>(StringComparer.Ordinal);
        using var meterListener = new MeterListener();
        meterListener.InstrumentPublished = static (instrument, listener) =>
        {
            if (string.Equals(instrument.Meter.Name, ServiceBrokerMetrics.MeterName, StringComparison.Ordinal))
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        meterListener.SetMeasurementEventCallback<long>((instrument, measurement, tags, _) =>
        {
            if (IsObservedTestMeasurement(tags))
            {
                metricCounts.AddOrUpdate(instrument.Name, measurement, (_, prev) => prev + measurement);
            }
        });
        meterListener.SetMeasurementEventCallback<double>((instrument, _, tags, _) =>
        {
            if (IsObservedTestMeasurement(tags))
            {
                metricCounts.AddOrUpdate(instrument.Name, 1, static (_, prev) => prev + 1);
            }
        });
        meterListener.SetMeasurementEventCallback<int>((instrument, _, tags, _) =>
        {
            if (IsObservedTestMeasurement(tags))
            {
                metricCounts.AddOrUpdate(instrument.Name, 1, static (_, prev) => prev + 1);
            }
        });
        meterListener.Start();

        static bool IsObservedTestMeasurement(ReadOnlySpan<KeyValuePair<string, object?>> tags)
        {
            foreach (KeyValuePair<string, object?> tag in tags)
            {
                if (string.Equals(tag.Key, ServiceBrokerDiagnostics.Tags.MessagingDestinationName, StringComparison.Ordinal)
                    && tag.Value is "obs-orders" or "obs-audit" or "obs-events")
                {
                    return true;
                }

                if (string.Equals(tag.Key, ServiceBrokerDiagnostics.Tags.ServiceBrokerMessageType, StringComparison.Ordinal)
                    && tag.Value is "urn:message:it10:obs-order-completed:v1")
                {
                    return true;
                }
            }

            return false;
        }

        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        var serverLogs = new LogCaptureProvider();
        var clientLogs = new LogCaptureProvider();

        await using DualPortBrokerServerHost server = await DualPortBrokerServerHost.StartAsync(
            testDb.ConnectionString,
            _ => { },
            TestContext.CancellationToken,
            serverLogs);

        var state = new ObsPipelineState();
        HostApplicationBuilder clientBuilder = Host.CreateApplicationBuilder();
        clientBuilder.Logging.SetMinimumLevel(LogLevel.Information);
        clientBuilder.Logging.AddProvider(clientLogs);
        clientBuilder.Services.AddSingleton(state);
        clientBuilder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = server.GrpcAddress;
                opt.ApplicationName = "it-obs-01-client";
                opt.ShutdownTimeout = TimeSpan.FromSeconds(5);
            });
            cfg.ReceiveEndpoint("obs-orders", ep => ep.ConfigureConsumer<ObsOrdersConsumer>());
            cfg.ReceiveEndpoint("obs-audit", ep => ep.ConfigureConsumer<ObsAuditConsumer>());
            cfg.ReceiveEndpoint("obs-events", ep => ep.ConfigureConsumer<ObsEventConsumer>());
        });

        using IHost clientHost = clientBuilder.Build();
        await clientHost.StartAsync(TestContext.CancellationToken);
        try
        {
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            ISendEndpoint orders = await bus.GetSendEndpointAsync("obs-orders", TestContext.CancellationToken);

            // Start an upstream root Activity to confirm full distributed trace parenting
            using var rootActivity = new Activity("http-checkout-request").Start();
            ActivityTraceId rootTraceId = rootActivity.TraceId;

            await orders.SendAsync(new ObsOrderCommand(secretPayloadValue), TestContext.CancellationToken);

            await Task.WhenAll(
                state.AuditReceived.Task.WaitAsync(TimeSpan.FromSeconds(15), TestContext.CancellationToken),
                state.EventReceived.Task.WaitAsync(TimeSpan.FromSeconds(15), TestContext.CancellationToken));

            // Allow final ActivityStopped callbacks from ACK commit to flush
            await Task.Delay(TimeSpan.FromMilliseconds(250), TestContext.CancellationToken);

            List<Activity> spans = capturedActivities
                .Where(a => a.TraceId == rootTraceId)
                .ToList();

            Activity? producerOrders = spans.FirstOrDefault(static a =>
                a.Kind == ActivityKind.Producer
                && a.OperationName == "send obs-orders"
                && Equals(a.GetTagItem(ServiceBrokerDiagnostics.Tags.ServiceBrokerComponent), "client"));
            Activity? serviceIngestOrders = spans.FirstOrDefault(static a =>
                a.Kind == ActivityKind.Server
                && a.OperationName == "send obs-orders"
                && Equals(a.GetTagItem(ServiceBrokerDiagnostics.Tags.ServiceBrokerComponent), "service"));
            Activity? serviceReceiveOrders = spans.FirstOrDefault(static a =>
                a.Kind == ActivityKind.Consumer
                && a.OperationName == "receive obs-orders"
                && Equals(a.GetTagItem(ServiceBrokerDiagnostics.Tags.ServiceBrokerComponent), "service"));
            Activity? clientConsumeOrders = spans.FirstOrDefault(static a =>
                a.Kind == ActivityKind.Consumer
                && a.OperationName == "process obs-orders"
                && Equals(a.GetTagItem(ServiceBrokerDiagnostics.Tags.ServiceBrokerComponent), "client"));
            Activity? clientConsumeAudit = spans.FirstOrDefault(static a =>
                a.Kind == ActivityKind.Consumer
                && a.OperationName == "process obs-audit"
                && Equals(a.GetTagItem(ServiceBrokerDiagnostics.Tags.ServiceBrokerComponent), "client"));
            Activity? clientConsumeEvent = spans.FirstOrDefault(static a =>
                a.Kind == ActivityKind.Consumer
                && a.OperationName == "process obs-events"
                && Equals(a.GetTagItem(ServiceBrokerDiagnostics.Tags.ServiceBrokerComponent), "client"));

            Assert.IsNotNull(producerOrders, "Expected Producer Client span 'send obs-orders'.");
            Assert.IsNotNull(serviceIngestOrders, "Expected Service Server span 'send obs-orders'.");
            Assert.IsNotNull(serviceReceiveOrders, "Expected Service SQL Receive span 'receive obs-orders'.");
            Assert.IsNotNull(clientConsumeOrders, "Expected Consumer Client span 'process obs-orders'.");
            Assert.IsNotNull(clientConsumeAudit, "Expected downstream Consumer Client span 'process obs-audit'.");
            Assert.IsNotNull(clientConsumeEvent, "Expected downstream Pub/Sub Consumer Client span 'process obs-events'.");

            // Verify unbroken W3C parent links across Producer Client -> gRPC -> Service -> SQL -> Service -> gRPC -> Consumer Client
            Assert.AreEqual(rootActivity.Id, producerOrders.ParentId);
            Assert.AreEqual(producerOrders.Id, serviceIngestOrders.ParentId);
            Assert.AreEqual(producerOrders.Id, serviceReceiveOrders.ParentId);
            Assert.AreEqual(producerOrders.Id, clientConsumeOrders.ParentId);

            // Verify downstream atomic consume-and-forward sends/publishes chained under clientConsumeOrders
            Assert.AreEqual(rootTraceId, clientConsumeAudit.TraceId);
            Assert.AreEqual(rootTraceId, clientConsumeEvent.TraceId);

            // Verify OTel Messaging Semantic Convention compliance (NFR-014)
            foreach (Activity span in spans)
            {
                Assert.AreEqual(ServiceBrokerDiagnostics.MessagingSystem, span.GetTagItem(ServiceBrokerDiagnostics.Tags.MessagingSystem));
                foreach (KeyValuePair<string, object?> tag in span.TagObjects)
                {
                    Assert.IsFalse(
                        tag.Value?.ToString()?.Contains(secretPayloadValue, StringComparison.Ordinal) == true,
                        $"Raw payload leaked into OTel tag '{tag.Key}' (NFR-011).");
                }
            }

            // Verify metrics counters recorded non-zero counts (FR-040)
            Assert.IsGreaterThanOrEqualTo(2L, metricCounts.GetValueOrDefault("servicebroker.messages.sent"));
            Assert.IsGreaterThanOrEqualTo(1L, metricCounts.GetValueOrDefault("servicebroker.messages.published"));
            Assert.IsGreaterThanOrEqualTo(3L, metricCounts.GetValueOrDefault("servicebroker.messages.received"));
            Assert.IsGreaterThanOrEqualTo(3L, metricCounts.GetValueOrDefault("servicebroker.messages.consumed"));
            Assert.IsGreaterThanOrEqualTo(3L, metricCounts.GetValueOrDefault("servicebroker.message.process.duration"));

            // Verify structured logs emitted BusStarted (1001) & ClientStreamConnected (1002) with zero raw payload or SQL password (FR-041, NFR-011)
            string sqlPassword = new SqlConnectionStringBuilder(testDb.ConnectionString).Password;
            Assert.IsTrue(serverLogs.Entries.Any(static e => e.EventId == 1001), "Service must log EventId 1001 (BusStarted).");
            Assert.IsTrue(serverLogs.Entries.Any(static e => e.EventId == 1002), "Service must log EventId 1002 (ClientStreamConnected).");
            Assert.IsTrue(clientLogs.Entries.Any(static e => e.EventId == 1001), "Client must log EventId 1001 (BusStarted).");

            foreach ((_, _, string msg) in serverLogs.Entries.Concat(clientLogs.Entries))
            {
                Assert.IsFalse(msg.Contains(secretPayloadValue, StringComparison.Ordinal), "Raw message payload leaked into logs (NFR-011).");
                if (!string.IsNullOrEmpty(sqlPassword))
                {
                    Assert.IsFalse(msg.Contains(sqlPassword, StringComparison.Ordinal), "SQL password leaked into logs (NFR-011).");
                }
            }
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task ServiceHealthReadyDetectsDisabledQueueAndClientHealthCheckTracksBrokerConnectivity()
    {
        // IT-REL-05 (HealthCheck assertion) + FR-042 + NFR-021
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        string sqlPassword = new SqlConnectionStringBuilder(testDb.ConnectionString).Password;

        DualPortBrokerServerHost? server = await DualPortBrokerServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(150);
                opt.SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(400);
            },
            TestContext.CancellationToken);

        HostApplicationBuilder clientBuilder = Host.CreateApplicationBuilder();
        clientBuilder.Logging.SetMinimumLevel(LogLevel.Warning);
        clientBuilder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = server.GrpcAddress;
                opt.ApplicationName = "it-obs-hc-client";
                opt.ReconnectMinDelay = TimeSpan.FromMilliseconds(150);
                opt.ReconnectMaxDelay = TimeSpan.FromMilliseconds(400);
                opt.ShutdownTimeout = TimeSpan.FromMilliseconds(500);
            });
            cfg.ReceiveEndpoint("obs-health", ep => ep.ConfigureConsumer<ObsHealthNoOpConsumer>());
        });
        clientBuilder.Services.AddHealthChecks().AddServiceBrokerClientHealthCheck();

        using IHost clientHost = clientBuilder.Build();
        using var httpClient = new HttpClient { BaseAddress = server.HttpAddress };

        await clientHost.StartAsync(TestContext.CancellationToken);
        try
        {
            // 1. Healthy baseline: /health/live = 200, /health/ready = 200 (Healthy), Client HC = Healthy
            using HttpResponseMessage liveResp = await httpClient.GetAsync("/health/live", TestContext.CancellationToken);
            Assert.AreEqual(HttpStatusCode.OK, liveResp.StatusCode);

            using HttpResponseMessage readyResp = await httpClient.GetAsync("/health/ready", TestContext.CancellationToken);
            string readyBody = await readyResp.Content.ReadAsStringAsync(TestContext.CancellationToken);
            Assert.AreEqual(HttpStatusCode.OK, readyResp.StatusCode, $"Expected 200 OK from /health/ready, got: {readyBody}");
            Assert.Contains("\"Healthy\"", readyBody, StringComparison.Ordinal);
            if (!string.IsNullOrEmpty(sqlPassword))
            {
                Assert.IsFalse(readyBody.Contains(sqlPassword, StringComparison.Ordinal), "SQL password leaked into /health/ready JSON (NFR-011).");
            }

            HealthCheckService clientHealth = clientHost.Services.GetRequiredService<HealthCheckService>();
            HealthReport clientHealthy = await clientHealth.CheckHealthAsync(TestContext.CancellationToken);
            Assert.AreEqual(HealthStatus.Healthy, clientHealthy.Status);

            // 2. Disable receive queue in SQL Server -> /health/ready MUST report 503 Unhealthy while /health/live stays 200 OK (IT-REL-05, FR-042)
            await SetQueueStatusAsync(testDb, "q_obs_health", enable: false, TestContext.CancellationToken);

            using HttpResponseMessage unhealthyResp = await httpClient.GetAsync("/health/ready", TestContext.CancellationToken);
            string unhealthyBody = await unhealthyResp.Content.ReadAsStringAsync(TestContext.CancellationToken);
            Assert.AreEqual(HttpStatusCode.ServiceUnavailable, unhealthyResp.StatusCode, $"Expected 503 ServiceUnavailable when queue is disabled: {unhealthyBody}");
            using JsonDocument doc = JsonDocument.Parse(unhealthyBody);
            Assert.AreEqual("Unhealthy", doc.RootElement.GetProperty("status").GetString());
            Assert.Contains("q_obs_health", unhealthyBody, StringComparison.OrdinalIgnoreCase);

            using HttpResponseMessage liveStillOk = await httpClient.GetAsync("/health/live", TestContext.CancellationToken);
            Assert.AreEqual(HttpStatusCode.OK, liveStillOk.StatusCode, "/health/live must stay 200 OK while process is alive.");

            // 3. Re-enable queue -> /health/ready recovers cleanly to 200 OK (Healthy)
            await SetQueueStatusAsync(testDb, "q_obs_health", enable: true, TestContext.CancellationToken);

            var sw = Stopwatch.StartNew();
            HttpStatusCode recoveredStatus = HttpStatusCode.ServiceUnavailable;
            while (sw.Elapsed < TimeSpan.FromSeconds(10))
            {
                using HttpResponseMessage probe = await httpClient.GetAsync("/health/ready", TestContext.CancellationToken);
                recoveredStatus = probe.StatusCode;
                if (recoveredStatus == HttpStatusCode.OK)
                {
                    break;
                }

                await Task.Delay(TimeSpan.FromMilliseconds(150), TestContext.CancellationToken);
            }

            Assert.AreEqual(HttpStatusCode.OK, recoveredStatus, "/health/ready must recover to 200 OK once queue is re-enabled.");

            // 4. Stop ServiceBroker.Net.Service -> Client health check transitions to Unhealthy (reconnecting) without crashing (FR-042)
            await server.DisposeAsync();
            server = null;

            sw.Restart();
            HealthStatus clientAfterOutage = HealthStatus.Healthy;
            while (sw.Elapsed < TimeSpan.FromSeconds(10))
            {
                HealthReport report = await clientHealth.CheckHealthAsync(TestContext.CancellationToken);
                clientAfterOutage = report.Status;
                if (clientAfterOutage != HealthStatus.Healthy)
                {
                    break;
                }

                await Task.Delay(TimeSpan.FromMilliseconds(100), TestContext.CancellationToken);
            }

            Assert.AreEqual(HealthStatus.Unhealthy, clientAfterOutage, "Client health check must transition to Unhealthy when disconnected/reconnecting (FR-042).");
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
            if (server is not null)
            {
                await server.DisposeAsync();
            }
        }
    }

    private static async Task SetQueueStatusAsync(IsolatedTestDatabase testDb, string queueName, bool enable, CancellationToken ct)
    {
        await using SqlConnection conn = await testDb.CreateConnectionFactory().CreateOpenConnectionAsync(ct);
        string status = enable ? "ON" : "OFF";
        await using var cmd = new SqlCommand($"ALTER QUEUE [sb].[{queueName}] WITH STATUS = {status};", conn);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private sealed class DualPortBrokerServerHost : IAsyncDisposable
    {
        private readonly WebApplication _app;

        private DualPortBrokerServerHost(WebApplication app, Uri httpAddress, Uri grpcAddress)
        {
            _app = app;
            HttpAddress = httpAddress;
            GrpcAddress = grpcAddress;
        }

        public Uri HttpAddress { get; }
        public Uri GrpcAddress { get; }

        public static async Task<DualPortBrokerServerHost> StartAsync(
            string sqlConnectionString,
            Action<SqlServerTransportOptions> configure,
            CancellationToken cancellationToken,
            ILoggerProvider? extraLoggerProvider = null)
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.SetMinimumLevel(LogLevel.Information);
            if (extraLoggerProvider is not null)
            {
                builder.Logging.AddProvider(extraLoggerProvider);
            }

            // Separate HTTP/1.1 (/health/*) and HTTP/2 (gRPC) ports mirroring production Linux container topology (NFR-021)
            builder.WebHost.ConfigureKestrel(kestrel =>
            {
                kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http1);
                kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
            });

            builder.Services.AddServiceBrokerService(opt =>
            {
                opt.ConnectionString = sqlConnectionString;
                opt.ProvisioningMode = ProvisioningMode.AutoCreate;
                configure(opt);
            });
            builder.Services.AddHealthChecks().AddServiceBrokerHealthCheck();

            WebApplication app = builder.Build();
            app.MapServiceBrokerHealthChecks();
            app.MapServiceBrokerGrpc();

            await app.StartAsync(cancellationToken).ConfigureAwait(false);

            IServer server = app.Services.GetRequiredService<IServer>();
            string[] addresses = server.Features.Get<IServerAddressesFeature>()!.Addresses.ToArray();
            return new DualPortBrokerServerHost(app, new Uri(addresses[0]), new Uri(addresses[1]));
        }

        public async ValueTask DisposeAsync()
        {
            await _app.StopAsync(CancellationToken.None).ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
        }
    }

    private sealed class LogCaptureProvider : ILoggerProvider
    {
        public ConcurrentQueue<(LogLevel Level, int EventId, string Message)> Entries { get; } = new();
        public ILogger CreateLogger(string categoryName) => new CaptureLogger(Entries);
        public void Dispose() { }

        private sealed class CaptureLogger(ConcurrentQueue<(LogLevel, int, string)> entries) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => true;
            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
                entries.Enqueue((logLevel, eventId.Id, formatter(state, exception)));
        }
    }

    private sealed class ObsPipelineState
    {
        public TaskCompletionSource AuditReceived { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource EventReceived { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    [MessageType("urn:message:it10:obs-order-command:v1")]
    private sealed record ObsOrderCommand(string SecretOrderRef);

    [MessageType("urn:message:it10:obs-audit-record:v1")]
    private sealed record ObsAuditRecord(string Summary);

    [MessageType("urn:message:it10:obs-order-completed:v1")]
    private sealed record ObsOrderCompleted(string OrderRef);

    private sealed class ObsOrdersConsumer : IConsumer<ObsOrderCommand>
    {
        public async Task ConsumeAsync(ConsumeContext<ObsOrderCommand> context, CancellationToken cancellationToken = default)
        {
            ISendEndpoint audit = await context.GetSendEndpointAsync("obs-audit", cancellationToken);
            await audit.SendAsync(new ObsAuditRecord("audited"), cancellationToken);
            await context.PublishAsync(new ObsOrderCompleted("done"), cancellationToken);
        }
    }

    private sealed class ObsAuditConsumer(ObsPipelineState state) : IConsumer<ObsAuditRecord>
    {
        public Task ConsumeAsync(ConsumeContext<ObsAuditRecord> context, CancellationToken cancellationToken = default)
        {
            state.AuditReceived.TrySetResult();
            return Task.CompletedTask;
        }
    }

    private sealed class ObsEventConsumer(ObsPipelineState state) : IConsumer<ObsOrderCompleted>
    {
        public Task ConsumeAsync(ConsumeContext<ObsOrderCompleted> context, CancellationToken cancellationToken = default)
        {
            state.EventReceived.TrySetResult();
            return Task.CompletedTask;
        }
    }

    private sealed class ObsHealthNoOpConsumer : IConsumer<ObsOrderCommand>
    {
        public Task ConsumeAsync(ConsumeContext<ObsOrderCommand> context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }
}
