using System.Diagnostics;
using System.Globalization;
using System.Net;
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
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Health;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Tests.Fixtures;

namespace ServiceBroker.Net.Tests.Integration;

/// <summary>
/// Real SQL Server Service Broker E2E smoke test verifying that a tripped Kill Switch pauses
/// gRPC credit flow, leaves unpulled messages safely inside the SQL Server queue with zero extra
/// dead-letters, reports <see cref="HealthStatus.Degraded"/>, and drains the entire backlog cleanly
/// once downstream recovers and the automatic <c>RestartTimeout</c> probe succeeds (Feature #05).
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed class ResilienceKillSwitchSqlIntegrationTests
{
    private const string EndpointName = "ks-sql-orders";
    private const int TotalMessages = 10;
    private const int ActivationThreshold = 2;
    private const int ConcurrencyLimit = 2;

    private static readonly TimeSpan RestartTimeout = TimeSpan.FromSeconds(2);
    private static readonly TimeSpan TrackingPeriod = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan HealthPollTimeout = TimeSpan.FromSeconds(15);
    private static readonly TimeSpan DrainTimeout = TimeSpan.FromSeconds(20);
    private static readonly TimeSpan PauseObservationWindow = TimeSpan.FromMilliseconds(500);

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task KillSwitch_TripsAgainstRealSqlServer_LeavesBacklogInQueue_ReportsDegraded_AndDrainsOnRecovery()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using KillSwitchSqlServerHost server = await KillSwitchSqlServerHost.StartAsync(
            testDb.ConnectionString,
            ct);

        ITopologyModel model = server.TopologyModel;
        EndpointTopologyModel endpointModel = model.Endpoints.Single(
            static e => string.Equals(e.EndpointName, EndpointName, StringComparison.OrdinalIgnoreCase));

        var outageState = new OutageSimulationState();
        HostApplicationBuilder clientBuilder = Host.CreateApplicationBuilder();
        clientBuilder.Logging.SetMinimumLevel(LogLevel.Warning);
        clientBuilder.Services.AddSingleton(outageState);
        clientBuilder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = server.GrpcAddress;
                opt.ApplicationName = "ks-sql-smoke-client";
            });
            cfg.AddConsumer<OutageAwareConsumer, KillSwitchConsumerDefinition>();
            cfg.ConfigureEndpoints();
        });

        using IHost clientHost = clientBuilder.Build();
        await clientHost.StartAsync(ct);

        try
        {
            var healthCheck = new ServiceBrokerClientHealthCheck(
                clientHost.Services.GetRequiredService<ClientConfigurationSnapshot>(),
                clientHost.Services.GetRequiredService<IEndpointStreamStateProvider>());
            IEndpointStreamStateProvider stateProvider = clientHost.Services.GetRequiredService<IEndpointStreamStateProvider>();
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            ISendEndpoint sendEndpoint = await bus.GetSendEndpointAsync(EndpointName, ct);

            // Confirm healthy baseline before simulating outage.
            await WaitUntilAsync(
                async () => (await healthCheck.CheckHealthAsync(new HealthCheckContext(), ct)).Status == HealthStatus.Healthy,
                HealthPollTimeout,
                "client health check to report Healthy before outage",
                ct);

            // Enqueue 10 real messages while downstream throws HttpRequestException.
            for (int i = 1; i <= TotalMessages; i++)
            {
                await sendEndpoint.SendAsync(new KillSwitchWorkItem(i, $"item-{i:D2}"), ct);
            }

            // 1. Wait until Kill Switch trips to Paused / Open and health check reports Degraded.
            await WaitUntilAsync(
                async () =>
                {
                    HealthCheckResult result = await healthCheck.CheckHealthAsync(new HealthCheckContext(), ct);
                    return result.Status == HealthStatus.Degraded
                        && result.Data.TryGetValue($"endpoint:{EndpointName}", out object? epState)
                        && string.Equals(epState as string, nameof(EndpointStreamState.Paused), StringComparison.Ordinal)
                        && result.Data.TryGetValue($"endpoint:{EndpointName}:killSwitch", out object? ksState)
                        && string.Equals(ksState as string, "Open", StringComparison.Ordinal);
                },
                HealthPollTimeout,
                "Kill Switch to trip and report Degraded with endpoint Paused / Open",
                ct);

            var pausedStopwatch = Stopwatch.StartNew();

            // Allow at most one in-flight straggler (from ConcurrencyLimit=2 before Open) to finish committing to DLQ.
            await WaitUntilAsync(
                async () =>
                {
                    long q = await CountQueueRowsAsync(testDb.ConnectionString, model.SchemaName, endpointModel.QueueName, ct);
                    long dlq = await CountQueueRowsAsync(testDb.ConnectionString, model.SchemaName, endpointModel.DeadLetterQueueName, ct);
                    return q + dlq == TotalMessages;
                },
                TimeSpan.FromMilliseconds(900),
                "in-flight deliveries to settle after Kill Switch tripped",
                ct);

            long initialQueueCount = await CountQueueRowsAsync(testDb.ConnectionString, model.SchemaName, endpointModel.QueueName, ct);
            long initialDlqCount = await CountQueueRowsAsync(testDb.ConnectionString, model.SchemaName, endpointModel.DeadLetterQueueName, ct);

            // ConcurrencyLimit=2 + ActivationThreshold=2 means 2 (or at most 3 with concurrent pre-trip replenish) initial failures.
            Assert.IsGreaterThanOrEqualTo((long)ActivationThreshold, initialDlqCount, $"Expected at least {ActivationThreshold} initial dead-lettered messages before trip, found {initialDlqCount}.");
            Assert.IsLessThanOrEqualTo((long)(ActivationThreshold + 1), initialDlqCount, $"Expected at most {ActivationThreshold + 1} initial dead-lettered messages before trip, found {initialDlqCount}.");
            Assert.IsGreaterThanOrEqualTo((long)(TotalMessages - (ActivationThreshold + 1)), initialQueueCount, $"Expected at least {TotalMessages - (ActivationThreshold + 1)} untouched messages in SQL queue, found {initialQueueCount}.");

            // 2. While still inside RestartTimeout (2s), confirm zero additional dead-letters and backlog untouched.
            await Task.Delay(PauseObservationWindow, ct);

            long pausedQueueCount = await CountQueueRowsAsync(testDb.ConnectionString, model.SchemaName, endpointModel.QueueName, ct);
            long pausedDlqCount = await CountQueueRowsAsync(testDb.ConnectionString, model.SchemaName, endpointModel.DeadLetterQueueName, ct);
            HealthCheckResult pausedHealth = await healthCheck.CheckHealthAsync(new HealthCheckContext(), ct);

            Assert.AreEqual(initialDlqCount, pausedDlqCount, "Zero additional dead-letters may occur while Kill Switch is tripped.");
            Assert.AreEqual(initialQueueCount, pausedQueueCount, "Queued SQL messages must remain untouched while Kill Switch is tripped.");
            Assert.AreEqual(HealthStatus.Degraded, pausedHealth.Status);
            Assert.AreEqual("Paused", pausedHealth.Data[$"endpoint:{EndpointName}"]);
            Assert.AreEqual("Open", pausedHealth.Data[$"endpoint:{EndpointName}:killSwitch"]);
            Assert.IsLessThan(RestartTimeout, pausedStopwatch.Elapsed, "Pause observation window should complete before RestartTimeout fires.");

            // 3. Recover downstream so the automatic RestartTimeout single probe succeeds and drains remaining messages.
            outageState.Recover();

            await WaitUntilAsync(
                async () =>
                {
                    long remaining = await CountQueueRowsAsync(testDb.ConnectionString, model.SchemaName, endpointModel.QueueName, ct);
                    long dlq = await CountQueueRowsAsync(testDb.ConnectionString, model.SchemaName, endpointModel.DeadLetterQueueName, ct);
                    return remaining == 0 && outageState.ProcessedCount + dlq == TotalMessages;
                },
                DrainTimeout,
                "Kill Switch single probe recovery to drain all remaining SQL messages",
                ct);

            await WaitUntilAsync(
                async () =>
                {
                    HealthCheckResult result = await healthCheck.CheckHealthAsync(new HealthCheckContext(), ct);
                    return result.Status == HealthStatus.Healthy
                        && stateProvider.GetEndpointState(EndpointName) == EndpointStreamState.Connected
                        && !result.Data.ContainsKey($"endpoint:{EndpointName}:killSwitch");
                },
                HealthPollTimeout,
                "client health check to return to Healthy after Kill Switch recovery",
                ct);

            long finalQueueCount = await CountQueueRowsAsync(testDb.ConnectionString, model.SchemaName, endpointModel.QueueName, ct);
            long finalDlqCount = await CountQueueRowsAsync(testDb.ConnectionString, model.SchemaName, endpointModel.DeadLetterQueueName, ct);

            Assert.AreEqual(0L, finalQueueCount, "SQL queue must be completely drained after recovery.");
            Assert.AreEqual((long)TotalMessages, outageState.ProcessedCount + finalDlqCount, "Zero message loss: processed + dead-lettered must equal total enqueued.");
            Assert.IsGreaterThanOrEqualTo(TotalMessages - (ActivationThreshold + 1), outageState.ProcessedCount);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    private static async Task<long> CountQueueRowsAsync(
        string connectionString,
        string schemaName,
        string queueName,
        CancellationToken ct)
    {
        string escapedSchema = SqlIdentifierValidator.EscapeBracketIdentifier(schemaName);
        string escapedQueue = SqlIdentifierValidator.EscapeBracketIdentifier(queueName);

        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand($"SELECT COUNT_BIG(*) FROM {escapedSchema}.{escapedQueue};", conn);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task WaitUntilAsync(
        Func<Task<bool>> condition,
        TimeSpan timeout,
        string description,
        CancellationToken ct)
    {
        DateTimeOffset deadline = DateTimeOffset.UtcNow + timeout;
        while (DateTimeOffset.UtcNow < deadline)
        {
            if (await condition().ConfigureAwait(false))
            {
                return;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(50), ct).ConfigureAwait(false);
        }

        Assert.Fail($"Timed out after {timeout} waiting for {description}.");
    }

    [MessageType("urn:message:it:kill-switch-work-item:v1")]
    private sealed record KillSwitchWorkItem(int Sequence, string Payload);

    private sealed class OutageSimulationState
    {
        private int _isOutage = 1;
        private int _processedCount;

        public bool IsOutage => Volatile.Read(ref _isOutage) == 1;
        public int ProcessedCount => Volatile.Read(ref _processedCount);

        public void Recover() => Volatile.Write(ref _isOutage, 0);

        public void RecordProcessed() => Interlocked.Increment(ref _processedCount);
    }

    private sealed class OutageAwareConsumer(OutageSimulationState state) : IConsumer<KillSwitchWorkItem>
    {
        public Task ConsumeAsync(ConsumeContext<KillSwitchWorkItem> context, CancellationToken cancellationToken = default)
        {
            if (state.IsOutage)
            {
                throw new HttpRequestException($"Simulated downstream outage for item {context.Message.Sequence}.");
            }

            state.RecordProcessed();
            return Task.CompletedTask;
        }
    }

    private sealed class KillSwitchConsumerDefinition : ConsumerDefinition<OutageAwareConsumer>
    {
        public KillSwitchConsumerDefinition()
        {
            EndpointName = ResilienceKillSwitchSqlIntegrationTests.EndpointName;
            ConcurrentMessageLimit = ConcurrencyLimit;
        }

        protected override void ConfigureConsumer(IReceiveEndpointConfigurator endpointConfigurator)
        {
            endpointConfigurator.ReceiveBatchSize = 1;
            endpointConfigurator.UseImmediateRetry(static r => r.None());
            endpointConfigurator.UseKillSwitch(static k => k
                .SetActivationThreshold(ActivationThreshold)
                .SetTripThreshold(0.5)
                .SetRestartTimeout(RestartTimeout)
                .SetTrackingPeriod(TrackingPeriod));
        }
    }

    private sealed class KillSwitchSqlServerHost : IAsyncDisposable
    {
        private readonly WebApplication _app;

        private KillSwitchSqlServerHost(
            WebApplication app,
            Uri grpcAddress,
            ITopologyModel topologyModel)
        {
            _app = app;
            GrpcAddress = grpcAddress;
            TopologyModel = topologyModel;
        }

        public Uri GrpcAddress { get; }
        public ITopologyModel TopologyModel { get; }

        public static async Task<KillSwitchSqlServerHost> StartAsync(
            string sqlConnectionString,
            CancellationToken ct)
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.SetMinimumLevel(LogLevel.Warning);

            builder.WebHost.ConfigureKestrel(static kestrel =>
            {
                kestrel.Listen(IPAddress.Loopback, 0, static listen => listen.Protocols = HttpProtocols.Http2);
            });

            builder.Services.AddServiceBrokerService(opt =>
            {
                opt.ConnectionString = sqlConnectionString;
                opt.ProvisioningMode = ProvisioningMode.AutoCreate;
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.DialogPoolSize = 4;
                opt.ShutdownTimeout = TimeSpan.FromSeconds(10);
                opt.Endpoints.Add(new EndpointTopologyDefinition(EndpointName));
            });

            WebApplication app = builder.Build();
            app.MapServiceBrokerGrpc();

            await app.StartAsync(ct).ConfigureAwait(false);

            IServer server = app.Services.GetRequiredService<IServer>();
            string address = server.Features.Get<IServerAddressesFeature>()!.Addresses.First();

            ITopologyStateProvider topologyProvider = app.Services.GetRequiredService<ITopologyStateProvider>();
            await topologyProvider.InitializeAsync(ct).ConfigureAwait(false);

            return new KillSwitchSqlServerHost(app, new Uri(address), topologyProvider.CurrentModel);
        }

        public async ValueTask DisposeAsync()
        {
            await _app.StopAsync(CancellationToken.None).ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
        }
    }
}
