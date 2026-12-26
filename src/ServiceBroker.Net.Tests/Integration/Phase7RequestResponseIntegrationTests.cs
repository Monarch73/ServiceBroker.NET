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
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Tests.Fixtures;

namespace ServiceBroker.Net.Tests.Integration;

/// <summary>
/// Phase 7 real SQL Server 2022 + gRPC HTTP/2 integration tests verifying <c>IT-MSG-05</c>, <c>FR-029</c>–<c>FR-031</c>,
/// <c>ADR-009</c>, and <c>OQ-03</c> (dual-mode dynamic &amp; static pre-provisioned reply endpoints):
/// single response, discriminated dual response, fast remote fault propagation, timeout with clean dialog closure,
/// and concurrent multi-replica reply routing isolation across 2 <c>Service</c> replicas and 2 <c>Client</c> hosts.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed class Phase7RequestResponseIntegrationTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task RequestResponseSupportsSingleDualResponsesFaultsTimeoutsAndMultiReplicaIsolation()
    {
        // IT-MSG-05: 2 Service replicas (Replica 1 dynamic AutoCreate reply queue + Replica 2 static pre-provisioned ValidateOnly reply queue)
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);

        // Pre-provision static reply endpoint "static-rep2" + "inventory" endpoint via Replica 1 startup so Replica 2 can run in zero-DDL ValidateOnly mode!
        BrokerServerHost service1 = await BrokerServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ProvisioningMode = ProvisioningMode.AutoCreate;
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.Endpoints.Add(new EndpointTopologyDefinition("inventory"));
            },
            TestContext.CancellationToken);

        // Pre-provision the static reply endpoint used by Replica 2 (simulating DBA script deployment; OQ-03)
        await ProvisionStaticReplyEndpointAsync(testDb, "static-rep2", TestContext.CancellationToken);

        BrokerServerHost service2 = await BrokerServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ProvisioningMode = ProvisioningMode.ValidateOnly;
                opt.ReplyEndpointName = "static-rep2";
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.Endpoints.Add(new EndpointTopologyDefinition("inventory"));
            },
            TestContext.CancellationToken);

        using IHost client1 = BuildClientHost(service1.GrpcAddress, "it-msg-05-client-1", cfg =>
        {
            cfg.ReceiveEndpoint("inventory", ep =>
            {
                ep.ConcurrencyLimit = 4;
                ep.ConfigureConsumer<InventoryRequestConsumer>();
            });
        });
        using IHost client2 = BuildClientHost(service2.GrpcAddress, "it-msg-05-client-2", cfg =>
        {
            cfg.ReceiveEndpoint("inventory", ep =>
            {
                ep.ConcurrencyLimit = 4;
                ep.ConfigureConsumer<InventoryRequestConsumer>();
            });
        });

        string? dynamicReplyQueueName = null;
        await client1.StartAsync(TestContext.CancellationToken);
        await client2.StartAsync(TestContext.CancellationToken);
        try
        {
            IBus bus1 = client1.Services.GetRequiredService<IBus>();
            IBus bus2 = client2.Services.GetRequiredService<IBus>();

            // 1. Single typed response happy path (explicit destinationEndpoint + CorrelationId & headers)
            Guid correlation = Guid.CreateVersion7();
            IRequestClient<CheckInventoryRequest> reqClient1 = bus1.CreateRequestClient<CheckInventoryRequest>("inventory", TimeSpan.FromSeconds(10));
            Response<InventoryAvailable> singleResp = await reqClient1.GetResponseAsync<InventoryAvailable>(
                new CheckInventoryRequest("SKU-WIDGET", 5),
                ctx =>
                {
                    ctx.CorrelationId = correlation;
                    ctx.Headers["x-trace-tag"] = "it-msg-05";
                },
                TestContext.CancellationToken);

            Assert.AreEqual("SKU-WIDGET", singleResp.Message.Sku);
            Assert.AreEqual(100, singleResp.Message.AvailableQuantity);
            Assert.AreEqual(correlation, singleResp.CorrelationId);
            Assert.AreEqual("inventory-ok", singleResp.Headers["x-responder"]);

            // Capture Replica 1's dynamic reply queue name to confirm cleanup on shutdown!
            ReplyEndpointManager replyMgr1 = service1.Services.GetRequiredService<ReplyEndpointManager>();
            ReplyEndpointManager replyMgr2 = service2.Services.GetRequiredService<ReplyEndpointManager>();
            Assert.IsTrue(replyMgr1.IsDynamicReplyEndpoint);
            Assert.IsFalse(replyMgr2.IsDynamicReplyEndpoint);
            Assert.AreEqual("q_reply_static_rep2", replyMgr2.ReplyQueueName);
            dynamicReplyQueueName = replyMgr1.ReplyQueueName;
            Assert.IsNotNull(dynamicReplyQueueName);

            // 2. Dual discriminated response (Response<T1, T2>) via DI-injected scoped IRequestClient<T> (auto-resolving destination from [sb].[Subscriptions]!)
            await using (AsyncServiceScope scope = client2.Services.CreateAsyncScope())
            {
                IRequestClient<CheckInventoryRequest> autoClient = scope.ServiceProvider.GetRequiredService<IRequestClient<CheckInventoryRequest>>();

                Response<InventoryAvailable, InventoryInsufficient> found = await autoClient.GetResponseAsync<InventoryAvailable, InventoryInsufficient>(
                    new CheckInventoryRequest("SKU-OK", 10),
                    TestContext.CancellationToken,
                    TimeSpan.FromSeconds(10));
                Assert.IsTrue(found.Is(out Response<InventoryAvailable>? available));
                Assert.AreEqual(100, available.Message.AvailableQuantity);

                Response<InventoryAvailable, InventoryInsufficient> shortStock = await autoClient.GetResponseAsync<InventoryAvailable, InventoryInsufficient>(
                    new CheckInventoryRequest("SKU-BIG", 500),
                    TestContext.CancellationToken,
                    TimeSpan.FromSeconds(10));
                Assert.IsTrue(shortStock.Is(out Response<InventoryInsufficient>? insufficient));
                Assert.AreEqual("SKU-BIG", insufficient.Message.Sku);
                Assert.AreEqual(500, insufficient.Message.RequestedQuantity);
            }

            // 3. Remote consumer exception propagates fast (< 5s, not waiting 30s timeout) as RequestFaultException (FR-031)
            var faultSw = Stopwatch.StartNew();
            var faultEx = await Assert.ThrowsExactlyAsync<RequestFaultException>(async () =>
                await reqClient1.GetResponseAsync<InventoryAvailable>(
                    new CheckInventoryRequest("FAULT-SKU", 1),
                    TestContext.CancellationToken,
                    TimeSpan.FromSeconds(20)));
            faultSw.Stop();

            Assert.IsLessThan(5_000L, faultSw.ElapsedMilliseconds, $"Fault reply should fail fast (actual: {faultSw.ElapsedMilliseconds} ms).");
            Assert.AreEqual(typeof(InvalidOperationException).FullName, faultEx.RemoteExceptionType);
            Assert.Contains("Catalog validation error for FAULT-SKU", faultEx.RemoteMessage, StringComparison.Ordinal);

            // 4. Slow consumer exceeds timeout -> throws RequestTimeoutException cleanly (FR-029)
            await Assert.ThrowsExactlyAsync<RequestTimeoutException>(async () =>
                await reqClient1.GetResponseAsync<InventoryAvailable>(
                    new CheckInventoryRequest("SLOW-SKU", 1),
                    TestContext.CancellationToken,
                    TimeSpan.FromMilliseconds(500)));

            // 5. Multi-replica isolation (FR-030): 20 concurrent requests across BOTH Service replicas (10 via Replica 1 dynamic + 10 via Replica 2 static)
            IRequestClient<CheckInventoryRequest> reqClient2 = bus2.CreateRequestClient<CheckInventoryRequest>("inventory", TimeSpan.FromSeconds(15));
            Task<(string ExpectedSku, Response<InventoryAvailable> Actual)>[] concurrentTasks = Enumerable.Range(1, 20)
                .Select(async i =>
                {
                    string sku = $"SKU-ISO-{i:D2}";
                    IRequestClient<CheckInventoryRequest> targetClient = (i % 2 == 1) ? reqClient1 : reqClient2;
                    Response<InventoryAvailable> resp = await targetClient.GetResponseAsync<InventoryAvailable>(
                        new CheckInventoryRequest(sku, i),
                        TestContext.CancellationToken);
                    return (sku, resp);
                })
                .ToArray();

            (string ExpectedSku, Response<InventoryAvailable> Actual)[] results = await Task.WhenAll(concurrentTasks);
            foreach ((string expectedSku, Response<InventoryAvailable> actual) in results)
            {
                Assert.AreEqual(expectedSku, actual.Message.Sku, "Every concurrent request MUST receive its exact correlated reply across replicas.");
            }

            // Verify zero leaked DI endpoints once closures settle
            int leakedDi = await WaitForZeroLeakedDiEndpointsAsync(testDb, TimeSpan.FromSeconds(10), TestContext.CancellationToken);
            Assert.AreEqual(0, leakedDi, "Request/Response dialogs must close cleanly without leaving DI endpoints.");
        }
        finally
        {
            await client1.StopAsync(CancellationToken.None);
            await client2.StopAsync(CancellationToken.None);
            await service1.DisposeAsync();
            await service2.DisposeAsync();
        }

        // Verify Replica 1's dynamic reply queue was cleanly dropped on shutdown (ADR-009)
        if (dynamicReplyQueueName is not null)
        {
            await using SqlConnection conn = await testDb.CreateConnectionFactory().CreateOpenConnectionAsync(TestContext.CancellationToken);
            await using var cmd = new SqlCommand(
                """
                SELECT COUNT(*)
                FROM sys.service_queues AS q
                INNER JOIN sys.schemas AS s ON q.schema_id = s.schema_id
                WHERE s.name = N'sb' AND q.name = @queueName;
                """,
                conn);
            cmd.Parameters.Add(new SqlParameter("@queueName", System.Data.SqlDbType.NVarChar, 128) { Value = dynamicReplyQueueName });
            int exists = Convert.ToInt32(await cmd.ExecuteScalarAsync(TestContext.CancellationToken), CultureInfo.InvariantCulture);
            Assert.AreEqual(0, exists, $"Dynamic reply queue '{dynamicReplyQueueName}' should be dropped cleanly on graceful Service shutdown.");
        }
    }

    private static async Task ProvisionStaticReplyEndpointAsync(
        IsolatedTestDatabase testDb,
        string replySlug,
        CancellationToken ct)
    {
        var topoOptions = new TopologyOptions
        {
            ReplyEndpointName = replySlug,
            ProvisioningMode = ProvisioningMode.AutoCreate,
        };
        var model = ServiceBroker.Net.Service.Topology.TopologyModel.Build(topoOptions);
        var provisioner = new ServiceBroker.Net.Service.Topology.TopologyProvisioner(testDb.CreateConnectionFactory());
        await provisioner.ProvisionAsync(model, topoOptions, ct);
    }

    private static async Task<int> WaitForZeroLeakedDiEndpointsAsync(
        IsolatedTestDatabase testDb,
        TimeSpan timeout,
        CancellationToken ct)
    {
        var sw = Stopwatch.StartNew();
        int count = -1;
        while (sw.Elapsed < timeout)
        {
            await using SqlConnection conn = await testDb.CreateConnectionFactory().CreateOpenConnectionAsync(ct);
            await using var cmd = new SqlCommand("SELECT COUNT(*) FROM sys.conversation_endpoints WHERE state = 'DI';", conn);
            count = Convert.ToInt32(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
            if (count == 0)
            {
                return 0;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(200), ct);
        }

        return count;
    }

    private static IHost BuildClientHost(
        Uri grpcAddress,
        string appName,
        Action<IServiceBrokerClientConfigurator> configureEndpoints)
    {
        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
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

    private sealed class BrokerServerHost : IAsyncDisposable
    {
        private readonly WebApplication _app;

        private BrokerServerHost(WebApplication app, Uri grpcAddress)
        {
            _app = app;
            GrpcAddress = grpcAddress;
        }

        public Uri GrpcAddress { get; }
        public IServiceProvider Services => _app.Services;

        public static async Task<BrokerServerHost> StartAsync(
            string sqlConnectionString,
            Action<SqlServerTransportOptions> configure,
            CancellationToken cancellationToken)
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.SetMinimumLevel(LogLevel.Warning);
            builder.WebHost.ConfigureKestrel(kestrel =>
            {
                kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
            });

            builder.Services.AddServiceBrokerService(opt =>
            {
                opt.ConnectionString = sqlConnectionString;
                configure(opt);
            });

            WebApplication app = builder.Build();
            app.MapServiceBrokerGrpc();

            await app.StartAsync(cancellationToken).ConfigureAwait(false);
            await app.Services.GetRequiredService<BrokerEngine>().InitializeAsync(cancellationToken).ConfigureAwait(false);

            IServer server = app.Services.GetRequiredService<IServer>();
            string address = server.Features.Get<IServerAddressesFeature>()!.Addresses.First();
            return new BrokerServerHost(app, new Uri(address));
        }

        public async ValueTask DisposeAsync()
        {
            await _app.StopAsync(CancellationToken.None).ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
        }
    }

    [MessageType("urn:message:it7:check-inventory:v1")]
    private sealed record CheckInventoryRequest(string Sku, int Quantity);

    [MessageType("urn:message:it7:inventory-available:v1")]
    private sealed record InventoryAvailable(string Sku, int AvailableQuantity);

    [MessageType("urn:message:it7:inventory-insufficient:v1")]
    private sealed record InventoryInsufficient(string Sku, int AvailableQuantity, int RequestedQuantity);

    private sealed class InventoryRequestConsumer : IConsumer<CheckInventoryRequest>
    {
        public async Task ConsumeAsync(ConsumeContext<CheckInventoryRequest> context, CancellationToken cancellationToken = default)
        {
            if (string.Equals(context.Message.Sku, "FAULT-SKU", StringComparison.Ordinal))
            {
                throw new InvalidOperationException("Catalog validation error for FAULT-SKU.");
            }

            if (string.Equals(context.Message.Sku, "SLOW-SKU", StringComparison.Ordinal))
            {
                await Task.Delay(TimeSpan.FromSeconds(3), cancellationToken);
            }

            if (context.Message.Quantity <= 100)
            {
                await context.RespondAsync(
                    new InventoryAvailable(context.Message.Sku, 100),
                    ctx => ctx.Headers["x-responder"] = "inventory-ok",
                    cancellationToken);
            }
            else
            {
                await context.RespondAsync(
                    new InventoryInsufficient(context.Message.Sku, 100, context.Message.Quantity),
                    cancellationToken);
            }
        }
    }
}
