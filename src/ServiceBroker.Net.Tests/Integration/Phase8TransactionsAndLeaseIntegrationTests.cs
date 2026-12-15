using System.Collections.Concurrent;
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
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Tests.Fixtures;

namespace ServiceBroker.Net.Tests.Integration;

/// <summary>
/// Phase 8 real SQL Server 2022 + gRPC HTTP/2 integration tests covering:
/// <c>IT-TX-01</c> (atomic <c>SendBatchAsync</c> &amp; <c>PublishBatchAsync</c> commit-all / rollback-zero),
/// <c>IT-TX-02</c> (autonomous dialog pool creation surviving outer SQL rollback),
/// <c>IT-TX-03</c> (atomic consume-and-forward committing <c>RECEIVE</c> + downstream <c>SEND</c> + <c>PUBLISH</c> vs. discarding on throw), and
/// <c>IT-TX-04</c> (delivery lease heartbeat renewal sustaining long-running work vs. non-heartbeating expiry rollback &amp; redelivery).
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed class Phase8TransactionsAndLeaseIntegrationTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task AtomicSendBatchAndPublishBatchCommitAllOrRollbackZeroMessages()
    {
        // IT-TX-01: FR-047
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using BrokerServerHost server = await BrokerServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.DialogPoolSize = 4;
                opt.Endpoints.Add(new EndpointTopologyDefinition("batch-target"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("pub-sub-1"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("pub-sub-2"));
            },
            TestContext.CancellationToken);

        var capture = new TxCapture();

        // Part 1: Failure on message #4 inside BrokerEngine.SendBatchAsync rolls back messages #1..#3 leaving 0 rows in SQL queue!
        BrokerEngine engine = server.Services.GetRequiredService<BrokerEngine>();
        await engine.InitializeAsync(TestContext.CancellationToken);
        IMessageSerializer serializer = server.Services.GetRequiredService<IMessageSerializer>();
        var registry = new MessageTypeRegistry();

        ReadOnlyMemory<byte> validBody = serializer.SerializeEnvelope(
            ((SystemTextJsonMessageSerializer)serializer).CreateEnvelope(new OrderCommand("B-OK"), registry, "tx-test"));

        await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(async () =>
            await engine.SendBatchAsync(
                [
                    ("batch-target", validBody, null),
                    ("batch-target", validBody, null),
                    ("batch-target", validBody, null),
                    ("INVALID_ENDPOINT!", validBody, null), // fails on item #4 after #1..#3 were sent on tx!
                ],
                TestContext.CancellationToken));

        int remainingAfterRollback = await QueryQueueCountAsync(testDb, "q_batch_target", TestContext.CancellationToken);
        Assert.AreEqual(0, remainingAfterRollback, "Rolled-back SendBatchAsync must leave 0 messages in SQL Server queue (IT-TX-01).");

        // Part 2: Happy-path SendBatchAsync (10 commands) + PublishBatchAsync (5 events -> 2 subscribers = 10 deliveries) over gRPC
        using IHost clientHost = BuildClientHost(server.GrpcAddress, "it-tx-01-client", capture, cfg =>
        {
            cfg.ReceiveEndpoint("batch-target", ep => ep.ConfigureConsumer<BatchTargetConsumer>());
            cfg.ReceiveEndpoint("pub-sub-1", ep => ep.ConfigureConsumer<PubSub1Consumer>());
            cfg.ReceiveEndpoint("pub-sub-2", ep => ep.ConfigureConsumer<PubSub2Consumer>());
        });

        await clientHost.StartAsync(TestContext.CancellationToken);
        try
        {
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            ISendEndpoint batchEp = await bus.GetSendEndpointAsync("batch-target", TestContext.CancellationToken);

            OrderCommand[] commands = Enumerable.Range(1, 10).Select(i => new OrderCommand($"CMD-{i:D2}")).ToArray();
            await batchEp.SendBatchAsync(commands, ctx => ctx.Headers["x-batch"] = "tx01", TestContext.CancellationToken);

            OrderProcessedEvent[] events = Enumerable.Range(1, 5).Select(i => new OrderProcessedEvent($"EVT-{i:D2}")).ToArray();
            await bus.PublishBatchAsync(events, cancellationToken: TestContext.CancellationToken);

            await capture.WaitForCountAsync("batch-target", 10, TimeSpan.FromSeconds(15), TestContext.CancellationToken);
            await capture.WaitForCountAsync("pub-sub-1", 5, TimeSpan.FromSeconds(15), TestContext.CancellationToken);
            await capture.WaitForCountAsync("pub-sub-2", 5, TimeSpan.FromSeconds(15), TestContext.CancellationToken);

            Assert.AreEqual(10, capture.GetItems("batch-target").Count);
            Assert.AreEqual(5, capture.GetItems("pub-sub-1").Count);
            Assert.AreEqual(5, capture.GetItems("pub-sub-2").Count);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task AutonomousDialogCreationSurvivesOuterTransactionRollbackAndSucceedsOnNextSend()
    {
        // IT-TX-02: Start with empty DialogPool -> lazy dialog creation inside rolled-back tx -> dialog persists & next committed send succeeds!
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using BrokerServerHost server = await BrokerServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.DialogPoolSize = 1; // deterministic slot 0
                opt.Endpoints.Add(new EndpointTopologyDefinition("auto-pool-target"));
            },
            TestContext.CancellationToken);

        BrokerEngine engine = server.Services.GetRequiredService<BrokerEngine>();
        await engine.InitializeAsync(TestContext.CancellationToken);
        IMessageSerializer serializer = server.Services.GetRequiredService<IMessageSerializer>();
        var registry = new MessageTypeRegistry();

        Assert.AreEqual(0, await QueryDialogPoolCountAsync(testDb, TestContext.CancellationToken), "DialogPool must start empty.");

        ReadOnlyMemory<byte> rolledBackBody = serializer.SerializeEnvelope(
            ((SystemTextJsonMessageSerializer)serializer).CreateEnvelope(new OrderCommand("ROLLED-BACK"), registry, "tx02"));
        string targetUri = engine.ResolveTargetServiceUri("auto-pool-target");

        ISqlConnectionFactory connectionFactory = server.Services.GetRequiredService<ISqlConnectionFactory>();
        // Open outer SQL transaction, invoke SendOnTransactionAsync (triggers lazy autonomous dialog creation), then ROLLBACK!
        await using (SqlConnection conn = await connectionFactory.CreateOpenConnectionAsync(TestContext.CancellationToken))
        await using (var tx = (SqlTransaction)await conn.BeginTransactionAsync(System.Data.IsolationLevel.ReadCommitted, TestContext.CancellationToken))
        {
            await engine.SendOnTransactionAsync(
                ServiceBroker.Net.Service.Transport.SqlBrokerTransactionContext.Wrap(conn, tx),
                targetUri,
                rolledBackBody,
                cancellationToken: TestContext.CancellationToken);
            await tx.RollbackAsync(TestContext.CancellationToken);
        }

        // Outer message rolled back cleanly (0 queued), yet autonomous dialog handle survived in [sb].[DialogPool]!
        Assert.AreEqual(0, await QueryQueueCountAsync(testDb, "q_auto_pool_target", TestContext.CancellationToken));
        Assert.AreEqual(1, await QueryDialogPoolCountAsync(testDb, TestContext.CancellationToken), "Autonomous dialog handle MUST survive outer rollback (IT-TX-02).");

        Guid persistedHandle = await QueryFirstDialogHandleAsync(testDb, TestContext.CancellationToken);

        // Subsequent committed send reuses the exact persisted handle without any invalid-handle errors!
        ReadOnlyMemory<byte> committedBody = serializer.SerializeEnvelope(
            ((SystemTextJsonMessageSerializer)serializer).CreateEnvelope(new OrderCommand("COMMITTED"), registry, "tx02"));
        await engine.SendAsync("auto-pool-target", committedBody, cancellationToken: TestContext.CancellationToken);

        Assert.AreEqual(1, await QueryQueueCountAsync(testDb, "q_auto_pool_target", TestContext.CancellationToken));
        Assert.AreEqual(persistedHandle, await QueryFirstDialogHandleAsync(testDb, TestContext.CancellationToken), "Next send must reuse the autonomous persisted dialog handle.");
    }

    [TestMethod]
    public async Task AtomicConsumeAndForwardCommitsReceivePlusDownstreamSendAndPublishAndDiscardsOnFailure()
    {
        // IT-TX-03: FR-032, FR-047
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using BrokerServerHost server = await BrokerServerHost.StartAsync(
            testDb.ConnectionString,
            opt => opt.DialogPoolSize = 4,
            TestContext.CancellationToken);

        var capture = new TxCapture();
        using IHost clientHost = BuildClientHost(server.GrpcAddress, "it-tx-03-client", capture, cfg =>
        {
            cfg.ReceiveEndpoint("tx-orders-fail", ep => ep.ConfigureConsumer<ConsumeAndForwardConsumer>());
            cfg.ReceiveEndpoint("tx-orders-ok", ep => ep.ConfigureConsumer<ConsumeAndForwardConsumer>());
            cfg.ReceiveEndpoint("tx-billing", ep => ep.ConfigureConsumer<TxBillingConsumer>());
            cfg.ReceiveEndpoint("tx-audit", ep => ep.ConfigureConsumer<TxAuditConsumer>());
        });

        await clientHost.StartAsync(TestContext.CancellationToken);
        try
        {
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            ISendEndpoint failEp = await bus.GetSendEndpointAsync("tx-orders-fail", TestContext.CancellationToken);
            ISendEndpoint okEp = await bus.GetSendEndpointAsync("tx-orders-ok", TestContext.CancellationToken);

            // 1. Failing consumer buffers BOTH context.SendAsync AND context.PublishAsync, then throws -> 0 downstream messages emitted!
            await failEp.SendAsync(new OrderCommand("FAIL-ORDER"), TestContext.CancellationToken);
            await capture.WaitForCountAsync("failed-attempt", 1, TimeSpan.FromSeconds(10), TestContext.CancellationToken);
            await Task.Delay(TimeSpan.FromMilliseconds(400), TestContext.CancellationToken);

            Assert.AreEqual(0, capture.GetItems("tx-billing").Count, "Failed consumer must discard buffered downstream SendAsync.");
            Assert.AreEqual(0, capture.GetItems("tx-audit").Count, "Failed consumer must discard buffered downstream PublishAsync.");

            // 2. Succeeding consumer buffers BOTH context.SendAsync AND context.PublishAsync -> RECEIVE + SEND + PUBLISH commit atomically!
            Guid corrId = Guid.CreateVersion7();
            await okEp.SendAsync(
                new OrderCommand("OK-ORDER"),
                ctx => ctx.CorrelationId = corrId,
                TestContext.CancellationToken);

            await capture.WaitForCountAsync("tx-billing", 1, TimeSpan.FromSeconds(15), TestContext.CancellationToken);
            await capture.WaitForCountAsync("tx-audit", 1, TimeSpan.FromSeconds(15), TestContext.CancellationToken);

            CapturedTxItem billingItem = capture.GetItems("tx-billing")[0];
            CapturedTxItem auditItem = capture.GetItems("tx-audit")[0];
            Assert.AreEqual("OK-ORDER", billingItem.Value);
            Assert.AreEqual("OK-ORDER", auditItem.Value);
            Assert.AreEqual(corrId, billingItem.CorrelationId);
            Assert.AreEqual(corrId, auditItem.CorrelationId);
            Assert.AreEqual(billingItem.CausationId, auditItem.CausationId);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task DeliveryLeaseHeartbeatSustainsSlowConsumerWhileFrozenClientTriggersRollbackAndRedelivery()
    {
        // IT-TX-04: FR-046, NFR-001
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using BrokerServerHost server = await BrokerServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.DialogPoolSize = 4;
                opt.DeliveryLeaseTimeout = TimeSpan.FromSeconds(2);
                opt.MaxDeliveryLeaseDuration = TimeSpan.FromSeconds(20);
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
            },
            TestContext.CancellationToken);

        IReceiveEndpointDiagnostics receiveDiagnostics = server.Services.GetRequiredService<IReceiveEndpointDiagnostics>();

        // Part A: Active slow consumer (4.5s > 2x DeliveryLeaseTimeout) stays alive via automatic heartbeats and commits cleanly!
        var slowCapture = new TxCapture();
        using (IHost slowClient = BuildClientHost(server.GrpcAddress, "it-tx-04-heartbeat-client", slowCapture, cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = server.GrpcAddress;
                opt.ApplicationName = "it-tx-04-heartbeat-client";
                opt.DeliveryLeaseHeartbeatInterval = TimeSpan.FromMilliseconds(500);
            });
            cfg.ReceiveEndpoint("lease-renew-orders", ep => ep.ConfigureConsumer<Slow4500MsConsumer>());
        }))
        {
            await slowClient.StartAsync(TestContext.CancellationToken);
            try
            {
                ISendEndpoint ep = await slowClient.Services.GetRequiredService<IBus>().GetSendEndpointAsync("lease-renew-orders", TestContext.CancellationToken);
                await ep.SendAsync(new OrderCommand("KEEPALIVE-1"), TestContext.CancellationToken);

                await slowCapture.WaitForCountAsync("slow-done", 1, TimeSpan.FromSeconds(15), TestContext.CancellationToken);
                Assert.IsGreaterThanOrEqualTo(
                    2L,
                    receiveDiagnostics.LeaseExtensionCount,
                    $"Expected >= 2 lease heartbeat renewals during 4.5s work on a 2s lease (actual: {receiveDiagnostics.LeaseExtensionCount}; IT-TX-04).");
            }
            finally
            {
                await slowClient.StopAsync(CancellationToken.None);
            }

            Assert.AreEqual(0, await QueryQueueCountAsync(testDb, "q_lease_renew_orders", TestContext.CancellationToken));
        }

        // Part B: Frozen client (heartbeats disabled via Timeout.InfiniteTimeSpan, sleeps 8s) exceeds 2s lease ->
        // Service rolls back SQL tx cleanly & healthy second client receives & commits the redelivered message!
        var expiryCapture = new TxCapture();
        using IHost frozenClient = BuildClientHost(server.GrpcAddress, "it-tx-04-frozen-client", expiryCapture, cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = server.GrpcAddress;
                opt.ApplicationName = "it-tx-04-frozen-client";
                opt.DeliveryLeaseHeartbeatInterval = Timeout.InfiniteTimeSpan; // simulate frozen non-heartbeating client
                opt.ShutdownTimeout = TimeSpan.FromMilliseconds(500);
            });
            cfg.ReceiveEndpoint("lease-expire-orders", ep => ep.ConfigureConsumer<FrozenClientConsumer>());
        });

        using IHost healthyClient = BuildClientHost(server.GrpcAddress, "it-tx-04-healthy-client", expiryCapture, cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = server.GrpcAddress;
                opt.ApplicationName = "it-tx-04-healthy-client";
            });
            cfg.ReceiveEndpoint("lease-expire-orders", ep => ep.ConfigureConsumer<HealthyRecoveryConsumer>());
        });

        await frozenClient.StartAsync(TestContext.CancellationToken);
        try
        {
            ISendEndpoint ep = await frozenClient.Services.GetRequiredService<IBus>().GetSendEndpointAsync("lease-expire-orders", TestContext.CancellationToken);
            await ep.SendAsync(new OrderCommand("REDELIVER-ME"), TestContext.CancellationToken);

            // Wait until frozen client has grabbed the message and hung inside ConsumeAsync without heartbeating
            await expiryCapture.WaitForCountAsync("frozen-entered", 1, TimeSpan.FromSeconds(10), TestContext.CancellationToken);

            // Now connect healthy second client; when frozen client's 2s lease expires, Service rolls back SQL tx and healthy client consumes it!
            await healthyClient.StartAsync(TestContext.CancellationToken);
            await expiryCapture.WaitForCountAsync("healthy-recovered", 1, TimeSpan.FromSeconds(15), TestContext.CancellationToken);

            Assert.IsGreaterThanOrEqualTo(
                1L,
                receiveDiagnostics.LeaseExpirationCount,
                "Expected Service to expire the non-heartbeating lease and roll back SQL tx cleanly (IT-TX-04).");
            Assert.AreEqual("REDELIVER-ME", expiryCapture.GetItems("healthy-recovered")[0].Value);
        }
        finally
        {
            await healthyClient.StopAsync(CancellationToken.None);
            await frozenClient.StopAsync(CancellationToken.None);
        }

        Assert.AreEqual(0, await QueryQueueCountAsync(testDb, "q_lease_expire_orders", TestContext.CancellationToken));
    }

    private static async Task<int> QueryQueueCountAsync(IsolatedTestDatabase testDb, string queueName, CancellationToken ct)
    {
        await using SqlConnection conn = await testDb.CreateConnectionFactory().CreateOpenConnectionAsync(ct);
        await using var cmd = new SqlCommand($"SELECT COUNT(*) FROM [sb].[{queueName}];", conn);
        return Convert.ToInt32(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task<int> QueryDialogPoolCountAsync(IsolatedTestDatabase testDb, CancellationToken ct)
    {
        await using SqlConnection conn = await testDb.CreateConnectionFactory().CreateOpenConnectionAsync(ct);
        await using var cmd = new SqlCommand("SELECT COUNT(*) FROM [sb].[DialogPool];", conn);
        return Convert.ToInt32(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task<Guid> QueryFirstDialogHandleAsync(IsolatedTestDatabase testDb, CancellationToken ct)
    {
        await using SqlConnection conn = await testDb.CreateConnectionFactory().CreateOpenConnectionAsync(ct);
        await using var cmd = new SqlCommand("SELECT TOP (1) [ConversationHandle] FROM [sb].[DialogPool];", conn);
        return (Guid)(await cmd.ExecuteScalarAsync(ct))!;
    }

    private static IHost BuildClientHost(
        Uri grpcAddress,
        string appName,
        TxCapture capture,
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
                opt.ProvisioningMode = ProvisioningMode.AutoCreate;
                configure(opt);
            });

            WebApplication app = builder.Build();
            app.MapServiceBrokerGrpc();

            await app.StartAsync(cancellationToken).ConfigureAwait(false);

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

    [MessageType("urn:message:it8:order-command:v1")]
    private sealed record OrderCommand(string OrderId);

    [MessageType("urn:message:it8:charge-billing:v1")]
    private sealed record ChargeBillingCommand(string OrderId);

    [MessageType("urn:message:it8:order-processed:v1")]
    private sealed record OrderProcessedEvent(string OrderId);

    private sealed record CapturedTxItem(Guid MessageId, Guid? CorrelationId, Guid? CausationId, string Value);

    private sealed class TxCapture
    {
        private readonly ConcurrentDictionary<string, List<CapturedTxItem>> _buckets = new(StringComparer.Ordinal);
        private readonly ConcurrentDictionary<string, List<(int Target, TaskCompletionSource Tcs)>> _waiters = new(StringComparer.Ordinal);
        private readonly Lock _sync = new();

        public void Record(string bucket, CapturedTxItem item)
        {
            lock (_sync)
            {
                List<CapturedTxItem> list = _buckets.GetOrAdd(bucket, static _ => []);
                list.Add(item);
                if (_waiters.TryGetValue(bucket, out List<(int Target, TaskCompletionSource Tcs)>? waiters))
                {
                    foreach ((int target, TaskCompletionSource tcs) in waiters)
                    {
                        if (list.Count >= target)
                        {
                            tcs.TrySetResult();
                        }
                    }
                }
            }
        }

        public IReadOnlyList<CapturedTxItem> GetItems(string bucket)
        {
            lock (_sync)
            {
                return _buckets.TryGetValue(bucket, out List<CapturedTxItem>? list) ? [.. list] : [];
            }
        }

        public async Task WaitForCountAsync(string bucket, int targetCount, TimeSpan timeout, CancellationToken ct)
        {
            TaskCompletionSource tcs;
            lock (_sync)
            {
                if (_buckets.TryGetValue(bucket, out List<CapturedTxItem>? list) && list.Count >= targetCount)
                {
                    return;
                }

                tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                _waiters.GetOrAdd(bucket, static _ => []).Add((targetCount, tcs));
            }

            await tcs.Task.WaitAsync(timeout, ct);
        }
    }

    private sealed class BatchTargetConsumer(TxCapture capture) : IConsumer<OrderCommand>
    {
        public Task ConsumeAsync(ConsumeContext<OrderCommand> context, CancellationToken cancellationToken = default)
        {
            capture.Record("batch-target", new CapturedTxItem(context.MessageId, context.CorrelationId, context.CausationId, context.Message.OrderId));
            return Task.CompletedTask;
        }
    }

    private sealed class PubSub1Consumer(TxCapture capture) : IConsumer<OrderProcessedEvent>
    {
        public Task ConsumeAsync(ConsumeContext<OrderProcessedEvent> context, CancellationToken cancellationToken = default)
        {
            capture.Record("pub-sub-1", new CapturedTxItem(context.MessageId, context.CorrelationId, context.CausationId, context.Message.OrderId));
            return Task.CompletedTask;
        }
    }

    private sealed class PubSub2Consumer(TxCapture capture) : IConsumer<OrderProcessedEvent>
    {
        public Task ConsumeAsync(ConsumeContext<OrderProcessedEvent> context, CancellationToken cancellationToken = default)
        {
            capture.Record("pub-sub-2", new CapturedTxItem(context.MessageId, context.CorrelationId, context.CausationId, context.Message.OrderId));
            return Task.CompletedTask;
        }
    }

    private sealed class ConsumeAndForwardConsumer(TxCapture capture) : IConsumer<OrderCommand>
    {
        public async Task ConsumeAsync(ConsumeContext<OrderCommand> context, CancellationToken cancellationToken = default)
        {
            ISendEndpoint billing = await context.GetSendEndpointAsync("tx-billing", cancellationToken);
            await billing.SendAsync(new ChargeBillingCommand(context.Message.OrderId), cancellationToken);
            await context.PublishAsync(new OrderProcessedEvent(context.Message.OrderId), cancellationToken);

            if (string.Equals(context.Message.OrderId, "FAIL-ORDER", StringComparison.Ordinal))
            {
                capture.Record("failed-attempt", new CapturedTxItem(context.MessageId, context.CorrelationId, context.CausationId, context.Message.OrderId));
                throw new InvalidOperationException("Simulated consumer failure after downstream Send + Publish.");
            }
        }
    }

    private sealed class TxBillingConsumer(TxCapture capture) : IConsumer<ChargeBillingCommand>
    {
        public Task ConsumeAsync(ConsumeContext<ChargeBillingCommand> context, CancellationToken cancellationToken = default)
        {
            capture.Record("tx-billing", new CapturedTxItem(context.MessageId, context.CorrelationId, context.CausationId, context.Message.OrderId));
            return Task.CompletedTask;
        }
    }

    private sealed class TxAuditConsumer(TxCapture capture) : IConsumer<OrderProcessedEvent>
    {
        public Task ConsumeAsync(ConsumeContext<OrderProcessedEvent> context, CancellationToken cancellationToken = default)
        {
            capture.Record("tx-audit", new CapturedTxItem(context.MessageId, context.CorrelationId, context.CausationId, context.Message.OrderId));
            return Task.CompletedTask;
        }
    }

    private sealed class Slow4500MsConsumer(TxCapture capture) : IConsumer<OrderCommand>
    {
        public async Task ConsumeAsync(ConsumeContext<OrderCommand> context, CancellationToken cancellationToken = default)
        {
            await Task.Delay(TimeSpan.FromMilliseconds(4_500), cancellationToken);
            capture.Record("slow-done", new CapturedTxItem(context.MessageId, context.CorrelationId, context.CausationId, context.Message.OrderId));
        }
    }

    private sealed class FrozenClientConsumer(TxCapture capture) : IConsumer<OrderCommand>
    {
        public async Task ConsumeAsync(ConsumeContext<OrderCommand> context, CancellationToken cancellationToken = default)
        {
            capture.Record("frozen-entered", new CapturedTxItem(context.MessageId, context.CorrelationId, context.CausationId, context.Message.OrderId));
            await Task.Delay(TimeSpan.FromSeconds(10), cancellationToken);
        }
    }

    private sealed class HealthyRecoveryConsumer(TxCapture capture) : IConsumer<OrderCommand>
    {
        public Task ConsumeAsync(ConsumeContext<OrderCommand> context, CancellationToken cancellationToken = default)
        {
            capture.Record("healthy-recovered", new CapturedTxItem(context.MessageId, context.CorrelationId, context.CausationId, context.Message.OrderId));
            return Task.CompletedTask;
        }
    }
}
