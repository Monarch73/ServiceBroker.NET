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
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Tests.Fixtures;

namespace ServiceBroker.Net.Tests.Integration;

/// <summary>
/// Phase 6 real SQL Server 2022 + gRPC HTTP/2 integration tests covering:
/// <c>IT-MSG-03</c> (3-subscriber native multicast <c>SEND</c>, 0-subscriber publish, polymorphic dispatch &amp; per-endpoint deduplication,
/// atomic downstream <c>context.PublishAsync</c>, and durable subscription retention on client disconnect) and
/// <c>IT-MSG-04</c> (multicast broken-handle detection, autonomous refresh, and transparent retry delivering to all 3 subscribers).
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed class Phase6PubSubIntegrationTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task PublishMulticastDeliversToThreeSubscribersHandlesZeroSubscribersAndDeduplicatesPolymorphicEvents()
    {
        // IT-MSG-03: FR-025, FR-026, FR-027, FR-028
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using BrokerServerHost server = await BrokerServerHost.StartAsync(
            testDb.ConnectionString,
            opt => opt.DialogPoolSize = 4,
            TestContext.CancellationToken);

        var capture = new PubSubCapture();

        using IHost clientHost = BuildClientHost(server.GrpcAddress, "it-msg-03-client", capture, cfg =>
        {
            cfg.AddMessageType<GoldOrderSubmittedEvent>();
            cfg.ReceiveEndpoint("billing", ep => ep.ConfigureConsumer<BillingOrderSubmittedConsumer>());
            cfg.ReceiveEndpoint("shipping", ep => ep.ConfigureConsumer<ShippingOrderSubmittedConsumer>());
            cfg.ReceiveEndpoint("analytics", ep => ep.ConfigureConsumer<AnalyticsOrderSubmittedConsumer>());
            cfg.ReceiveEndpoint("base-audit", ep => ep.ConfigureConsumer<BaseAuditInterfaceConsumer>());
            cfg.ReceiveEndpoint("vip-audit", ep =>
            {
                // Subscribes to BOTH concrete GoldOrderSubmittedEvent AND base interface IOrderSubmittedEvent
                // Broker MUST deduplicate by SubscriberService so SQL delivers exactly 1 queue message to [sb].[q_vip_audit]
                ep.ConfigureConsumer<VipConcreteConsumer>();
                ep.ConfigureConsumer<VipInterfaceConsumer>();
            });
            cfg.ReceiveEndpoint("downstream-notify", ep => ep.ConfigureConsumer<DownstreamNotificationConsumer>());
        });

        await clientHost.StartAsync(TestContext.CancellationToken);
        try
        {
            // Verify durable rows were upserted in [sb].[Subscriptions] (FR-026)
            int persistedSubRows = await QuerySubscriptionCountAsync(testDb, TestContext.CancellationToken);
            Assert.IsGreaterThanOrEqualTo(7, persistedSubRows, "Expected all endpoint subscriptions persisted in [sb].[Subscriptions].");

            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            MulticastPublishEndpoint multicast = server.Services.GetRequiredService<MulticastPublishEndpoint>();

            // 1. 0-subscriber publish succeeds cleanly without error (FR-025)
            long unsubBefore = multicast.UnsubscribedPublishCount;
            await bus.PublishAsync(new UnsubscribedEvent("nobody-listening"), TestContext.CancellationToken);
            Assert.AreEqual(unsubBefore + 1, multicast.UnsubscribedPublishCount);

            // 2. 3-way native SQL multicast SEND (FR-025, FR-027) + atomic downstream context.PublishAsync from billing!
            long multicastSendsBefore = multicast.MulticastSqlSendCount;
            Guid rootCorrelation = Guid.CreateVersion7();
            await bus.PublishAsync(
                new OrderSubmittedEvent("ORD-MCAST-1", 250m),
                ctx =>
                {
                    ctx.CorrelationId = rootCorrelation;
                    ctx.PartitionKey = "cust-77";
                    ctx.Headers["x-source"] = "it-msg-03";
                },
                TestContext.CancellationToken);

            // Wait for billing + shipping + analytics + downstream-notify (published atomically by billing consumer!)
            await capture.WaitForCountAsync("billing", 1, TimeSpan.FromSeconds(15), TestContext.CancellationToken);
            await capture.WaitForCountAsync("shipping", 1, TimeSpan.FromSeconds(15), TestContext.CancellationToken);
            await capture.WaitForCountAsync("analytics", 1, TimeSpan.FromSeconds(15), TestContext.CancellationToken);
            await capture.WaitForCountAsync("downstream-notify", 1, TimeSpan.FromSeconds(15), TestContext.CancellationToken);

            // 1 SQL multicast SEND for the 3-way fanout + 1 SQL SEND for billing's atomic downstream publish = +2 total!
            Assert.AreEqual(
                multicastSendsBefore + 2,
                multicast.MulticastSqlSendCount,
                "Publishing to 3 subscribers MUST execute a single native SQL multicast SEND statement (FR-027).");

            CapturedDelivery downstream = capture.GetDeliveries("downstream-notify")[0];
            Assert.AreEqual(rootCorrelation, downstream.CorrelationId, "Atomic downstream publish must inherit CorrelationId.");
            Assert.AreEqual(capture.GetDeliveries("billing")[0].MessageId, downstream.CausationId, "Atomic downstream publish must set CausationId = billing MessageId.");

            // 3. Polymorphic event dispatch & per-endpoint deduplication (FR-028)
            long polySendsBefore = multicast.MulticastSqlSendCount;
            await bus.PublishAsync(new GoldOrderSubmittedEvent("ORD-VIP-9", 5_000m, "Diamond"), TestContext.CancellationToken);

            await capture.WaitForCountAsync("base-audit", 1, TimeSpan.FromSeconds(15), TestContext.CancellationToken);
            await capture.WaitForCountAsync("vip-concrete", 1, TimeSpan.FromSeconds(15), TestContext.CancellationToken);
            await capture.WaitForCountAsync("vip-interface", 1, TimeSpan.FromSeconds(15), TestContext.CancellationToken);

            // Exactly 1 multicast SEND to 2 unique services (base-audit + vip-audit), delivering 1 queue message to vip-audit (not 2!)
            Assert.AreEqual(polySendsBefore + 1, multicast.MulticastSqlSendCount);
            Assert.AreEqual(1, capture.GetDeliveries("base-audit").Count);
            Assert.AreEqual(1, capture.GetDeliveries("vip-concrete").Count);
            Assert.AreEqual(1, capture.GetDeliveries("vip-interface").Count);
            Assert.AreEqual(
                capture.GetDeliveries("vip-concrete")[0].MessageId,
                capture.GetDeliveries("vip-interface")[0].MessageId,
                "vip-audit must receive a single deduplicated message dispatched to both local consumers.");
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }

        // 4. Safe unsubscription policy (ADR-007): disconnecting client MUST NOT delete [sb].[Subscriptions] rows
        int remainingSubRows = await QuerySubscriptionCountAsync(testDb, TestContext.CancellationToken);
        Assert.IsGreaterThanOrEqualTo(7, remainingSubRows, "Disconnecting a client must retain durable [sb].[Subscriptions] rows (ADR-007).");
    }

    [TestMethod]
    public async Task MulticastPublishDetectsBrokenSubscriberHandleRefreshesSlotAutonomouslyAndDeliversToAllThree()
    {
        // IT-MSG-04: Manually end 1 of 3 pooled subscriber dialogs in SQL -> next PublishAsync detects broken handle, refreshes it, delivers to all 3
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using BrokerServerHost server = await BrokerServerHost.StartAsync(
            testDb.ConnectionString,
            opt => opt.DialogPoolSize = 1, // Single slot per subscriber makes breaking slot 0 deterministic
            TestContext.CancellationToken);

        var capture = new PubSubCapture();

        using IHost clientHost = BuildClientHost(server.GrpcAddress, "it-msg-04-client", capture, cfg =>
        {
            cfg.ReceiveEndpoint("sub-a", ep => ep.ConfigureConsumer<SubAConsumer>());
            cfg.ReceiveEndpoint("sub-b", ep => ep.ConfigureConsumer<SubBConsumer>());
            cfg.ReceiveEndpoint("sub-c", ep => ep.ConfigureConsumer<SubCConsumer>());
        });

        await clientHost.StartAsync(TestContext.CancellationToken);
        try
        {
            IBus bus = clientHost.Services.GetRequiredService<IBus>();

            // Warm-up publish populates all 3 pooled dialogs in [sb].[DialogPool]
            await bus.PublishAsync(new OrderSubmittedEvent("ORD-WARMUP", 10m), TestContext.CancellationToken);
            await capture.WaitForCountAsync("sub-a", 1, TimeSpan.FromSeconds(15), TestContext.CancellationToken);
            await capture.WaitForCountAsync("sub-b", 1, TimeSpan.FromSeconds(15), TestContext.CancellationToken);
            await capture.WaitForCountAsync("sub-c", 1, TimeSpan.FromSeconds(15), TestContext.CancellationToken);

            // Manually break sub-b's initiator conversation handle directly in SQL Server (leaving sub-a & sub-c healthy!)
            await using (SqlConnection sqlConn = await testDb.CreateConnectionFactory().CreateOpenConnectionAsync(TestContext.CancellationToken))
            await using (var selectCmd = new SqlCommand(
                """
                SELECT TOP (1) [ConversationHandle]
                FROM [sb].[DialogPool]
                WHERE [TargetService] = N'//servicebroker.net/services/sub-b';
                """,
                sqlConn))
            {
                Guid brokenHandle = (Guid)(await selectCmd.ExecuteScalarAsync(TestContext.CancellationToken))!;
                await using var endCmd = new SqlCommand("END CONVERSATION @h;", sqlConn);
                endCmd.Parameters.Add(new SqlParameter("@h", System.Data.SqlDbType.UniqueIdentifier) { Value = brokenHandle });
                await endCmd.ExecuteNonQueryAsync(TestContext.CancellationToken);
            }

            // Next publish hits broken sub-b handle inside native multicast SEND -> Service must probe, refresh ONLY broken slot, and deliver to ALL 3!
            await bus.PublishAsync(new OrderSubmittedEvent("ORD-RECOVERED", 99m), TestContext.CancellationToken);

            await capture.WaitForCountAsync("sub-a", 2, TimeSpan.FromSeconds(15), TestContext.CancellationToken);
            await capture.WaitForCountAsync("sub-b", 2, TimeSpan.FromSeconds(15), TestContext.CancellationToken);
            await capture.WaitForCountAsync("sub-c", 2, TimeSpan.FromSeconds(15), TestContext.CancellationToken);

            MulticastPublishEndpoint multicast = server.Services.GetRequiredService<MulticastPublishEndpoint>();
            Assert.IsGreaterThanOrEqualTo(
                1L,
                multicast.BrokenMulticastRecoveryCount,
                "Expected MulticastPublishEndpoint to detect the broken handle and recover transparently (IT-MSG-04).");

            Assert.AreEqual("ORD-RECOVERED", capture.GetDeliveries("sub-a")[1].OrderId);
            Assert.AreEqual("ORD-RECOVERED", capture.GetDeliveries("sub-b")[1].OrderId);
            Assert.AreEqual("ORD-RECOVERED", capture.GetDeliveries("sub-c")[1].OrderId);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    private static async Task<int> QuerySubscriptionCountAsync(IsolatedTestDatabase testDb, CancellationToken ct)
    {
        await using SqlConnection conn = await testDb.CreateConnectionFactory().CreateOpenConnectionAsync(ct);
        await using var cmd = new SqlCommand("SELECT COUNT(*) FROM [sb].[Subscriptions];", conn);
        return Convert.ToInt32(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static IHost BuildClientHost(
        Uri grpcAddress,
        string appName,
        PubSubCapture capture,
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

    [MessageType("urn:message:it6:order-submitted:v1")]
    private sealed record OrderSubmittedEvent(string OrderId, decimal Amount);

    [MessageType("urn:message:it6:order-submitted-iface:v1")]
    private interface IOrderSubmittedEvent
    {
        string OrderId { get; }
        decimal Amount { get; }
    }

    [MessageType("urn:message:it6:gold-order-submitted:v1")]
    private sealed record GoldOrderSubmittedEvent(string OrderId, decimal Amount, string Tier) : IOrderSubmittedEvent;

    [MessageType("urn:message:it6:billing-notified:v1")]
    private sealed record BillingNotifiedEvent(string OrderId);

    [MessageType("urn:message:it6:unsubscribed:v1")]
    private sealed record UnsubscribedEvent(string Reason);

    private sealed record CapturedDelivery(Guid MessageId, Guid? CorrelationId, Guid? CausationId, string OrderId);

    private sealed class PubSubCapture
    {
        private readonly ConcurrentDictionary<string, List<CapturedDelivery>> _byBucket = new(StringComparer.Ordinal);
        private readonly ConcurrentDictionary<string, List<(int Target, TaskCompletionSource Tcs)>> _waiters = new(StringComparer.Ordinal);
        private readonly Lock _sync = new();

        public void Record(string bucket, CapturedDelivery delivery)
        {
            lock (_sync)
            {
                List<CapturedDelivery> list = _byBucket.GetOrAdd(bucket, static _ => []);
                list.Add(delivery);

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

        public IReadOnlyList<CapturedDelivery> GetDeliveries(string bucket)
        {
            lock (_sync)
            {
                return _byBucket.TryGetValue(bucket, out List<CapturedDelivery>? list) ? [.. list] : [];
            }
        }

        public async Task WaitForCountAsync(string bucket, int targetCount, TimeSpan timeout, CancellationToken ct)
        {
            TaskCompletionSource tcs;
            lock (_sync)
            {
                if (_byBucket.TryGetValue(bucket, out List<CapturedDelivery>? list) && list.Count >= targetCount)
                {
                    return;
                }

                tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                _waiters.GetOrAdd(bucket, static _ => []).Add((targetCount, tcs));
            }

            await tcs.Task.WaitAsync(timeout, ct);
        }
    }

    private sealed class BillingOrderSubmittedConsumer(PubSubCapture capture) : IConsumer<OrderSubmittedEvent>
    {
        public async Task ConsumeAsync(ConsumeContext<OrderSubmittedEvent> context, CancellationToken cancellationToken = default)
        {
            capture.Record("billing", new CapturedDelivery(context.MessageId, context.CorrelationId, context.CausationId, context.Message.OrderId));
            await context.PublishAsync(new BillingNotifiedEvent(context.Message.OrderId), cancellationToken);
        }
    }

    private sealed class ShippingOrderSubmittedConsumer(PubSubCapture capture) : IConsumer<OrderSubmittedEvent>
    {
        public Task ConsumeAsync(ConsumeContext<OrderSubmittedEvent> context, CancellationToken cancellationToken = default)
        {
            capture.Record("shipping", new CapturedDelivery(context.MessageId, context.CorrelationId, context.CausationId, context.Message.OrderId));
            return Task.CompletedTask;
        }
    }

    private sealed class AnalyticsOrderSubmittedConsumer(PubSubCapture capture) : IConsumer<OrderSubmittedEvent>
    {
        public Task ConsumeAsync(ConsumeContext<OrderSubmittedEvent> context, CancellationToken cancellationToken = default)
        {
            capture.Record("analytics", new CapturedDelivery(context.MessageId, context.CorrelationId, context.CausationId, context.Message.OrderId));
            return Task.CompletedTask;
        }
    }

    private sealed class BaseAuditInterfaceConsumer(PubSubCapture capture) : IConsumer<IOrderSubmittedEvent>
    {
        public Task ConsumeAsync(ConsumeContext<IOrderSubmittedEvent> context, CancellationToken cancellationToken = default)
        {
            capture.Record("base-audit", new CapturedDelivery(context.MessageId, context.CorrelationId, context.CausationId, context.Message.OrderId));
            return Task.CompletedTask;
        }
    }

    private sealed class VipConcreteConsumer(PubSubCapture capture) : IConsumer<GoldOrderSubmittedEvent>
    {
        public Task ConsumeAsync(ConsumeContext<GoldOrderSubmittedEvent> context, CancellationToken cancellationToken = default)
        {
            capture.Record("vip-concrete", new CapturedDelivery(context.MessageId, context.CorrelationId, context.CausationId, context.Message.OrderId));
            return Task.CompletedTask;
        }
    }

    private sealed class VipInterfaceConsumer(PubSubCapture capture) : IConsumer<IOrderSubmittedEvent>
    {
        public Task ConsumeAsync(ConsumeContext<IOrderSubmittedEvent> context, CancellationToken cancellationToken = default)
        {
            capture.Record("vip-interface", new CapturedDelivery(context.MessageId, context.CorrelationId, context.CausationId, context.Message.OrderId));
            return Task.CompletedTask;
        }
    }

    private sealed class DownstreamNotificationConsumer(PubSubCapture capture) : IConsumer<BillingNotifiedEvent>
    {
        public Task ConsumeAsync(ConsumeContext<BillingNotifiedEvent> context, CancellationToken cancellationToken = default)
        {
            capture.Record("downstream-notify", new CapturedDelivery(context.MessageId, context.CorrelationId, context.CausationId, context.Message.OrderId));
            return Task.CompletedTask;
        }
    }

    private sealed class SubAConsumer(PubSubCapture capture) : IConsumer<OrderSubmittedEvent>
    {
        public Task ConsumeAsync(ConsumeContext<OrderSubmittedEvent> context, CancellationToken cancellationToken = default)
        {
            capture.Record("sub-a", new CapturedDelivery(context.MessageId, context.CorrelationId, context.CausationId, context.Message.OrderId));
            return Task.CompletedTask;
        }
    }

    private sealed class SubBConsumer(PubSubCapture capture) : IConsumer<OrderSubmittedEvent>
    {
        public Task ConsumeAsync(ConsumeContext<OrderSubmittedEvent> context, CancellationToken cancellationToken = default)
        {
            capture.Record("sub-b", new CapturedDelivery(context.MessageId, context.CorrelationId, context.CausationId, context.Message.OrderId));
            return Task.CompletedTask;
        }
    }

    private sealed class SubCConsumer(PubSubCapture capture) : IConsumer<OrderSubmittedEvent>
    {
        public Task ConsumeAsync(ConsumeContext<OrderSubmittedEvent> context, CancellationToken cancellationToken = default)
        {
            capture.Record("sub-c", new CapturedDelivery(context.MessageId, context.CorrelationId, context.CausationId, context.Message.OrderId));
            return Task.CompletedTask;
        }
    }
}
