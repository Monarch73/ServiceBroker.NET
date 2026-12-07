using System.Collections.Concurrent;
using System.Diagnostics;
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
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Tests.Fixtures;

namespace ServiceBroker.Net.Tests.Integration;

/// <summary>
/// Phase 4 full end-to-end Client &lt;-&gt; gRPC (HTTP/2) &lt;-&gt; Service &lt;-&gt; SQL Server 2022 Integration tests
/// verifying <c>IT-MSG-01</c> (100 commands + downstream correlation/causation propagation) and
/// <c>IT-MSG-06</c> (graceful shutdown drain &amp; idle stop &lt;= 2s, <c>NFR-019</c>).
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed class ClientServiceMessagingIntegrationTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task PointToPointClientToServiceRoundTrips100CommandsAndPropagatesCorrelationDownstream()
    {
        // IT-MSG-01: 100 typed commands -> "orders" consumer -> downstream "billing" consumer with headers & CorrelationId/CausationId
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using RunningBrokerServer server = await RunningBrokerServer.StartAsync(
            testDb.ConnectionString,
            TestContext.CancellationToken,
            opt =>
            {
                opt.DialogPoolSize = 8;
                opt.ShutdownTimeout = TimeSpan.FromSeconds(15);
            });

        const int messageCount = 100;
        var collector = new IntegrationDeliveryCollector(messageCount);

        HostApplicationBuilder clientBuilder = Host.CreateApplicationBuilder();
        clientBuilder.Logging.SetMinimumLevel(LogLevel.Warning);
        clientBuilder.Services.AddSingleton(collector);
        clientBuilder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = server.GrpcAddress;
                opt.ApplicationName = "it-msg-01-client";
            });
            cfg.ReceiveEndpoint("orders", ep =>
            {
                ep.ConcurrencyLimit = 4;
                ep.ConfigureConsumer<OrdersForwardingConsumer>();
            });
            cfg.ReceiveEndpoint("billing", ep =>
            {
                ep.ConcurrencyLimit = 4;
                ep.ConfigureConsumer<BillingCaptureConsumer>();
            });
        });

        using IHost clientHost = clientBuilder.Build();
        await clientHost.StartAsync(TestContext.CancellationToken);

        try
        {
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            ISendEndpoint ordersEndpoint = await bus.GetSendEndpointAsync("orders", TestContext.CancellationToken);

            var expectedCorrelations = new ConcurrentDictionary<int, Guid>();
            for (int i = 1; i <= messageCount; i++)
            {
                int seq = i;
                Guid corrId = Guid.CreateVersion7();
                expectedCorrelations[seq] = corrId;

                await ordersEndpoint.SendAsync(
                    new SubmitOrderCommand(seq, $"ORD-{seq:D4}", seq * 10m),
                    ctx =>
                    {
                        ctx.CorrelationId = corrId;
                        ctx.Headers["x-batch"] = "it-msg-01";
                    },
                    TestContext.CancellationToken);
            }

            await collector.AllBillingCompleted.WaitAsync(TimeSpan.FromSeconds(30), TestContext.CancellationToken);

            Assert.AreEqual(messageCount, collector.ReceivedOrders.Count);
            Assert.AreEqual(messageCount, collector.ReceivedBilling.Count);

            foreach (KeyValuePair<int, Guid> expected in expectedCorrelations)
            {
                CapturedOrder order = collector.ReceivedOrders[expected.Key];
                CapturedBilling billing = collector.ReceivedBilling[expected.Key];

                Assert.AreEqual($"ORD-{expected.Key:D4}", order.OrderNumber);
                Assert.AreEqual("it-msg-01", order.BatchHeader);
                Assert.AreEqual(expected.Value, order.CorrelationId);

                // Verify automatic CorrelationId inheritance & CausationId = incoming order MessageId (FR-014)
                Assert.AreEqual(expected.Value, billing.CorrelationId);
                Assert.AreEqual(order.MessageId, billing.CausationId);
                Assert.AreEqual(order.OrderNumber, billing.OrderNumber);
            }
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task GracefulShutdownDrainsInFlightConsumersAndCancelsIdleStreamsWithinTwoSeconds()
    {
        // IT-MSG-06: (1) idle stop <= 2s (NFR-019), (2) 4 slow in-flight consumers finish & commit within ShutdownTimeout (FR-018)
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using RunningBrokerServer server = await RunningBrokerServer.StartAsync(
            testDb.ConnectionString,
            TestContext.CancellationToken,
            opt =>
            {
                opt.DialogPoolSize = 8;
                opt.ShutdownTimeout = TimeSpan.FromSeconds(15);
            });

        // Part 1: Idle client stops cleanly in <= 2s despite 5s SQL ReceiveWaitTimeout
        HostApplicationBuilder idleBuilder = Host.CreateApplicationBuilder();
        idleBuilder.Logging.SetMinimumLevel(LogLevel.Warning);
        idleBuilder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = server.GrpcAddress;
                opt.ApplicationName = "idle-shutdown-client";
            });
            cfg.ReceiveEndpoint("idle-orders", ep =>
            {
                ep.ConcurrencyLimit = 2;
                ep.ReceiveWaitTimeout = TimeSpan.FromSeconds(5);
                ep.ConfigureConsumer<NoOpConsumer>();
            });
        });

        using (IHost idleHost = idleBuilder.Build())
        {
            await idleHost.StartAsync(TestContext.CancellationToken);
            await Task.Delay(TimeSpan.FromMilliseconds(300), TestContext.CancellationToken);

            var sw = Stopwatch.StartNew();
            await idleHost.StopAsync(TestContext.CancellationToken);
            sw.Stop();

            Assert.IsLessThan(2_000, sw.ElapsedMilliseconds, $"Idle client shutdown took {sw.ElapsedMilliseconds} ms (SLA <= 2000 ms, NFR-019).");
        }

        // Part 2: 4 concurrent slow in-flight consumers drain & commit cleanly within Client.StopAsync ShutdownTimeout
        var slowTracker = new SlowConsumerTracker(expectedStarted: 4);
        HostApplicationBuilder slowBuilder = Host.CreateApplicationBuilder();
        slowBuilder.Logging.SetMinimumLevel(LogLevel.Warning);
        slowBuilder.Services.AddSingleton(slowTracker);
        slowBuilder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = server.GrpcAddress;
                opt.ApplicationName = "slow-drain-client";
                opt.ShutdownTimeout = TimeSpan.FromSeconds(15);
            });
            cfg.ReceiveEndpoint("slow-orders", ep =>
            {
                ep.ConcurrencyLimit = 4;
                ep.ConfigureConsumer<SlowDrainingConsumer>();
            });
        });

        using IHost slowHost = slowBuilder.Build();
        await slowHost.StartAsync(TestContext.CancellationToken);

        IBus bus = slowHost.Services.GetRequiredService<IBus>();
        ISendEndpoint slowEndpoint = await bus.GetSendEndpointAsync("slow-orders", TestContext.CancellationToken);

        slowTracker.SetTargetCount(4);
        for (int i = 1; i <= 4; i++)
        {
            await slowEndpoint.SendAsync(new SubmitOrderCommand(i, $"SLOW-{i}", 50m), TestContext.CancellationToken);
        }

        // Wait until all 4 consumers are actively mid-work inside ConsumeAsync
        await slowTracker.AllStarted.WaitAsync(TimeSpan.FromSeconds(10), TestContext.CancellationToken);

        // Trigger Client StopAsync mid-flight: must allow all 4 in-flight consumers (1.2s) to finish and commit ACKs!
        await slowHost.StopAsync(TestContext.CancellationToken);

        Assert.AreEqual(4, slowTracker.CompletedCount, "All 4 in-flight consumers MUST complete and commit within Client ShutdownTimeout.");

        // Confirm all 4 messages were permanently committed and removed from SQL Server queue
        await using (SqlConnection verifyConn = await testDb.CreateConnectionFactory().CreateOpenConnectionAsync(TestContext.CancellationToken))
        {
            await using var countCmd = new SqlCommand("SELECT COUNT(*) FROM [sb].[q_slow_orders];", verifyConn);
            int remaining = Convert.ToInt32(await countCmd.ExecuteScalarAsync(TestContext.CancellationToken), System.Globalization.CultureInfo.InvariantCulture);
            Assert.AreEqual(0, remaining, "Committed messages should not remain in SQL queue after graceful Client drain.");
        }

        // Part 3: 4 concurrent slow in-flight consumers drain & commit cleanly during Service host shutdown (app.StopAsync)
        await using RunningBrokerServer serviceDrainServer = await RunningBrokerServer.StartAsync(
            testDb.ConnectionString,
            TestContext.CancellationToken,
            opt =>
            {
                opt.DialogPoolSize = 8;
                opt.ShutdownTimeout = TimeSpan.FromSeconds(15);
            },
            hostShutdownTimeout: TimeSpan.FromSeconds(15));

        var serviceSlowTracker = new SlowConsumerTracker(expectedStarted: 4);
        HostApplicationBuilder serviceSlowBuilder = Host.CreateApplicationBuilder();
        serviceSlowBuilder.Logging.SetMinimumLevel(LogLevel.Warning);
        serviceSlowBuilder.Services.AddSingleton(serviceSlowTracker);
        serviceSlowBuilder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = serviceDrainServer.GrpcAddress;
                opt.ApplicationName = "slow-drain-svc-client";
                opt.ShutdownTimeout = TimeSpan.FromSeconds(15);
            });
            cfg.ReceiveEndpoint("slow-orders-svc", ep =>
            {
                ep.ConcurrencyLimit = 4;
                ep.ConfigureConsumer<SlowDrainingConsumer>();
            });
        });

        using IHost serviceSlowClient = serviceSlowBuilder.Build();
        await serviceSlowClient.StartAsync(TestContext.CancellationToken);
        try
        {
            ISendEndpoint svcSlowEp = await serviceSlowClient.Services.GetRequiredService<IBus>()
                .GetSendEndpointAsync("slow-orders-svc", TestContext.CancellationToken);
            for (int i = 1; i <= 4; i++)
            {
                await svcSlowEp.SendAsync(new SubmitOrderCommand(10 + i, $"SVC-SLOW-{i}", 75m), TestContext.CancellationToken);
            }

            await serviceSlowTracker.AllStarted.WaitAsync(TimeSpan.FromSeconds(10), TestContext.CancellationToken);

            // Trigger Service shutdown (app.StopAsync) mid-flight: Service must wait for in-flight workers & commit ACKs!
            await serviceDrainServer.StopAsync(TestContext.CancellationToken);
            Assert.AreEqual(4, serviceSlowTracker.CompletedCount, "All 4 in-flight consumers MUST complete and commit during Service shutdown.");

            await using SqlConnection verifySvcConn = await testDb.CreateConnectionFactory().CreateOpenConnectionAsync(TestContext.CancellationToken);
            await using var svcCountCmd = new SqlCommand("SELECT COUNT(*) FROM [sb].[q_slow_orders_svc];", verifySvcConn);
            int remainingSvc = Convert.ToInt32(await svcCountCmd.ExecuteScalarAsync(TestContext.CancellationToken), System.Globalization.CultureInfo.InvariantCulture);
            Assert.AreEqual(0, remainingSvc, "Committed messages should not remain in SQL queue after graceful Service drain.");
        }
        finally
        {
            await serviceSlowClient.StopAsync(CancellationToken.None);
        }
    }

    private sealed class RunningBrokerServer : IAsyncDisposable
    {
        private readonly WebApplication _app;
        private int _stopped;

        private RunningBrokerServer(WebApplication app, Uri grpcAddress)
        {
            _app = app;
            GrpcAddress = grpcAddress;
        }

        public Uri GrpcAddress { get; }

        public static async Task<RunningBrokerServer> StartAsync(
            string sqlConnectionString,
            CancellationToken cancellationToken,
            Action<SqlServerTransportOptions>? configure = null,
            TimeSpan? hostShutdownTimeout = null)
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.SetMinimumLevel(LogLevel.Warning);
            if (hostShutdownTimeout.HasValue)
            {
                builder.Services.Configure<HostOptions>(o => o.ShutdownTimeout = hostShutdownTimeout.Value);
            }

            builder.WebHost.ConfigureKestrel(kestrel =>
            {
                kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
            });

            builder.Services.AddServiceBrokerService(opt =>
            {
                opt.ConnectionString = sqlConnectionString;
                opt.ProvisioningMode = ProvisioningMode.AutoCreate;
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(5);
                configure?.Invoke(opt);
            });

            WebApplication app = builder.Build();
            app.MapServiceBrokerGrpc();

            await app.StartAsync(cancellationToken).ConfigureAwait(false);

            IServer server = app.Services.GetRequiredService<IServer>();
            string address = server.Features.Get<IServerAddressesFeature>()!.Addresses.First();
            return new RunningBrokerServer(app, new Uri(address));
        }

        public async Task StopAsync(CancellationToken cancellationToken = default)
        {
            if (Interlocked.Exchange(ref _stopped, 1) == 0)
            {
                await _app.StopAsync(cancellationToken).ConfigureAwait(false);
            }
        }

        public async ValueTask DisposeAsync()
        {
            await StopAsync(CancellationToken.None).ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
        }
    }

    [MessageType("urn:message:it:submit-order:v1")]
    private sealed record SubmitOrderCommand(int Sequence, string OrderNumber, decimal Total);

    [MessageType("urn:message:it:charge-billing:v1")]
    private sealed record ChargeBillingCommand(int Sequence, string OrderNumber, decimal Total);

    private sealed record CapturedOrder(Guid MessageId, Guid? CorrelationId, string OrderNumber, string? BatchHeader);

    private sealed record CapturedBilling(Guid MessageId, Guid? CorrelationId, Guid? CausationId, string OrderNumber);

    private sealed class IntegrationDeliveryCollector(int expectedCount)
    {
        private readonly TaskCompletionSource _allBillingTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _billingCount;

        public ConcurrentDictionary<int, CapturedOrder> ReceivedOrders { get; } = new();
        public ConcurrentDictionary<int, CapturedBilling> ReceivedBilling { get; } = new();
        public Task AllBillingCompleted => _allBillingTcs.Task;

        public void RecordBilling(int sequence, CapturedBilling billing)
        {
            ReceivedBilling[sequence] = billing;
            if (Interlocked.Increment(ref _billingCount) >= expectedCount)
            {
                _allBillingTcs.TrySetResult();
            }
        }
    }

    private sealed class OrdersForwardingConsumer(IntegrationDeliveryCollector collector) : IConsumer<SubmitOrderCommand>
    {
        public async Task ConsumeAsync(ConsumeContext<SubmitOrderCommand> context, CancellationToken cancellationToken = default)
        {
            context.Headers.TryGetValue("x-batch", out string? batchHeader);
            collector.ReceivedOrders[context.Message.Sequence] = new CapturedOrder(
                context.MessageId,
                context.CorrelationId,
                context.Message.OrderNumber,
                batchHeader);

            ISendEndpoint billing = await context.GetSendEndpointAsync("billing", cancellationToken);
            await billing.SendAsync(
                new ChargeBillingCommand(context.Message.Sequence, context.Message.OrderNumber, context.Message.Total),
                cancellationToken);
        }
    }

    private sealed class BillingCaptureConsumer(IntegrationDeliveryCollector collector) : IConsumer<ChargeBillingCommand>
    {
        public Task ConsumeAsync(ConsumeContext<ChargeBillingCommand> context, CancellationToken cancellationToken = default)
        {
            collector.RecordBilling(
                context.Message.Sequence,
                new CapturedBilling(
                    context.MessageId,
                    context.CorrelationId,
                    context.CausationId,
                    context.Message.OrderNumber));
            return Task.CompletedTask;
        }
    }

    private sealed class NoOpConsumer : IConsumer<SubmitOrderCommand>
    {
        public Task ConsumeAsync(ConsumeContext<SubmitOrderCommand> context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class SlowConsumerTracker(int expectedStarted)
    {
        private readonly TaskCompletionSource _startedTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _target = expectedStarted;
        private int _started;
        private int _completed;

        public Task AllStarted => _startedTcs.Task;
        public int CompletedCount => Volatile.Read(ref _completed);

        public void SetTargetCount(int count) => _target = count;

        public void MarkStarted()
        {
            if (Interlocked.Increment(ref _started) >= _target)
            {
                _startedTcs.TrySetResult();
            }
        }

        public void MarkCompleted() => Interlocked.Increment(ref _completed);
    }

    private sealed class SlowDrainingConsumer(SlowConsumerTracker tracker) : IConsumer<SubmitOrderCommand>
    {
        public async Task ConsumeAsync(ConsumeContext<SubmitOrderCommand> context, CancellationToken cancellationToken = default)
        {
            tracker.MarkStarted();
            await Task.Delay(TimeSpan.FromMilliseconds(1_200), cancellationToken);
            tracker.MarkCompleted();
        }
    }
}
