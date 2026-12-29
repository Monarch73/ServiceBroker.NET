using System.Collections.Concurrent;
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
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;
using ServiceBroker.Net.Tests.Fixtures;

namespace ServiceBroker.Net.Tests.Integration;

/// <summary>
/// Real SQL Server 2022 integration tests covering:
/// (1) dialog replacement during <see cref="IServiceBrokerTransport.LockConversationsAsync"/> and two-instance pool shortages,
/// (2) savepoint-isolated quarantine for permanent <c>MessageTooLargeException</c> failures with <c>POISON_MESSAGE_HANDLING (STATUS = ON)</c>,
/// (3) multi-instance bad messages and hanging consumers, and
/// (4) default <c>EnableNativePoisonMessageHandling = false</c>, idempotent <c>ALTER QUEUE</c>, and non-blocking <c>ValidateOnly</c> mismatch warnings.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed class PoisonHandlingAndLockResilienceIntegrationTests
{
    private static readonly string[] AlternatingTargets = ["ph-t0", "ph-t1", "ph-t2"];
    private static readonly int[] ExpectedHealthyBatchIndices = [2, 3, 4];

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task TwoServiceInstances_ShortPoolShortageWithAlternatingSends_No8426OrQueueDisableAndAllDeliverOnce()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        var connBuilder1 = new SqlConnectionStringBuilder(testDb.ConnectionString)
        {
            MaxPoolSize = 40,
            ConnectTimeout = 2,
            Pooling = true,
            ApplicationName = "sb-ph-inst1",
        };
        var connBuilder2 = new SqlConnectionStringBuilder(testDb.ConnectionString)
        {
            MaxPoolSize = 40,
            ConnectTimeout = 2,
            Pooling = true,
            ApplicationName = "sb-ph-inst2",
        };

        using var logs1 = new LogCaptureProvider();
        using var logs2 = new LogCaptureProvider();

        await using TestServerHost server1 = await TestServerHost.StartAsync(
            connBuilder1.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(50);
                opt.SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(400);
                opt.MaxTotalSqlReceiveWorkers = 24;
                opt.Endpoints.Add(new EndpointTopologyDefinition("ph-f1-src", EnableNativePoisonMessageHandling: true));
                foreach (string target in AlternatingTargets)
                {
                    opt.Endpoints.Add(new EndpointTopologyDefinition(target, EnableNativePoisonMessageHandling: true));
                }
            },
            logs1,
            ct);

        await using TestServerHost server2 = await TestServerHost.StartAsync(
            connBuilder2.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(50);
                opt.SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(400);
                opt.MaxTotalSqlReceiveWorkers = 24;
                opt.Endpoints.Add(new EndpointTopologyDefinition("ph-f1-src", EnableNativePoisonMessageHandling: true));
                foreach (string target in AlternatingTargets)
                {
                    opt.Endpoints.Add(new EndpointTopologyDefinition(target, EnableNativePoisonMessageHandling: true));
                }
            },
            logs2,
            ct);

        var capture = new DeliveryCapture();
        var gate = new WorkerGate(expectedCount: 16);
        using IHost client1 = BuildClientHost(
            server1.GrpcAddress,
            "it-ph-f1-c1",
            capture,
            cfg =>
            {
                cfg.ReceiveEndpoint("ph-f1-src", ep =>
                {
                    ep.ConcurrencyLimit = 8;
                    ep.ReceiveBatchSize = 1;
                    ep.EnableNativePoisonMessageHandling = true;
                    ep.ConfigureConsumer<AlternatingSendConsumer>();
                });
                cfg.ReceiveEndpoint("ph-t0", ep => ep.ConfigureConsumer<PhT0Consumer>());
                cfg.ReceiveEndpoint("ph-t1", ep => ep.ConfigureConsumer<PhT1Consumer>());
                cfg.ReceiveEndpoint("ph-t2", ep => ep.ConfigureConsumer<PhT2Consumer>());
            },
            extraServices: services => services.AddSingleton(gate));

        using IHost client2 = BuildClientHost(
            server2.GrpcAddress,
            "it-ph-f1-c2",
            capture,
            cfg =>
            {
                cfg.ReceiveEndpoint("ph-f1-src", ep =>
                {
                    ep.ConcurrencyLimit = 8;
                    ep.ReceiveBatchSize = 1;
                    ep.EnableNativePoisonMessageHandling = true;
                    ep.ConfigureConsumer<AlternatingSendConsumer>();
                });
            },
            extraServices: services => services.AddSingleton(gate));

        await client1.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
            IBus bus1 = client1.Services.GetRequiredService<IBus>();

            // Warm ONLY Instance 1's DialogPool cache for t0..t2; leave Instance 2 cold.
            foreach (string target in AlternatingTargets)
            {
                ISendEndpoint ep = await bus1.GetSendEndpointAsync(target, ct);
                await ep.SendAsync(new TargetPayload(-1, "warmup", "k"), ctx => ctx.PartitionKey = "k", ct);
            }

            await Task.WhenAll(
                capture.WaitForCountAsync("ph-t0", 1, TimeSpan.FromSeconds(10), ct),
                capture.WaitForCountAsync("ph-t1", 1, TimeSpan.FromSeconds(10), ct),
                capture.WaitForCountAsync("ph-t2", 1, TimeSpan.FromSeconds(10), ct));
            capture.Clear();

            // Start Instance 2 client now with cold cache.
            await client2.StartAsync(ct);
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);

            const int totalMessages = 30;
            ISendEndpoint src = await bus1.GetSendEndpointAsync("ph-f1-src", ct);
            for (int n = 0; n < totalMessages; n++)
            {
                await src.SendAsync(new TriggerWorkItem(n), ct);
            }

            await gate.AllEnteredOrTimeoutAsync(TimeSpan.FromSeconds(10), ct);

            // Hold all free connections in BOTH pools for 12 seconds right as both instances settle.
            List<SqlConnection> held1 = await ExhaustPoolAsync(connBuilder1.ConnectionString, 40, ct);
            List<SqlConnection> held2 = await ExhaustPoolAsync(connBuilder2.ConnectionString, 40, ct);
            gate.Release();

            try
            {
                await Task.Delay(TimeSpan.FromSeconds(12), ct);
            }
            finally
            {
                await DisposeConnectionsAsync(held1);
                await DisposeConnectionsAsync(held2);
            }

            await Task.WhenAll(
                capture.WaitForCountAsync("ph-t0", totalMessages, TimeSpan.FromSeconds(45), ct),
                capture.WaitForCountAsync("ph-t1", totalMessages, TimeSpan.FromSeconds(45), ct),
                capture.WaitForCountAsync("ph-t2", totalMessages, TimeSpan.FromSeconds(45), ct));

            bool srcEnabled = await IsQueueEnabledAsync(testDb.ConnectionString, "q_ph_f1_src", ct);
            long srcRemaining = await CountQueueMessagesAsync(testDb.ConnectionString, "q_ph_f1_src", ct);
            int error8426Count = logs1.CountSqlError(8426) + logs2.CountSqlError(8426);
            int queueDisabledLogs = logs1.CountEventId(ServiceBrokerLogEventIds.QueueDisabledDetected)
                + logs2.CountEventId(ServiceBrokerLogEventIds.QueueDisabledDetected);
            TestContext.WriteLine(
                $"[PH-F1-2INST] t0={capture.GetItems("ph-t0").Count} t1={capture.GetItems("ph-t1").Count} t2={capture.GetItems("ph-t2").Count} " +
                $"src_enabled={srcEnabled} src_remaining={srcRemaining} sql_8426={error8426Count} disabled_logs={queueDisabledLogs}");

            Assert.IsTrue(srcEnabled, "q_ph_f1_src must stay enabled during two-instance pool shortage.");
            Assert.AreEqual(0L, srcRemaining, "Zero messages should remain stuck in q_ph_f1_src.");
            Assert.AreEqual(0, queueDisabledLogs, "Zero EventId 5001 alerts expected.");
            Assert.AreEqual(0, error8426Count, "LockConversationsAsync must not fail with SQL error 8426.");

            foreach (string bucket in AlternatingTargets)
            {
                IReadOnlyList<CapturedTargetItem> items = capture.GetItems(bucket);
                Assert.AreEqual(totalMessages, items.Count, $"{bucket} must receive exactly {totalMessages} messages.");
                Assert.AreEqual(totalMessages, items.Select(static i => i.MessageId).Distinct().Count(), $"{bucket} must have zero duplicates.");
            }
        }
        finally
        {
            await client2.StopAsync(CancellationToken.None);
            await client1.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task SqlServiceBrokerTransport_LockConversationsAsync_DialogEndedWhileWaiting_DoesNotThrow8426()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        await using TestServerHost server = await TestServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.Endpoints.Add(new EndpointTopologyDefinition("ph-lock-a"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("ph-lock-b"));
            },
            new LogCaptureProvider(),
            ct);

        ITopologyStateProvider topoProvider = server.Services.GetRequiredService<ITopologyStateProvider>();
        await topoProvider.InitializeAsync(ct);
        ITopologyModel model = topoProvider.CurrentModel;
        IServiceBrokerTransport transport = server.Services.GetRequiredService<IServiceBrokerTransport>();
        IBrokerTransactionFactory txFactory = server.Services.GetRequiredService<IBrokerTransactionFactory>();

        // Verify BOTH <= 16 unrolled path (3 handles) and > 16 OPENJSON cursor path (20 handles).
        foreach (int handleCount in new[] { 3, 20 })
        {
            var handles = new Guid[handleCount];
            await txFactory.ExecuteAutonomousAsync(async (tx, txCt) =>
            {
                for (int i = 0; i < handleCount; i++)
                {
                    handles[i] = await transport.BeginDialogAsync(
                        tx,
                        model.BusInitiatorServiceUri,
                        model.Endpoints[i % 2].ServiceUri,
                        model.MessagingContractUri,
                        cancellationToken: txCt).ConfigureAwait(false);
                }
            }, ct);

            Guid targetHandle = handles[0];
            await using IBrokerTransactionContext tx1 = await txFactory.BeginTransactionAsync(ct);
            await transport.SendAsync(tx1, targetHandle, model.EnvelopeMessageTypeUri, System.Text.Encoding.UTF8.GetBytes("{}"), ct);

            // Start Session 2 LockConversationsAsync which reads conversation_group_id (NOLOCK) and blocks on MOVE CONVERSATION.
            Task lockTask = txFactory.ExecuteAutonomousAsync(async (tx2, txCt) =>
            {
                await transport.LockConversationsAsync(tx2, handles, txCt).ConfigureAwait(false);
            }, ct);

            // Give Session 2 time to hit the lock wait on targetHandle.
            await Task.Delay(TimeSpan.FromMilliseconds(350), ct);

            // Session 1 ends the dialog while Session 2 waits on it, then commits.
            await transport.EndConversationAsync(tx1, targetHandle, cancellationToken: ct);
            await tx1.CommitAsync(ct);

            await lockTask.WaitAsync(TimeSpan.FromSeconds(10), ct);
        }
    }

    [TestMethod]
    public async Task BatchReceive_TwoBadMessagesAtFrontWithConcurrency40_SavepointQuarantinesBothWithPoisonHandlingOn()
    {
        await RunTwoBadMessagesAtFrontTestAsync(
            endpointPrefix: "ph-c40",
            concurrencyLimit: 40,
            consumerDelay: TimeSpan.Zero,
            ct: TestContext.CancellationToken);
    }

    [TestMethod]
    public async Task BatchReceive_TwoBadMessagesAtFrontWithSlowConsumer_SavepointQuarantinesBothWithPoisonHandlingOn()
    {
        await RunTwoBadMessagesAtFrontTestAsync(
            endpointPrefix: "ph-slow",
            concurrencyLimit: 10,
            consumerDelay: TimeSpan.FromMilliseconds(500),
            ct: TestContext.CancellationToken);
    }

    [TestMethod]
    public async Task TwoServiceInstances_OneBadMessageBatchSize1WithPoisonHandlingOn_SavepointQuarantinesWithoutDisablingQueue()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        using var logs1 = new LogCaptureProvider();
        using var logs2 = new LogCaptureProvider();

        await using TestServerHost server1 = await TestServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.MaxMessageSizeBytes = 200_000;
                opt.Endpoints.Add(new EndpointTopologyDefinition("ph-2i-bad", EnableNativePoisonMessageHandling: true));
                opt.Endpoints.Add(new EndpointTopologyDefinition("ph-2i-t0", EnableNativePoisonMessageHandling: true));
            },
            logs1,
            ct);

        await using TestServerHost server2 = await TestServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.MaxMessageSizeBytes = 200_000;
                opt.Endpoints.Add(new EndpointTopologyDefinition("ph-2i-bad", EnableNativePoisonMessageHandling: true));
                opt.Endpoints.Add(new EndpointTopologyDefinition("ph-2i-t0", EnableNativePoisonMessageHandling: true));
            },
            logs2,
            ct);

        var capture = new DeliveryCapture();
        using IHost client1 = BuildClientHost(
            server1.GrpcAddress,
            "it-ph-2i-bad-1",
            capture,
            cfg =>
            {
                cfg.ReceiveEndpoint("ph-2i-bad", ep =>
                {
                    ep.ConcurrencyLimit = 1;
                    ep.ReceiveBatchSize = 1;
                    ep.EnableNativePoisonMessageHandling = true;
                    ep.ConfigureConsumer<TwoBadOversizedConsumer>();
                });
                cfg.ReceiveEndpoint("ph-2i-t0", ep => ep.ConfigureConsumer<TwoBadCaptureConsumer>());
            });
        using IHost client2 = BuildClientHost(
            server2.GrpcAddress,
            "it-ph-2i-bad-2",
            capture,
            cfg =>
            {
                cfg.ReceiveEndpoint("ph-2i-bad", ep =>
                {
                    ep.ConcurrencyLimit = 1;
                    ep.ReceiveBatchSize = 1;
                    ep.EnableNativePoisonMessageHandling = true;
                    ep.ConfigureConsumer<TwoBadOversizedConsumer>();
                });
            });

        await client1.StartAsync(ct);
        await client2.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
            IBus bus = client1.Services.GetRequiredService<IBus>();
            ISendEndpoint src = await bus.GetSendEndpointAsync("ph-2i-bad", ct);

            await src.SendAsync(new TwoBadWorkItem(0, true, "ph-2i-t0"), ctx => ctx.PartitionKey = "same", ct);
            await src.SendAsync(new TwoBadWorkItem(1, false, "ph-2i-t0"), ctx => ctx.PartitionKey = "same", ct);
            await src.SendAsync(new TwoBadWorkItem(2, false, "ph-2i-t0"), ctx => ctx.PartitionKey = "same", ct);

            await WaitForQueueCountAsync(testDb.ConnectionString, "q_ph_2i_bad_dlq", expected: 1, TimeSpan.FromSeconds(20), ct);
            await capture.WaitForCountAsync("ph-2i-t0", 2, TimeSpan.FromSeconds(20), ct);

            bool qEnabled = await IsQueueEnabledAsync(testDb.ConnectionString, "q_ph_2i_bad", ct);
            long srcRemaining = await CountQueueMessagesAsync(testDb.ConnectionString, "q_ph_2i_bad", ct);
            long dlqCount = await CountQueueMessagesAsync(testDb.ConnectionString, "q_ph_2i_bad_dlq", ct);
            TestContext.WriteLine($"[PH-2I-BAD] q_enabled={qEnabled} dlq={dlqCount} src_remaining={srcRemaining} delivered={capture.GetItems("ph-2i-t0").Count}");

            Assert.IsTrue(qEnabled, "q_ph_2i_bad must stay enabled across two replicas with POISON_MESSAGE_HANDLING ON.");
            Assert.AreEqual(1L, dlqCount);
            Assert.AreEqual(0L, srcRemaining);
            Assert.AreEqual(2, capture.GetItems("ph-2i-t0").Count);
        }
        finally
        {
            await client2.StopAsync(CancellationToken.None);
            await client1.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task TwoServiceInstances_HangingConsumerWithDefaultPoisonHandlingOff_QuarantinesWithoutDisablingQueue()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        using var logs1 = new LogCaptureProvider();
        using var logs2 = new LogCaptureProvider();

        // Uses DEFAULT EnableNativePoisonMessageHandling (no explicit override).
        await using TestServerHost server1 = await TestServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.DeliveryLeaseTimeout = TimeSpan.FromSeconds(2);
                opt.MaxDeliveryLeaseDuration = TimeSpan.FromSeconds(2);
                opt.Endpoints.Add(new EndpointTopologyDefinition("ph-hang-src"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("ph-hang-t0"));
            },
            logs1,
            ct);

        await using TestServerHost server2 = await TestServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.DeliveryLeaseTimeout = TimeSpan.FromSeconds(2);
                opt.MaxDeliveryLeaseDuration = TimeSpan.FromSeconds(2);
                opt.Endpoints.Add(new EndpointTopologyDefinition("ph-hang-src"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("ph-hang-t0"));
            },
            logs2,
            ct);

        var capture = new DeliveryCapture();
        using IHost client1 = BuildClientHost(
            server1.GrpcAddress,
            "it-ph-hang-1",
            capture,
            cfg =>
            {
                cfg.ReceiveEndpoint("ph-hang-src", ep =>
                {
                    ep.ConcurrencyLimit = 1;
                    ep.ReceiveBatchSize = 1;
                    ep.ConfigureConsumer<HangingOrForwardConsumer>();
                });
                cfg.ReceiveEndpoint("ph-hang-t0", ep => ep.ConfigureConsumer<HangCaptureConsumer>());
            });
        using IHost client2 = BuildClientHost(
            server2.GrpcAddress,
            "it-ph-hang-2",
            capture,
            cfg =>
            {
                cfg.ReceiveEndpoint("ph-hang-src", ep =>
                {
                    ep.ConcurrencyLimit = 1;
                    ep.ReceiveBatchSize = 1;
                    ep.ConfigureConsumer<HangingOrForwardConsumer>();
                });
            });

        await client1.StartAsync(ct);
        await client2.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
            IBus bus = client1.Services.GetRequiredService<IBus>();
            ISendEndpoint src = await bus.GetSendEndpointAsync("ph-hang-src", ct);

            // Message 0 hangs forever (triggers lease expiry rollback repeatedly); messages 1 and 2 are healthy.
            await src.SendAsync(new HangWorkItem(0, HangForever: true), ctx => ctx.PartitionKey = "hang-pk", ct);
            await src.SendAsync(new HangWorkItem(1, HangForever: false), ctx => ctx.PartitionKey = "hang-pk", ct);
            await src.SendAsync(new HangWorkItem(2, HangForever: false), ctx => ctx.PartitionKey = "hang-pk", ct);

            await WaitForQueueCountAsync(testDb.ConnectionString, "q_ph_hang_src_dlq", expected: 1, TimeSpan.FromSeconds(35), ct);
            await capture.WaitForCountAsync("ph-hang-t0", 2, TimeSpan.FromSeconds(20), ct);

            bool qEnabled = await IsQueueEnabledAsync(testDb.ConnectionString, "q_ph_hang_src", ct);
            long dlqCount = await CountQueueMessagesAsync(testDb.ConnectionString, "q_ph_hang_src_dlq", ct);
            long srcRemaining = await CountQueueMessagesAsync(testDb.ConnectionString, "q_ph_hang_src", ct);
            TestContext.WriteLine($"[PH-HANG-2INST] q_enabled={qEnabled} dlq={dlqCount} src_remaining={srcRemaining} delivered={capture.GetItems("ph-hang-t0").Count}");

            Assert.IsTrue(qEnabled, "q_ph_hang_src must stay enabled when a hanging consumer runs across two replicas.");
            Assert.AreEqual(1L, dlqCount, "Hanging message must be quarantined to DLQ by PoisonMessageGuard.");
            Assert.AreEqual(0L, srcRemaining);
            Assert.AreEqual(2, capture.GetItems("ph-hang-t0").Count);
        }
        finally
        {
            await client2.StopAsync(CancellationToken.None);
            await client1.StopAsync(CancellationToken.None);
        }
    }

    private async Task RunTwoBadMessagesAtFrontTestAsync(
        string endpointPrefix,
        int concurrencyLimit,
        TimeSpan consumerDelay,
        CancellationToken ct)
    {
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        string srcName = $"{endpointPrefix}-src";
        string dstName = $"{endpointPrefix}-t0";
        string srcQueue = $"q_{srcName.Replace('-', '_')}";
        string srcDlqQueue = $"{srcQueue}_dlq";

        using var logCapture = new LogCaptureProvider();
        await using TestServerHost server = await TestServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(25);
                opt.SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(150);
                opt.MaxMessageSizeBytes = 200_000;
                opt.MaxTotalSqlReceiveWorkers = Math.Max(16, concurrencyLimit);
                opt.Endpoints.Add(new EndpointTopologyDefinition(srcName, EnableNativePoisonMessageHandling: true));
                opt.Endpoints.Add(new EndpointTopologyDefinition(dstName, EnableNativePoisonMessageHandling: true));
            },
            logCapture,
            ct);

        var capture = new DeliveryCapture();
        var healthyConsumptionCount = new ConcurrentDictionary<int, int>();
        var consumerOptions = new SlowTwoBadOptions(dstName, consumerDelay, healthyConsumptionCount);

        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            $"it-{endpointPrefix}",
            capture,
            cfg =>
            {
                cfg.ReceiveEndpoint(srcName, ep =>
                {
                    ep.ConcurrencyLimit = concurrencyLimit;
                    ep.ReceiveBatchSize = 5;
                    ep.EnableNativePoisonMessageHandling = true;
                    ep.ConfigureConsumer<SlowTwoBadOversizedConsumer>();
                });
                cfg.ReceiveEndpoint(dstName, ep => ep.ConfigureConsumer<SlowTwoBadCaptureConsumer>());
            },
            extraServices: services => services.AddSingleton(consumerOptions));

        await clientHost.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            ISendEndpoint src = await bus.GetSendEndpointAsync(srcName, ct);

            // Bad messages at positions 0 and 1 (at the front of the batch); healthy messages at 2, 3, 4.
            for (int i = 0; i < 5; i++)
            {
                await src.SendAsync(new TwoBadWorkItem(i, Oversized: i < 2, TargetEndpoint: dstName), ctx => ctx.PartitionKey = "same-pk", ct);
            }

            await WaitForQueueCountAsync(testDb.ConnectionString, srcDlqQueue, expected: 2, TimeSpan.FromSeconds(30), ct);
            await capture.WaitForCountAsync(dstName, 3, TimeSpan.FromSeconds(30), ct);
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);

            bool qEnabled = await IsQueueEnabledAsync(testDb.ConnectionString, srcQueue, ct);
            long dlqCount = await CountQueueMessagesAsync(testDb.ConnectionString, srcDlqQueue, ct);
            long srcRemaining = await CountQueueMessagesAsync(testDb.ConnectionString, srcQueue, ct);
            IReadOnlyList<CapturedTargetItem> delivered = capture.GetItems(dstName);
            TestContext.WriteLine(
                $"[PH-2BAD-{endpointPrefix}] delivered={delivered.Count} dlq={dlqCount} src_remaining={srcRemaining} q_enabled={qEnabled} " +
                $"healthy_consume_counts=[{string.Join(",", ExpectedHealthyBatchIndices.Select(i => healthyConsumptionCount.GetValueOrDefault(i)))}]");

            Assert.IsTrue(qEnabled, $"{srcQueue} must stay enabled with POISON_MESSAGE_HANDLING ON.");
            Assert.AreEqual(2L, dlqCount, "Both oversized messages must be quarantined to DLQ.");
            Assert.AreEqual(0L, srcRemaining, "No messages should remain stuck.");
            Assert.AreEqual(3, delivered.Count, "All 3 healthy messages must be delivered.");
            CollectionAssert.AreEquivalent(ExpectedHealthyBatchIndices, delivered.Select(static i => i.SourceIndex).ToArray());
            foreach (int healthyIndex in ExpectedHealthyBatchIndices)
            {
                Assert.AreEqual(1, healthyConsumptionCount.GetValueOrDefault(healthyIndex), $"Healthy message {healthyIndex} should be consumed exactly once without outer batch rollback.");
            }
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    private static async Task<List<SqlConnection>> ExhaustPoolAsync(string connectionString, int maxConnections, CancellationToken ct)
    {
        var held = new List<SqlConnection>(maxConnections);
        for (int i = 0; i < maxConnections; i++)
        {
            try
            {
                var conn = new SqlConnection(connectionString);
                await conn.OpenAsync(ct).ConfigureAwait(false);
                held.Add(conn);
            }
            catch (InvalidOperationException)
            {
                // Pool is fully exhausted as intended.
                break;
            }
            catch (SqlException)
            {
                break;
            }
        }

        return held;
    }

    private static async Task DisposeConnectionsAsync(List<SqlConnection> connections)
    {
        foreach (SqlConnection conn in connections)
        {
            await conn.DisposeAsync().ConfigureAwait(false);
        }
    }

    private static async Task WaitForQueueCountAsync(string connectionString, string queueName, long expected, TimeSpan timeout, CancellationToken ct)
    {
        var deadline = DateTimeOffset.UtcNow.Add(timeout);
        while (DateTimeOffset.UtcNow < deadline)
        {
            if (await CountQueueMessagesAsync(connectionString, queueName, ct) >= expected)
            {
                return;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(50), ct).ConfigureAwait(false);
        }
    }

    [TestMethod]
    public async Task DefaultEndpointQueue_HasPoisonHandlingOff_ExplicitTrueHasOn_AndSystemAndDlqQueuesStayOn()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        using var logCapture = new LogCaptureProvider();
        await using TestServerHost server = await TestServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.AllowTemporaryEndpointDdl = true;
                opt.Endpoints.Add(new EndpointTopologyDefinition("ph-def-off"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("ph-exp-on", EnableNativePoisonMessageHandling: true));
            },
            logCapture,
            ct);

        var capture = new DeliveryCapture();
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-ph-defaults",
            capture,
            cfg =>
            {
                cfg.TemporaryEndpoint("ph-tmp-off", ep => ep.ConfigureConsumer<PhT0Consumer>());
                cfg.TemporaryEndpoint("ph-tmp-on", ep =>
                {
                    ep.EnableNativePoisonMessageHandling = true;
                    ep.ConfigureConsumer<PhT1Consumer>();
                });
            });

        await clientHost.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);

            // Resolve deterministic temporary endpoint queue names from sys.service_queues.
            IReadOnlyList<string> tmpOffQueues = await FindQueuesByPrefixAsync(testDb.ConnectionString, "q_tmp_ph_tmp_off_", ct);
            IReadOnlyList<string> tmpOnQueues = await FindQueuesByPrefixAsync(testDb.ConnectionString, "q_tmp_ph_tmp_on_", ct);
            Assert.AreEqual(1, tmpOffQueues.Count, "Expected exactly one temporary queue for ph-tmp-off.");
            Assert.AreEqual(1, tmpOnQueues.Count, "Expected exactly one temporary queue for ph-tmp-on.");

            Assert.IsFalse(await IsPoisonHandlingEnabledAsync(testDb.ConnectionString, "q_ph_def_off", ct), "Default durable endpoint queue must have POISON_MESSAGE_HANDLING OFF.");
            Assert.IsTrue(await IsPoisonHandlingEnabledAsync(testDb.ConnectionString, "q_ph_exp_on", ct), "Explicit true durable endpoint queue must have POISON_MESSAGE_HANDLING ON.");
            Assert.IsFalse(await IsPoisonHandlingEnabledAsync(testDb.ConnectionString, tmpOffQueues[0], ct), "Default temporary endpoint queue must have POISON_MESSAGE_HANDLING OFF.");
            Assert.IsTrue(await IsPoisonHandlingEnabledAsync(testDb.ConnectionString, tmpOnQueues[0], ct), "Explicit true temporary endpoint queue must have POISON_MESSAGE_HANDLING ON.");

            foreach (string alwaysOn in new[] { "q_ph_def_off_dlq", "q_ph_exp_on_dlq", "q_broker_bus", "q_retry", "q_scheduler", "q_tsql_initiator" })
            {
                Assert.IsTrue(await IsPoisonHandlingEnabledAsync(testDb.ConnectionString, alwaysOn, ct), $"Queue '{alwaysOn}' must retain POISON_MESSAGE_HANDLING ON.");
            }
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task ExistingQueue_TransitionsFromOnToOff_PreservesDisabledStatus_AndValidateOnlyWarnsWithoutAltering()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        var connFactory = new SqlConnectionFactory(testDb.ConnectionString);

        // 1. Provision initially with explicit EnableNativePoisonMessageHandling: true.
        var initialOptions = new TopologyOptions { ProvisioningMode = ProvisioningMode.AutoCreate };
        initialOptions.Endpoints.Add(new EndpointTopologyDefinition("ph-mig-enabled", EnableNativePoisonMessageHandling: true));
        initialOptions.Endpoints.Add(new EndpointTopologyDefinition("ph-mig-disabled", EnableNativePoisonMessageHandling: true));
        var initialProvisioner = new TopologyProvisioner(connFactory);
        await initialProvisioner.ProvisionAsync(TopologyModel.Build(initialOptions), initialOptions, ct);

        Assert.IsTrue(await IsPoisonHandlingEnabledAsync(testDb.ConnectionString, "q_ph_mig_enabled", ct));
        Assert.IsTrue(await IsPoisonHandlingEnabledAsync(testDb.ConnectionString, "q_ph_mig_disabled", ct));

        // 2. Disable one queue explicitly to confirm ALTER QUEUE never flips STATUS back to ON.
        await ExecuteSqlAsync(testDb.ConnectionString, "ALTER QUEUE [sb].[q_ph_mig_disabled] WITH STATUS = OFF;", ct);
        Assert.IsFalse(await IsQueueEnabledAsync(testDb.ConnectionString, "q_ph_mig_disabled", ct));

        // 3. ValidateOnly with default (false) must succeed, NOT alter queues, and log EventId 1022 with exact remediation SQL.
        using var logCapture = new LogCaptureProvider();
        var validateProvisioner = new TopologyProvisioner(connFactory, logCapture.CreateLogger<TopologyProvisioner>());
        var defaultValidateOptions = new TopologyOptions { ProvisioningMode = ProvisioningMode.ValidateOnly };
        defaultValidateOptions.Endpoints.Add(new EndpointTopologyDefinition("ph-mig-enabled"));
        defaultValidateOptions.Endpoints.Add(new EndpointTopologyDefinition("ph-mig-disabled"));
        await validateProvisioner.ProvisionAsync(TopologyModel.Build(defaultValidateOptions), defaultValidateOptions, ct);

        Assert.IsTrue(await IsPoisonHandlingEnabledAsync(testDb.ConnectionString, "q_ph_mig_enabled", ct), "ValidateOnly must not alter q_ph_mig_enabled.");
        Assert.IsTrue(await IsPoisonHandlingEnabledAsync(testDb.ConnectionString, "q_ph_mig_disabled", ct), "ValidateOnly must not alter q_ph_mig_disabled.");
        Assert.IsTrue(
            logCapture.Entries.Any(static e =>
                e.EventId == ServiceBrokerLogEventIds.QueuePoisonMessageHandlingMismatch
                && e.Level == LogLevel.Warning
                && e.Message.Contains("ALTER QUEUE [sb].[q_ph_mig_enabled] WITH POISON_MESSAGE_HANDLING (STATUS = OFF);", StringComparison.Ordinal)),
            "Expected EventId 1022 warning with remediation SQL for q_ph_mig_enabled.");
        Assert.IsTrue(
            logCapture.Entries.Any(static e =>
                e.EventId == ServiceBrokerLogEventIds.QueuePoisonMessageHandlingMismatch
                && e.Level == LogLevel.Warning
                && e.Message.Contains("ALTER QUEUE [sb].[q_ph_mig_disabled] WITH POISON_MESSAGE_HANDLING (STATUS = OFF);", StringComparison.Ordinal)),
            "Expected EventId 1022 warning with remediation SQL for q_ph_mig_disabled.");

        // 4. AutoCreate with default (false) flips both ON -> OFF while preserving disabled STATUS.
        var autoOptions = new TopologyOptions { ProvisioningMode = ProvisioningMode.AutoCreate };
        autoOptions.Endpoints.Add(new EndpointTopologyDefinition("ph-mig-enabled"));
        autoOptions.Endpoints.Add(new EndpointTopologyDefinition("ph-mig-disabled"));
        await initialProvisioner.ProvisionAsync(TopologyModel.Build(autoOptions), autoOptions, ct);

        Assert.IsFalse(await IsPoisonHandlingEnabledAsync(testDb.ConnectionString, "q_ph_mig_enabled", ct));
        Assert.IsFalse(await IsPoisonHandlingEnabledAsync(testDb.ConnectionString, "q_ph_mig_disabled", ct));
        Assert.IsTrue(await IsQueueEnabledAsync(testDb.ConnectionString, "q_ph_mig_enabled", ct), "Enabled queue must stay enabled.");
        Assert.IsFalse(await IsQueueEnabledAsync(testDb.ConnectionString, "q_ph_mig_disabled", ct), "Disabled queue must stay disabled.");
    }

    [TestMethod]
    public async Task AlterQueuePoisonHandling_WhileReplicaWaitsInReceive_CompletesPromptlyAndDeliversMessages()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        using var logCapture1 = new LogCaptureProvider();
        await using TestServerHost replica1 = await TestServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(5);
                opt.Endpoints.Add(new EndpointTopologyDefinition("ph-roll", EnableNativePoisonMessageHandling: true));
            },
            logCapture1,
            ct);

        var capture = new DeliveryCapture();
        using IHost clientHost = BuildClientHost(
            replica1.GrpcAddress,
            "it-ph-roll",
            capture,
            cfg =>
            {
                cfg.ReceiveEndpoint("ph-roll", ep =>
                {
                    ep.EnableNativePoisonMessageHandling = true;
                    ep.ReceiveWaitTimeout = TimeSpan.FromSeconds(5);
                    ep.ConfigureConsumer<PhRollConsumer>();
                });
            });

        await clientHost.StartAsync(ct);
        try
        {
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            ISendEndpoint ep = await bus.GetSendEndpointAsync("ph-roll", ct);
            await ep.SendAsync(new TargetPayload(0, "warmup", "k"), ct);
            await capture.WaitForCountAsync("ph-roll", 1, TimeSpan.FromSeconds(10), ct);
            capture.Clear();
            // Let Replica 1 enter its WAITFOR (RECEIVE ...), TIMEOUT 5000 wait.
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
            Assert.IsTrue(await IsPoisonHandlingEnabledAsync(testDb.ConnectionString, "q_ph_roll", ct));

            using var logCapture2 = new LogCaptureProvider();
            var sw = Stopwatch.StartNew();
            await using TestServerHost replica2 = await TestServerHost.StartAsync(
                testDb.ConnectionString,
                opt =>
                {
                    opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(5);
                    opt.Endpoints.Add(new EndpointTopologyDefinition("ph-roll"));
                },
                logCapture2,
                ct);
            await replica2.Services.GetRequiredService<BrokerEngine>().InitializeAsync(ct);
            sw.Stop();

            TestContext.WriteLine($"[PH-ROLLING-ALTER] Replica2 startup (including ALTER QUEUE while Replica1 waited in WAITFOR 5s) completed in {sw.ElapsedMilliseconds} ms.");
            Assert.IsLessThan(10_000, sw.ElapsedMilliseconds, $"Rolling-update ALTER QUEUE blocked too long ({sw.ElapsedMilliseconds} ms).");
            Assert.IsFalse(await IsPoisonHandlingEnabledAsync(testDb.ConnectionString, "q_ph_roll", ct));

            for (int i = 1; i <= 5; i++)
            {
                await ep.SendAsync(new TargetPayload(i, $"post-{i}", "k"), ct);
            }

            await capture.WaitForCountAsync("ph-roll", 5, TimeSpan.FromSeconds(15), ct);
            IReadOnlyList<CapturedTargetItem> delivered = capture.GetItems("ph-roll");
            Assert.AreEqual(5, delivered.Count);
            Assert.AreEqual(5, delivered.Select(static i => i.MessageId).Distinct().Count());
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task RollingUpdate_BusyConsumerOnOneQueueAndSteadyTrafficOnAnother_StartsPromptlyWithoutBlockingHealthyQueueAndAltersAfterConsumerFinishes()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        using var logCapture1 = new LogCaptureProvider();
        await using TestServerHost instance1 = await TestServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.Endpoints.Add(new EndpointTopologyDefinition("ph-ru-a", EnableNativePoisonMessageHandling: true));
                opt.Endpoints.Add(new EndpointTopologyDefinition("ph-ru-src", EnableNativePoisonMessageHandling: true));
            },
            logCapture1,
            ct);

        var capture = new DeliveryCapture();
        var busyConsumerState = new BusyConsumerState(holdDuration: TimeSpan.FromSeconds(12));
        var steadyTracker = new SteadyDeliveryGapTracker();

        using IHost clientHost = BuildClientHost(
            instance1.GrpcAddress,
            "it-ph-rolling-busy",
            capture,
            cfg =>
            {
                cfg.ReceiveEndpoint("ph-ru-a", ep =>
                {
                    ep.EnableNativePoisonMessageHandling = true;
                    ep.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                    ep.ConfigureConsumer<SteadyTrafficConsumer>();
                });
                cfg.ReceiveEndpoint("ph-ru-src", ep =>
                {
                    ep.EnableNativePoisonMessageHandling = true;
                    ep.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                    ep.ConfigureConsumer<LongRunningHoldConsumer>();
                });
            },
            extraServices: services =>
            {
                services.AddSingleton(busyConsumerState);
                services.AddSingleton(steadyTracker);
            });

        await clientHost.StartAsync(ct);
        using var producerCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        Task producerTask = Task.CompletedTask;
        int sentToA = 0;

        try
        {
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            ISendEndpoint epA = await bus.GetSendEndpointAsync("ph-ru-a", ct);
            ISendEndpoint epSrc = await bus.GetSendEndpointAsync("ph-ru-src", ct);

            // Start continuous steady traffic on ph-ru-a every 250 ms.
            producerTask = Task.Run(async () =>
            {
                while (!producerCts.Token.IsCancellationRequested)
                {
                    int index = Interlocked.Increment(ref sentToA);
                    try
                    {
                        await epA.SendAsync(new TargetPayload(index, $"a-{index}", "k"), producerCts.Token).ConfigureAwait(false);
                        await Task.Delay(TimeSpan.FromMilliseconds(250), producerCts.Token).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (producerCts.Token.IsCancellationRequested)
                    {
                        break;
                    }
                }
            }, producerCts.Token);

            // Wait until ph-ru-a has steady traffic flowing.
            await steadyTracker.WaitForCountAsync(2, TimeSpan.FromSeconds(10), ct);

            // Start the 12 s consumer on ph-ru-src (keeps SQL RECEIVE tx open).
            await epSrc.SendAsync(new TriggerWorkItem(1), ct);
            await busyConsumerState.Entered.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);

            // Reset max gap right before Instance 2 starts so we measure strictly the rolling-update impact.
            steadyTracker.BeginMeasurementWindow();

            using var logCapture2 = new LogCaptureProvider();
            var startupSw = Stopwatch.StartNew();
            await using TestServerHost instance2 = await TestServerHost.StartAsync(
                testDb.ConnectionString,
                opt =>
                {
                    opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                    opt.Endpoints.Add(new EndpointTopologyDefinition("ph-ru-a"));
                    opt.Endpoints.Add(new EndpointTopologyDefinition("ph-ru-src"));
                },
                logCapture2,
                ct);
            await instance2.Services.GetRequiredService<BrokerEngine>().InitializeAsync(ct);
            startupSw.Stop();

            TimeSpan maxGapDuringStartup = steadyTracker.EndMeasurementWindow();
            bool qAStateAfterStart = await IsPoisonHandlingEnabledAsync(testDb.ConnectionString, "q_ph_ru_a", ct);
            bool qSrcStateWhileBusy = await IsPoisonHandlingEnabledAsync(testDb.ConnectionString, "q_ph_ru_src", ct);

            TestContext.WriteLine(
                $"[PH-RU-BUSY] instance2_ready_ms={startupSw.ElapsedMilliseconds} max_gap_on_a_ms={(long)maxGapDuringStartup.TotalMilliseconds} " +
                $"q_a_on={qAStateAfterStart} q_src_on_while_busy={qSrcStateWhileBusy} consumer_still_busy={!busyConsumerState.Exited.Task.IsCompleted}");

            Assert.IsLessThan(5_000, startupSw.ElapsedMilliseconds, $"Instance 2 must become ready quickly even while ph-ru-src consumer runs (took {startupSw.ElapsedMilliseconds} ms).");
            Assert.IsLessThan(2_000, (long)maxGapDuringStartup.TotalMilliseconds, $"Healthy queue ph-ru-a must not stall during rolling update (max gap {(long)maxGapDuringStartup.TotalMilliseconds} ms).");
            Assert.IsFalse(qAStateAfterStart, "Idle queue q_ph_ru_a should already be altered to OFF.");
            Assert.IsTrue(qSrcStateWhileBusy, "Busy queue q_ph_ru_src should still be ON while its 12 s consumer holds the RECEIVE tx.");
            Assert.IsTrue(
                logCapture2.Entries.Any(static e => e.EventId == ServiceBrokerLogEventIds.QueuePoisonMessageHandlingAlterDeferred && e.Level == LogLevel.Warning),
                "Expected Warning EventId 1023 for deferred q_ph_ru_src update.");

            // Wait for the 12 s consumer to finish, then verify background worker alters q_ph_ru_src to OFF.
            await busyConsumerState.Exited.Task.WaitAsync(TimeSpan.FromSeconds(20), ct);
            await WaitForPoisonHandlingStateAsync(testDb.ConnectionString, "q_ph_ru_src", expected: false, TimeSpan.FromSeconds(25), ct);
            Assert.IsTrue(
                logCapture2.Entries.Any(static e => e.EventId == ServiceBrokerLogEventIds.QueuePoisonMessageHandlingAltered && e.Level == LogLevel.Information),
                "Expected Information EventId 1024 once deferred q_ph_ru_src update succeeded.");

            await producerCts.CancelAsync();
            await producerTask;
            await steadyTracker.WaitForCountAsync(Volatile.Read(ref sentToA), TimeSpan.FromSeconds(10), ct);

            Assert.IsTrue(await IsQueueEnabledAsync(testDb.ConnectionString, "q_ph_ru_a", ct));
            Assert.IsTrue(await IsQueueEnabledAsync(testDb.ConnectionString, "q_ph_ru_src", ct));
        }
        finally
        {
            await producerCts.CancelAsync();
            try
            {
                await producerTask;
            }
            catch (OperationCanceledException)
            {
                // Expected on teardown.
            }

            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task RegisterEndpointAsync_BusyConsumerOnExistingQueue_ReturnsPromptlyAndAltersInBackgroundAfterConsumerFinishes()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        using var logCapture1 = new LogCaptureProvider();
        await using TestServerHost instance1 = await TestServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.Endpoints.Add(new EndpointTopologyDefinition("ph-reg-busy", EnableNativePoisonMessageHandling: true));
            },
            logCapture1,
            ct);

        var capture = new DeliveryCapture();
        var busyConsumerState = new BusyConsumerState(holdDuration: TimeSpan.FromSeconds(12));
        using IHost clientHost = BuildClientHost(
            instance1.GrpcAddress,
            "it-ph-reg-busy",
            capture,
            cfg =>
            {
                cfg.ReceiveEndpoint("ph-reg-busy", ep =>
                {
                    ep.EnableNativePoisonMessageHandling = true;
                    ep.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                    ep.ConfigureConsumer<LongRunningHoldConsumer>();
                });
            },
            extraServices: services => services.AddSingleton(busyConsumerState));

        await clientHost.StartAsync(ct);
        try
        {
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            ISendEndpoint ep = await bus.GetSendEndpointAsync("ph-reg-busy", ct);
            await ep.SendAsync(new TriggerWorkItem(1), ct);
            await busyConsumerState.Entered.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);

            // Instance 2 starts without ph-reg-busy configured, then registers it dynamically with default false.
            using var logCapture2 = new LogCaptureProvider();
            await using TestServerHost instance2 = await TestServerHost.StartAsync(
                testDb.ConnectionString,
                opt => opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1),
                logCapture2,
                ct);

            var sw = Stopwatch.StartNew();
            await instance2.Services.GetRequiredService<BrokerEngine>()
                .RegisterEndpointAsync("ph-reg-busy", enableNativePoisonHandling: false, ct);
            sw.Stop();

            TestContext.WriteLine($"[PH-REG-BUSY] RegisterEndpointAsync completed in {sw.ElapsedMilliseconds} ms.");
            Assert.IsLessThan(5_000, sw.ElapsedMilliseconds, $"RegisterEndpointAsync must return promptly while consumer holds RECEIVE tx (took {sw.ElapsedMilliseconds} ms).");
            Assert.IsTrue(await IsPoisonHandlingEnabledAsync(testDb.ConnectionString, "q_ph_reg_busy", ct), "Busy queue should still be ON while consumer holds RECEIVE tx.");
            Assert.IsTrue(
                logCapture2.Entries.Any(static e => e.EventId == ServiceBrokerLogEventIds.QueuePoisonMessageHandlingAlterDeferred && e.Level == LogLevel.Warning),
                "Expected Warning EventId 1023 when RegisterEndpointAsync deferred q_ph_reg_busy.");

            await busyConsumerState.Exited.Task.WaitAsync(TimeSpan.FromSeconds(20), ct);
            await WaitForPoisonHandlingStateAsync(testDb.ConnectionString, "q_ph_reg_busy", expected: false, TimeSpan.FromSeconds(25), ct);
            Assert.IsTrue(
                logCapture2.Entries.Any(static e => e.EventId == ServiceBrokerLogEventIds.QueuePoisonMessageHandlingAltered && e.Level == LogLevel.Information),
                "Expected Information EventId 1024 once background worker altered q_ph_reg_busy.");
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task TemporaryEndpoint_RenewedChangesPoisonHandlingInBothDirections_AndLookupReflectsRealQueueSetting()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        using var logCapture1 = new LogCaptureProvider();
        await using TestServerHost server1 = await TestServerHost.StartAsync(
            testDb.ConnectionString,
            opt => opt.AllowTemporaryEndpointDdl = true,
            logCapture1,
            ct);

        var tempManager1 = server1.Services.GetRequiredService<ITemporaryEndpointManager>();
        const string slug = "tmp-ph-renew-test-0001";

        // Create with explicit true.
        EndpointTopologyModel created = await tempManager1.RegisterAsync(
            slug,
            "inst-1",
            "app",
            orphanTtlSeconds: 60,
            enableNativePoisonHandling: true,
            enableDeadLetterQueue: true,
            principal: null,
            ct);
        Assert.IsTrue(created.EnableNativePoisonMessageHandling);
        Assert.IsTrue(await IsPoisonHandlingEnabledAsync(testDb.ConnectionString, created.QueueName, ct));
        Assert.IsTrue(await IsPoisonHandlingEnabledAsync(testDb.ConnectionString, created.DeadLetterQueueName, ct));

        // Second server (cold cache) lookup must return the real SQL value (true), not hardcoded false.
        using var logCapture2 = new LogCaptureProvider();
        await using TestServerHost server2 = await TestServerHost.StartAsync(
            testDb.ConnectionString,
            opt => opt.AllowTemporaryEndpointDdl = true,
            logCapture2,
            ct);
        var tempManager2 = server2.Services.GetRequiredService<ITemporaryEndpointManager>();
        (EndpointTopologyModel Endpoint, TimeSpan OrphanTtl)? resolved = await tempManager2.TryResolveActiveEndpointAsync(
            slug,
            "inst-1",
            principal: null,
            ct);
        Assert.IsNotNull(resolved);
        Assert.IsTrue(resolved.Value.Endpoint.EnableNativePoisonMessageHandling, "Cache-miss lookup must return the live queue setting (true).");

        // Renew true -> false.
        EndpointTopologyModel renewedOff = await tempManager1.RegisterAsync(
            slug,
            "inst-1",
            "app",
            orphanTtlSeconds: 60,
            enableNativePoisonHandling: false,
            enableDeadLetterQueue: true,
            principal: null,
            ct);
        Assert.IsFalse(renewedOff.EnableNativePoisonMessageHandling);
        Assert.IsFalse(await IsPoisonHandlingEnabledAsync(testDb.ConnectionString, created.QueueName, ct));
        Assert.IsTrue(await IsPoisonHandlingEnabledAsync(testDb.ConnectionString, created.DeadLetterQueueName, ct), "Temporary DLQ must stay ON.");

        // Renew false -> true.
        EndpointTopologyModel renewedOn = await tempManager1.RegisterAsync(
            slug,
            "inst-1",
            "app",
            orphanTtlSeconds: 60,
            enableNativePoisonHandling: true,
            enableDeadLetterQueue: true,
            principal: null,
            ct);
        Assert.IsTrue(renewedOn.EnableNativePoisonMessageHandling);
        Assert.IsTrue(await IsPoisonHandlingEnabledAsync(testDb.ConnectionString, created.QueueName, ct));
    }

    [TestMethod]
    public async Task ConnectionKilledDuringStartupAlterQueue_TriggersFullRescanAndAltersAllQueuesInBackground()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        string[] endpoints = ["ph-ks1", "ph-ks2", "ph-ks3", "ph-ks4"];
        var initialOptions = new TopologyOptions { ProvisioningMode = ProvisioningMode.AutoCreate };
        foreach (string ep in endpoints)
        {
            initialOptions.Endpoints.Add(new EndpointTopologyDefinition(ep, EnableNativePoisonMessageHandling: true));
        }

        TopologyModel initialModel = TopologyModel.Build(initialOptions);
        var provisioner = new TopologyProvisioner(new SqlConnectionFactory(testDb.ConnectionString));
        await provisioner.ProvisionAsync(initialModel, initialOptions, ct);

        var holders = new List<(SqlConnection Connection, SqlTransaction Transaction)>();
        using var killerCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        Task<int> killerTask = Task.FromResult(0);
        try
        {
            foreach (EndpointTopologyModel epModel in initialModel.Endpoints)
            {
                holders.Add(await EnqueueAndHoldReceiveTransactionAsync(testDb.ConnectionString, initialModel, epModel.ServiceUri, epModel.QueueName, ct));
            }

            killerTask = StartAlterQueueSessionKillerAsync(testDb.ConnectionString, testDb.DatabaseName, killerCts.Token);

            using var logCapture = new LogCaptureProvider();
            await using TestServerHost server = await TestServerHost.StartAsync(
                testDb.ConnectionString,
                opt =>
                {
                    foreach (string ep in endpoints)
                    {
                        opt.Endpoints.Add(new EndpointTopologyDefinition(ep));
                    }
                },
                logCapture,
                ct);
            await server.Services.GetRequiredService<BrokerEngine>().InitializeAsync(ct);

            await killerCts.CancelAsync();
            int killedSpid = await killerTask;
            TestContext.WriteLine($"[PH-KILL-STARTUP] killedSpid={killedSpid}");
            Assert.IsGreaterThan(0, killedSpid, "Expected the killer task to terminate an active startup ALTER QUEUE session.");

            await ReleaseReceiveHoldersAsync(holders);
            holders.Clear();

            foreach (EndpointTopologyModel epModel in initialModel.Endpoints)
            {
                await WaitForPoisonHandlingStateAsync(testDb.ConnectionString, epModel.QueueName, expected: false, TimeSpan.FromSeconds(25), ct);
            }
        }
        finally
        {
            await killerCts.CancelAsync();
            try
            {
                _ = await killerTask;
            }
            catch (OperationCanceledException)
            {
                // Expected on teardown.
            }

            await ReleaseReceiveHoldersAsync(holders);
        }
    }

    [TestMethod]
    public async Task ConnectionKilledDuringBackgroundAlterQueue_KeepsQueuesPendingLogs4017And4018AndAltersAllQueues()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        string[] endpoints = ["ph-kb1", "ph-kb2", "ph-kb3", "ph-kb4"];
        var initialOptions = new TopologyOptions { ProvisioningMode = ProvisioningMode.AutoCreate };
        foreach (string ep in endpoints)
        {
            initialOptions.Endpoints.Add(new EndpointTopologyDefinition(ep, EnableNativePoisonMessageHandling: true));
        }

        TopologyModel initialModel = TopologyModel.Build(initialOptions);
        var provisioner = new TopologyProvisioner(new SqlConnectionFactory(testDb.ConnectionString));
        await provisioner.ProvisionAsync(initialModel, initialOptions, ct);

        var holders = new List<(SqlConnection Connection, SqlTransaction Transaction)>();
        using var killerCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        Task<int> killerTask = Task.FromResult(0);
        try
        {
            foreach (EndpointTopologyModel epModel in initialModel.Endpoints)
            {
                holders.Add(await EnqueueAndHoldReceiveTransactionAsync(testDb.ConnectionString, initialModel, epModel.ServiceUri, epModel.QueueName, ct));
            }

            using var logCapture = new LogCaptureProvider();
            await using TestServerHost server = await TestServerHost.StartAsync(
                testDb.ConnectionString,
                opt =>
                {
                    foreach (string ep in endpoints)
                    {
                        opt.Endpoints.Add(new EndpointTopologyDefinition(ep));
                    }
                },
                logCapture,
                ct);
            await server.Services.GetRequiredService<BrokerEngine>().InitializeAsync(ct);

            Assert.IsTrue(
                logCapture.Entries.Any(static e => e.EventId == ServiceBrokerLogEventIds.QueuePoisonMessageHandlingAlterDeferred && e.Level == LogLevel.Warning),
                "Expected startup pass to defer all busy queues with EventId 1023.");

            killerTask = StartAlterQueueSessionKillerAsync(testDb.ConnectionString, testDb.DatabaseName, killerCts.Token);
            int killedSpid = await killerTask.WaitAsync(TimeSpan.FromSeconds(20), ct);
            TestContext.WriteLine($"[PH-KILL-BG] killedSpid={killedSpid}");
            Assert.IsGreaterThan(0, killedSpid, "Expected the killer task to terminate an active background ALTER QUEUE session.");

            await WaitForLogEventAsync(logCapture, ServiceBrokerLogEventIds.QueuePoisonReconcilerTransientOutage, TimeSpan.FromSeconds(5), ct);

            await ReleaseReceiveHoldersAsync(holders);
            holders.Clear();

            foreach (EndpointTopologyModel epModel in initialModel.Endpoints)
            {
                await WaitForPoisonHandlingStateAsync(testDb.ConnectionString, epModel.QueueName, expected: false, TimeSpan.FromSeconds(25), ct);
            }

            await WaitForLogEventAsync(logCapture, ServiceBrokerLogEventIds.QueuePoisonReconcilerRecovered, TimeSpan.FromSeconds(5), ct);
            Assert.IsTrue(
                logCapture.Entries.Any(static e => e.EventId == ServiceBrokerLogEventIds.QueuePoisonMessageHandlingAltered && e.Level == LogLevel.Information),
                "Expected EventId 1024 once deferred background updates completed.");
        }
        finally
        {
            await killerCts.CancelAsync();
            try
            {
                _ = await killerTask;
            }
            catch (OperationCanceledException)
            {
                // Expected on teardown.
            }

            await ReleaseReceiveHoldersAsync(holders);
        }
    }

    [TestMethod]
    public async Task ValidateOnlyWithAllowTemporaryEndpointDdl_RenewedBusyTemporaryEndpointAltersInBackgroundWhileDurableQueueStaysUnchanged()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        var autoOptions = new TopologyOptions { ProvisioningMode = ProvisioningMode.AutoCreate };
        autoOptions.Endpoints.Add(new EndpointTopologyDefinition("ph-val-dur", EnableNativePoisonMessageHandling: true));
        TopologyModel durableModel = TopologyModel.Build(autoOptions);
        var provisioner = new TopologyProvisioner(new SqlConnectionFactory(testDb.ConnectionString));
        await provisioner.ProvisionAsync(durableModel, autoOptions, ct);
        Assert.IsTrue(await IsPoisonHandlingEnabledAsync(testDb.ConnectionString, "q_ph_val_dur", ct));

        using var logCapture = new LogCaptureProvider();
        await using TestServerHost server = await TestServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ProvisioningMode = ProvisioningMode.ValidateOnly;
                opt.AllowTemporaryEndpointDdl = true;
                opt.Endpoints.Add(new EndpointTopologyDefinition("ph-val-dur"));
            },
            logCapture,
            ct);
        await server.Services.GetRequiredService<BrokerEngine>().InitializeAsync(ct);

        Assert.IsTrue(
            logCapture.Entries.Any(static e => e.EventId == ServiceBrokerLogEventIds.QueuePoisonMessageHandlingMismatch && e.Level == LogLevel.Warning),
            "Expected EventId 1022 mismatch warning for durable queue in ValidateOnly mode.");
        Assert.IsTrue(await IsPoisonHandlingEnabledAsync(testDb.ConnectionString, "q_ph_val_dur", ct), "ValidateOnly must not alter durable queue q_ph_val_dur.");

        var tempManager = server.Services.GetRequiredService<ITemporaryEndpointManager>();
        const string slug = "tmp-val-busy-0001";
        EndpointTopologyModel created = await tempManager.RegisterAsync(
            slug,
            "inst-val-1",
            "app",
            orphanTtlSeconds: 120,
            enableNativePoisonHandling: true,
            enableDeadLetterQueue: true,
            principal: null,
            ct);
        Assert.IsTrue(await IsPoisonHandlingEnabledAsync(testDb.ConnectionString, created.QueueName, ct));

        var holders = new List<(SqlConnection Connection, SqlTransaction Transaction)>();
        try
        {
            holders.Add(await EnqueueAndHoldReceiveTransactionAsync(testDb.ConnectionString, durableModel, created.ServiceUri, created.QueueName, ct));

            EndpointTopologyModel renewed = await tempManager.RegisterAsync(
                slug,
                "inst-val-1",
                "app",
                orphanTtlSeconds: 120,
                enableNativePoisonHandling: false,
                enableDeadLetterQueue: true,
                principal: null,
                ct);
            Assert.IsTrue(renewed.EnableNativePoisonMessageHandling, "Renewed model must report live SQL value (true) while deferred.");
            Assert.IsTrue(
                logCapture.Entries.Any(static e => e.EventId == ServiceBrokerLogEventIds.QueuePoisonMessageHandlingAlterDeferred && e.Level == LogLevel.Warning),
                "Expected Warning EventId 1023 when busy temporary endpoint renewal is deferred.");

            await ReleaseReceiveHoldersAsync(holders);
            holders.Clear();

            await WaitForPoisonHandlingStateAsync(testDb.ConnectionString, created.QueueName, expected: false, TimeSpan.FromSeconds(25), ct);
            await WaitForLogEventAsync(logCapture, ServiceBrokerLogEventIds.QueuePoisonMessageHandlingAltered, TimeSpan.FromSeconds(5), ct);

            (EndpointTopologyModel Endpoint, TimeSpan OrphanTtl)? resolved = await tempManager.TryResolveActiveEndpointAsync(
                slug,
                "inst-val-1",
                principal: null,
                ct);
            Assert.IsNotNull(resolved);
            Assert.IsFalse(resolved.Value.Endpoint.EnableNativePoisonMessageHandling, "Cached temporary endpoint model must reflect OFF after background retry.");
            Assert.IsTrue(await IsPoisonHandlingEnabledAsync(testDb.ConnectionString, "q_ph_val_dur", ct), "ValidateOnly must NEVER alter durable queue q_ph_val_dur during background temporary retries.");
        }
        finally
        {
            await ReleaseReceiveHoldersAsync(holders);
        }
    }

    private static async Task<(SqlConnection Connection, SqlTransaction Transaction)> EnqueueAndHoldReceiveTransactionAsync(
        string connectionString,
        TopologyModel model,
        string targetServiceUri,
        string targetQueueName,
        CancellationToken ct)
    {
        await using (var sendConn = new SqlConnection(connectionString))
        {
            await sendConn.OpenAsync(ct).ConfigureAwait(false);
            string fromService = SqlIdentifierValidator.EscapeBracketIdentifier(model.BusInitiatorServiceUri);
            string toServiceLiteral = targetServiceUri.Replace("'", "''", StringComparison.Ordinal);
            string contract = SqlIdentifierValidator.EscapeBracketIdentifier(model.MessagingContractUri);
            string msgType = SqlIdentifierValidator.EscapeBracketIdentifier(model.EnvelopeMessageTypeUri);
            await using var sendCmd = new SqlCommand(
                $$"""
                DECLARE @h UNIQUEIDENTIFIER;
                BEGIN DIALOG CONVERSATION @h
                    FROM SERVICE {{fromService}}
                    TO SERVICE N'{{toServiceLiteral}}'
                    ON CONTRACT {{contract}}
                    WITH ENCRYPTION = OFF;
                SEND ON CONVERSATION @h MESSAGE TYPE {{msgType}} (CAST(N'{}' AS VARBINARY(MAX)));
                """,
                sendConn);
            await sendCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
        }

        var holdConn = new SqlConnection(connectionString);
        await holdConn.OpenAsync(ct).ConfigureAwait(false);
        SqlTransaction holdTx = (SqlTransaction)await holdConn.BeginTransactionAsync(ct).ConfigureAwait(false);
        string escapedQueue = SqlIdentifierValidator.EscapeBracketIdentifier(targetQueueName);
        await using var recvCmd = new SqlCommand(
            $"WAITFOR (RECEIVE TOP (1) message_body FROM [sb].{escapedQueue}), TIMEOUT 5000;",
            holdConn,
            holdTx);
        _ = await recvCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
        return (holdConn, holdTx);
    }

    private static async Task ReleaseReceiveHoldersAsync(List<(SqlConnection Connection, SqlTransaction Transaction)> holders)
    {
        foreach ((SqlConnection conn, SqlTransaction tx) in holders)
        {
            try
            {
                await tx.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception)
            {
                // Best-effort rollback during cleanup.
            }

            await tx.DisposeAsync().ConfigureAwait(false);
            await conn.DisposeAsync().ConfigureAwait(false);
        }
    }

    private static async Task<int> StartAlterQueueSessionKillerAsync(
        string testDbConnectionString,
        string databaseName,
        CancellationToken ct)
    {
        var builder = new SqlConnectionStringBuilder(testDbConnectionString) { InitialCatalog = "master" };
        await using var masterConn = new SqlConnection(builder.ConnectionString);
        await masterConn.OpenAsync(ct).ConfigureAwait(false);

        while (!ct.IsCancellationRequested)
        {
            await using var findCmd = new SqlCommand(
                """
                SELECT TOP (1) r.session_id
                FROM sys.dm_exec_requests AS r
                CROSS APPLY sys.dm_exec_sql_text(r.sql_handle) AS t
                WHERE r.session_id <> @@SPID
                  AND DB_NAME(r.database_id) = @db
                  AND t.text LIKE N'%ALTER QUEUE%'
                  AND t.text LIKE N'%POISON_MESSAGE_HANDLING%';
                """,
                masterConn);
            findCmd.Parameters.Add("@db", System.Data.SqlDbType.NVarChar, 128).Value = databaseName;
            object? scalar = await findCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
            if (scalar is not null and not DBNull)
            {
                int spid = Convert.ToInt32(scalar, CultureInfo.InvariantCulture);
                try
                {
                    await using var killCmd = new SqlCommand(string.Create(CultureInfo.InvariantCulture, $"KILL {spid};"), masterConn);
                    await killCmd.ExecuteNonQueryAsync(CancellationToken.None).ConfigureAwait(false);
                    return spid;
                }
                catch (SqlException)
                {
                    // Session may have finished between SELECT and KILL; keep polling.
                }
            }

            await Task.Delay(TimeSpan.FromMilliseconds(10), ct).ConfigureAwait(false);
        }

        return 0;
    }

    private static async Task WaitForLogEventAsync(LogCaptureProvider logCapture, int eventId, TimeSpan timeout, CancellationToken ct)
    {
        var deadline = DateTimeOffset.UtcNow.Add(timeout);
        while (DateTimeOffset.UtcNow < deadline)
        {
            if (logCapture.Entries.Any(e => e.EventId == eventId))
            {
                return;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(50), ct).ConfigureAwait(false);
        }

        Assert.Fail($"Expected EventId {eventId} was not logged within {timeout.TotalSeconds:F1}s.");
    }

    private static async Task WaitForPoisonHandlingStateAsync(
        string connectionString,
        string queueName,
        bool expected,
        TimeSpan timeout,
        CancellationToken ct)
    {
        var deadline = DateTimeOffset.UtcNow.Add(timeout);
        while (DateTimeOffset.UtcNow < deadline)
        {
            if (await IsPoisonHandlingEnabledAsync(connectionString, queueName, ct) == expected)
            {
                return;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(200), ct).ConfigureAwait(false);
        }

        Assert.AreEqual(expected, await IsPoisonHandlingEnabledAsync(connectionString, queueName, ct), $"Queue '{queueName}' did not reach POISON_MESSAGE_HANDLING={expected} within {timeout.TotalSeconds:F1}s.");
    }

    private static async Task<IReadOnlyList<string>> FindQueuesByPrefixAsync(string connectionString, string prefix, CancellationToken ct)
    {
        var names = new List<string>();
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand(
            """
            SELECT q.name
            FROM sys.service_queues AS q
            INNER JOIN sys.schemas AS s ON q.schema_id = s.schema_id
            WHERE s.name = N'sb' AND q.name LIKE @pattern
            ORDER BY q.name;
            """,
            conn);
        cmd.Parameters.AddWithValue("@pattern", $"{prefix}%");
        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            names.Add(reader.GetString(0));
        }

        return names;
    }

    private static async Task<bool> IsPoisonHandlingEnabledAsync(string connectionString, string queueName, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand(
            """
            SELECT q.is_poison_message_handling_enabled
            FROM sys.service_queues AS q
            INNER JOIN sys.schemas AS s ON q.schema_id = s.schema_id
            WHERE s.name = N'sb' AND q.name = @q;
            """,
            conn);
        cmd.Parameters.AddWithValue("@q", queueName);
        return Convert.ToBoolean(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task ExecuteSqlAsync(string connectionString, string sql, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand(sql, conn);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task<bool> IsQueueEnabledAsync(string connectionString, string queueName, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand(
            """
            SELECT q.is_receive_enabled
            FROM sys.service_queues AS q
            INNER JOIN sys.schemas AS s ON q.schema_id = s.schema_id
            WHERE s.name = N'sb' AND q.name = @q;
            """,
            conn);
        cmd.Parameters.AddWithValue("@q", queueName);
        return Convert.ToBoolean(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task<long> CountQueueMessagesAsync(string connectionString, string queueName, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        string escaped = SqlIdentifierValidator.EscapeBracketIdentifier(queueName);
        await using var cmd = new SqlCommand($"SELECT COUNT_BIG(*) FROM [sb].{escaped};", conn);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static IHost BuildClientHost(
        Uri grpcAddress,
        string appName,
        DeliveryCapture capture,
        Action<IServiceBrokerClientConfigurator> configureEndpoints,
        Action<IServiceCollection>? extraServices = null)
    {
        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.Services.AddSingleton(capture);
        extraServices?.Invoke(builder.Services);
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

    [MessageType("urn:message:it-ph:trigger-work:v1")]
    private sealed record TriggerWorkItem(int Index);

    [MessageType("urn:message:it-ph:target-payload:v1")]
    private sealed record TargetPayload(int SourceIndex, string Label, string PartitionKey);

    [MessageType("urn:message:it-ph:two-bad-work:v1")]
    private sealed record TwoBadWorkItem(int Index, bool Oversized, string TargetEndpoint);

    [MessageType("urn:message:it-ph:hang-work:v1")]
    private sealed record HangWorkItem(int Index, bool HangForever);

    private sealed record CapturedTargetItem(Guid MessageId, int SourceIndex, string Label);

    private sealed record SlowTwoBadOptions(string TargetEndpoint, TimeSpan Delay, ConcurrentDictionary<int, int> HealthyCounts);

    private sealed class WorkerGate(int expectedCount)
    {
        private int _entered;
        private readonly TaskCompletionSource _allEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public bool IsReleased => _release.Task.IsCompleted;

        public async Task EnterAndWaitAsync(CancellationToken ct)
        {
            if (Interlocked.Increment(ref _entered) >= expectedCount)
            {
                _allEntered.TrySetResult();
            }

            await _release.Task.WaitAsync(ct).ConfigureAwait(false);
        }

        public async Task AllEnteredOrTimeoutAsync(TimeSpan timeout, CancellationToken ct)
        {
            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            timeoutCts.CancelAfter(timeout);
            try
            {
                await _allEntered.Task.WaitAsync(timeoutCts.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!ct.IsCancellationRequested)
            {
                // Safety valve.
            }
        }

        public void Release() => _release.TrySetResult();
    }

    private sealed class DeliveryCapture
    {
        private readonly ConcurrentDictionary<string, ConcurrentQueue<CapturedTargetItem>> _buckets = new(StringComparer.OrdinalIgnoreCase);

        public void Record(string bucket, CapturedTargetItem item)
        {
            ConcurrentQueue<CapturedTargetItem> queue = _buckets.GetOrAdd(bucket, static _ => new ConcurrentQueue<CapturedTargetItem>());
            queue.Enqueue(item);
        }

        public IReadOnlyList<CapturedTargetItem> GetItems(string bucket) =>
            _buckets.TryGetValue(bucket, out ConcurrentQueue<CapturedTargetItem>? queue)
                ? [.. queue]
                : [];

        public void Clear() => _buckets.Clear();

        public async Task WaitForCountAsync(string bucket, int expected, TimeSpan timeout, CancellationToken ct)
        {
            var deadline = DateTimeOffset.UtcNow.Add(timeout);
            while (DateTimeOffset.UtcNow < deadline)
            {
                if (GetItems(bucket).Count >= expected)
                {
                    return;
                }

                await Task.Delay(TimeSpan.FromMilliseconds(50), ct).ConfigureAwait(false);
            }

            throw new TimeoutException($"Bucket '{bucket}' received {GetItems(bucket).Count}/{expected} messages within {timeout.TotalSeconds:F1}s.");
        }
    }

    private sealed class AlternatingSendConsumer(WorkerGate gate) : IConsumer<TriggerWorkItem>
    {
        public async Task ConsumeAsync(ConsumeContext<TriggerWorkItem> context, CancellationToken cancellationToken = default)
        {
            int n = context.Message.Index;
            if (!gate.IsReleased)
            {
                await gate.EnterAndWaitAsync(cancellationToken).ConfigureAwait(false);
            }

            string[] order = (n % 2 == 0)
                ? ["ph-t0", "ph-t1", "ph-t2"]
                : ["ph-t2", "ph-t1", "ph-t0"];

            foreach (string target in order)
            {
                ISendEndpoint endpoint = await context.GetSendEndpointAsync(target, cancellationToken).ConfigureAwait(false);
                await endpoint.SendAsync(new TargetPayload(n, $"n{n}-{target}", "k"), ctx => ctx.PartitionKey = "k", cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private sealed class PhT0Consumer(DeliveryCapture capture) : IConsumer<TargetPayload>
    {
        public Task ConsumeAsync(ConsumeContext<TargetPayload> context, CancellationToken cancellationToken = default)
        {
            capture.Record("ph-t0", new(context.MessageId, context.Message.SourceIndex, context.Message.Label));
            return Task.CompletedTask;
        }
    }

    private sealed class PhT1Consumer(DeliveryCapture capture) : IConsumer<TargetPayload>
    {
        public Task ConsumeAsync(ConsumeContext<TargetPayload> context, CancellationToken cancellationToken = default)
        {
            capture.Record("ph-t1", new(context.MessageId, context.Message.SourceIndex, context.Message.Label));
            return Task.CompletedTask;
        }
    }

    private sealed class PhT2Consumer(DeliveryCapture capture) : IConsumer<TargetPayload>
    {
        public Task ConsumeAsync(ConsumeContext<TargetPayload> context, CancellationToken cancellationToken = default)
        {
            capture.Record("ph-t2", new(context.MessageId, context.Message.SourceIndex, context.Message.Label));
            return Task.CompletedTask;
        }
    }

    private sealed class PhRollConsumer(DeliveryCapture capture) : IConsumer<TargetPayload>
    {
        public Task ConsumeAsync(ConsumeContext<TargetPayload> context, CancellationToken cancellationToken = default)
        {
            capture.Record("ph-roll", new(context.MessageId, context.Message.SourceIndex, context.Message.Label));
            return Task.CompletedTask;
        }
    }

    private sealed class BusyConsumerState(TimeSpan holdDuration)
    {
        public TimeSpan HoldDuration { get; } = holdDuration;
        public TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Exited { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class SteadyDeliveryGapTracker
    {
        private readonly Lock _sync = new();
        private readonly Stopwatch _clock = Stopwatch.StartNew();
        private bool _measuring;
        private TimeSpan _lastDelivery;
        private TimeSpan _maxGap;
        private int _count;

        public TimeSpan MaxGap
        {
            get
            {
                lock (_sync)
                {
                    return _maxGap;
                }
            }
        }

        public void BeginMeasurementWindow()
        {
            lock (_sync)
            {
                _measuring = true;
                _lastDelivery = _clock.Elapsed;
                _maxGap = TimeSpan.Zero;
            }
        }

        public TimeSpan EndMeasurementWindow()
        {
            lock (_sync)
            {
                if (_measuring)
                {
                    TimeSpan tailGap = _clock.Elapsed - _lastDelivery;
                    if (tailGap > _maxGap)
                    {
                        _maxGap = tailGap;
                    }

                    _measuring = false;
                }

                return _maxGap;
            }
        }

        public void RecordDelivery()
        {
            lock (_sync)
            {
                TimeSpan now = _clock.Elapsed;
                if (_measuring)
                {
                    TimeSpan gap = now - _lastDelivery;
                    if (gap > _maxGap)
                    {
                        _maxGap = gap;
                    }

                    _lastDelivery = now;
                }

                _count++;
            }
        }

        public async Task WaitForCountAsync(int expected, TimeSpan timeout, CancellationToken ct)
        {
            var deadline = DateTimeOffset.UtcNow.Add(timeout);
            while (DateTimeOffset.UtcNow < deadline)
            {
                lock (_sync)
                {
                    if (_count >= expected)
                    {
                        return;
                    }
                }

                await Task.Delay(TimeSpan.FromMilliseconds(50), ct).ConfigureAwait(false);
            }

            int actual;
            lock (_sync)
            {
                actual = _count;
            }

            throw new TimeoutException($"Steady tracker received {actual}/{expected} messages within {timeout.TotalSeconds:F1}s.");
        }
    }

    private sealed class SteadyTrafficConsumer(SteadyDeliveryGapTracker tracker) : IConsumer<TargetPayload>
    {
        public Task ConsumeAsync(ConsumeContext<TargetPayload> context, CancellationToken cancellationToken = default)
        {
            tracker.RecordDelivery();
            return Task.CompletedTask;
        }
    }

    private sealed class LongRunningHoldConsumer(BusyConsumerState state) : IConsumer<TriggerWorkItem>
    {
        public async Task ConsumeAsync(ConsumeContext<TriggerWorkItem> context, CancellationToken cancellationToken = default)
        {
            state.Entered.TrySetResult();
            try
            {
                await Task.Delay(state.HoldDuration, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                state.Exited.TrySetResult();
            }
        }
    }

    private sealed class TwoBadOversizedConsumer : IConsumer<TwoBadWorkItem>
    {
        private static readonly string OversizedPayload = new('x', 300_000);

        public async Task ConsumeAsync(ConsumeContext<TwoBadWorkItem> context, CancellationToken cancellationToken = default)
        {
            ISendEndpoint endpoint = await context.GetSendEndpointAsync(context.Message.TargetEndpoint, cancellationToken).ConfigureAwait(false);
            string label = context.Message.Oversized ? OversizedPayload : $"ok-{context.Message.Index}";
            await endpoint.SendAsync(new TargetPayload(context.Message.Index, label, "k"), ctx => ctx.PartitionKey = "k", cancellationToken).ConfigureAwait(false);
        }
    }

    private sealed class TwoBadCaptureConsumer(DeliveryCapture capture) : IConsumer<TargetPayload>
    {
        public Task ConsumeAsync(ConsumeContext<TargetPayload> context, CancellationToken cancellationToken = default)
        {
            capture.Record("ph-2i-t0", new(context.MessageId, context.Message.SourceIndex, context.Message.Label));
            return Task.CompletedTask;
        }
    }

    private sealed class SlowTwoBadOversizedConsumer(SlowTwoBadOptions options) : IConsumer<TwoBadWorkItem>
    {
        private static readonly string OversizedPayload = new('x', 300_000);

        public async Task ConsumeAsync(ConsumeContext<TwoBadWorkItem> context, CancellationToken cancellationToken = default)
        {
            if (options.Delay > TimeSpan.Zero)
            {
                await Task.Delay(options.Delay, cancellationToken).ConfigureAwait(false);
            }

            if (!context.Message.Oversized)
            {
                options.HealthyCounts.AddOrUpdate(context.Message.Index, 1, static (_, prev) => prev + 1);
            }

            ISendEndpoint endpoint = await context.GetSendEndpointAsync(context.Message.TargetEndpoint, cancellationToken).ConfigureAwait(false);
            string label = context.Message.Oversized ? OversizedPayload : $"ok-{context.Message.Index}";
            await endpoint.SendAsync(new TargetPayload(context.Message.Index, label, "k"), ctx => ctx.PartitionKey = "k", cancellationToken).ConfigureAwait(false);
        }
    }

    private sealed class SlowTwoBadCaptureConsumer(DeliveryCapture capture, SlowTwoBadOptions options) : IConsumer<TargetPayload>
    {
        public Task ConsumeAsync(ConsumeContext<TargetPayload> context, CancellationToken cancellationToken = default)
        {
            capture.Record(options.TargetEndpoint, new(context.MessageId, context.Message.SourceIndex, context.Message.Label));
            return Task.CompletedTask;
        }
    }

    private sealed class HangingOrForwardConsumer : IConsumer<HangWorkItem>
    {
        public async Task ConsumeAsync(ConsumeContext<HangWorkItem> context, CancellationToken cancellationToken = default)
        {
            if (context.Message.HangForever)
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken).ConfigureAwait(false);
            }

            ISendEndpoint endpoint = await context.GetSendEndpointAsync("ph-hang-t0", cancellationToken).ConfigureAwait(false);
            await endpoint.SendAsync(new TargetPayload(context.Message.Index, $"ok-{context.Message.Index}", "k"), ctx => ctx.PartitionKey = "k", cancellationToken).ConfigureAwait(false);
        }
    }

    private sealed class HangCaptureConsumer(DeliveryCapture capture) : IConsumer<TargetPayload>
    {
        public Task ConsumeAsync(ConsumeContext<TargetPayload> context, CancellationToken cancellationToken = default)
        {
            capture.Record("ph-hang-t0", new(context.MessageId, context.Message.SourceIndex, context.Message.Label));
            return Task.CompletedTask;
        }
    }

    private sealed class LogCaptureProvider : ILoggerProvider
    {
        public ConcurrentQueue<(LogLevel Level, int EventId, string Message, Exception? Exception)> Entries { get; } = new();

        public ILogger CreateLogger(string categoryName) => new CaptureLogger(Entries);

        public void Dispose()
        {
        }

        public int CountEventId(int eventId) => Entries.Count(e => e.EventId == eventId);

        public ILogger<T> CreateLogger<T>() => new TypedCaptureLogger<T>(Entries);

        public int CountSqlError(int errorNumber) => Entries.Count(e =>
            e.Exception is not null
            && SqlTransientErrorDetector.TryGetSqlErrorNumber(e.Exception, out int n)
            && n == errorNumber);

        private sealed class TypedCaptureLogger<T>(ConcurrentQueue<(LogLevel, int, string, Exception?)> entries) : ILogger<T>
        {
            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Information;

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter)
            {
                if (IsEnabled(logLevel))
                {
                    entries.Enqueue((logLevel, eventId.Id, formatter(state, exception), exception));
                }
            }
        }

        private sealed class CaptureLogger(ConcurrentQueue<(LogLevel, int, string, Exception?)> entries) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Information;

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter)
            {
                if (IsEnabled(logLevel))
                {
                    entries.Enqueue((logLevel, eventId.Id, formatter(state, exception), exception));
                }
            }
        }
    }

    private sealed class TestServerHost : IAsyncDisposable
    {
        private readonly WebApplication _app;

        private TestServerHost(WebApplication app, Uri grpcAddress)
        {
            _app = app;
            GrpcAddress = grpcAddress;
        }

        public IServiceProvider Services => _app.Services;

        public Uri GrpcAddress { get; }

        public static async Task<TestServerHost> StartAsync(
            string connectionString,
            Action<SqlServerTransportOptions> configureOptions,
            LogCaptureProvider logCapture,
            CancellationToken ct)
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.SetMinimumLevel(LogLevel.Information);
            builder.Logging.AddProvider(logCapture);

            builder.WebHost.ConfigureKestrel(kestrel =>
                kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2));

            builder.Services.AddServiceBrokerService(opt =>
            {
                opt.ConnectionString = connectionString;
                opt.ProvisioningMode = ProvisioningMode.AutoCreate;
                configureOptions(opt);
            });

            WebApplication app = builder.Build();
            app.MapServiceBrokerGrpc();
            await app.StartAsync(ct).ConfigureAwait(false);

            IServer server = app.Services.GetRequiredService<IServer>();
            Uri grpcUri = new(server.Features.Get<IServerAddressesFeature>()!.Addresses.Single());
            return new TestServerHost(app, grpcUri);
        }

        public async ValueTask DisposeAsync()
        {
            await _app.StopAsync(CancellationToken.None).ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
        }
    }
}
