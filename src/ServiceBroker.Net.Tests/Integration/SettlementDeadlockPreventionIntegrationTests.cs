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
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Management;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;
using ServiceBroker.Net.Tests.Fixtures;

namespace ServiceBroker.Net.Tests.Integration;

/// <summary>
/// Real SQL Server 2022 integration tests verifying canonical dialog-slot ordering across settlement,
/// mixed send/publish/schedule operations, multi-message receive batches, cross-endpoint contention,
/// and transient SQL Error <c>1205</c> deadlock recovery without disabling receive queues.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed class SettlementDeadlockPreventionIntegrationTests
{
    private static readonly string[] Targets = ["dl-t0", "dl-t1", "dl-t2"];
    private static readonly int[] ExpectedTwoBadHealthyIndices = [0, 1, 2];

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task ConcurrentConsumers_OppositeOrderPartitionedSends_AllDeliverOnceInOrderAndQueueStaysEnabled()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        var connBuilder = new SqlConnectionStringBuilder(testDb.ConnectionString)
        {
            MaxPoolSize = 100,
            Pooling = true,
        };
        using var logCapture = new LogCaptureProvider();

        await using DeadlockTestServerHost server = await DeadlockTestServerHost.StartAsync(
            connBuilder.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(50);
                opt.SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(500);
                opt.MaxTotalSqlReceiveWorkers = 24;
                opt.Endpoints.Add(new EndpointTopologyDefinition("dl-src", EnableNativePoisonMessageHandling: true));
                foreach (string target in Targets)
                {
                    opt.Endpoints.Add(new EndpointTopologyDefinition(target));
                }
            },
            logCapture,
            ct);

        var capture = new DeliveryCapture();
        var barrier = new WorkerGate(expectedCount: 8);
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-dl-opposite",
            capture,
            cfg =>
            {
                cfg.ReceiveEndpoint("dl-src", ep =>
                {
                    ep.ConcurrencyLimit = 8;
                    ep.ReceiveBatchSize = 1;
                    ep.EnableNativePoisonMessageHandling = true;
                    ep.ConfigureConsumer<OppositeOrderSendConsumer>();
                });
                cfg.ReceiveEndpoint("dl-t0", ep => ep.ConfigureConsumer<Target0CaptureConsumer>());
                cfg.ReceiveEndpoint("dl-t1", ep => ep.ConfigureConsumer<Target1CaptureConsumer>());
                cfg.ReceiveEndpoint("dl-t2", ep => ep.ConfigureConsumer<Target2CaptureConsumer>());
            },
            extraServices: services => services.AddSingleton(barrier));

        await clientHost.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);

            IBus bus = clientHost.Services.GetRequiredService<IBus>();

            // Warm up all 3 pooled dialogs for PartitionKey "k" before the concurrent burst.
            foreach (string target in Targets)
            {
                ISendEndpoint endpoint = await bus.GetSendEndpointAsync(target, ct);
                await endpoint.SendAsync(
                    new TargetPayload(-1, "warmup", "k"),
                    ctx => ctx.PartitionKey = "k",
                    ct);
            }

            await Task.WhenAll(
                capture.WaitForCountAsync("dl-t0", 1, TimeSpan.FromSeconds(10), ct),
                capture.WaitForCountAsync("dl-t1", 1, TimeSpan.FromSeconds(10), ct),
                capture.WaitForCountAsync("dl-t2", 1, TimeSpan.FromSeconds(10), ct));
            capture.Clear();

            ISendEndpoint src = await bus.GetSendEndpointAsync("dl-src", ct);
            for (int n = 0; n < 30; n++)
            {
                // No PartitionKey on source so all 8 workers receive concurrently across DialogPool slots.
                await src.SendAsync(new TriggerWorkItem(n), ct);
            }

            // Wait until all 8 workers have entered, then release together.
            await barrier.AllEnteredOrTimeoutAsync(TimeSpan.FromSeconds(10), ct);
            barrier.Release();

            try
            {
                await Task.WhenAll(
                    capture.WaitForCountAsync("dl-t0", 30, TimeSpan.FromSeconds(25), ct),
                    capture.WaitForCountAsync("dl-t1", 30, TimeSpan.FromSeconds(25), ct),
                    capture.WaitForCountAsync("dl-t2", 30, TimeSpan.FromSeconds(25), ct));
            }
            catch (TimeoutException)
            {
                bool qEnabledNow = await IsQueueEnabledAsync(connBuilder.ConnectionString, "q_dl_src", ct);
                long qRemaining = await CountQueueMessagesAsync(connBuilder.ConnectionString, "q_dl_src", ct);
                int deadlockLogs = logCapture.CountDeadlocks();
                int disabledLogs = logCapture.CountEventId(ServiceBrokerLogEventIds.QueueDisabledDetected);
                TestContext.WriteLine(
                    $"[DEADLOCK-DIAG] t0={capture.GetItems("dl-t0").Count} t1={capture.GetItems("dl-t1").Count} t2={capture.GetItems("dl-t2").Count} " +
                    $"q_dl_src_enabled={qEnabledNow} q_remaining={qRemaining} deadlock_logs={deadlockLogs} queue_disabled_logs={disabledLogs}");
                throw;
            }

            bool qEnabled = await IsQueueEnabledAsync(connBuilder.ConnectionString, "q_dl_src", ct);
            int totalDeadlocks = logCapture.CountDeadlocks();
            int totalDisabled = logCapture.CountEventId(ServiceBrokerLogEventIds.QueueDisabledDetected);
            TestContext.WriteLine(
                $"[DEADLOCK-OK] t0={capture.GetItems("dl-t0").Count} t1={capture.GetItems("dl-t1").Count} t2={capture.GetItems("dl-t2").Count} " +
                $"q_dl_src_enabled={qEnabled} deadlock_logs={totalDeadlocks} queue_disabled_logs={totalDisabled}");

            Assert.IsTrue(qEnabled, "q_dl_src must stay enabled.");
            Assert.AreEqual(0, totalDisabled, "Zero EventId 5001 QueueDisabledDetected alerts expected.");
            Assert.AreEqual(0, totalDeadlocks, "Canonical ordering must eliminate AB-BA deadlocks.");

            foreach (string target in Targets)
            {
                IReadOnlyList<CapturedTargetItem> items = capture.GetItems(target);
                Assert.AreEqual(30, items.Count, $"{target} must receive exactly 30 messages.");
                Assert.AreEqual(
                    30,
                    items.Select(static i => i.MessageId).Distinct().Count(),
                    $"{target} must contain zero duplicate message IDs.");
            }
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task ConcurrentConsumers_MixedSendsPublishesAndImmediateSchedules_PreserveOrderAndKeepQueuesEnabled()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        using var logCapture = new LogCaptureProvider();
        await using DeadlockTestServerHost server = await DeadlockTestServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(50);
                opt.SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(500);
                opt.MaxTotalSqlReceiveWorkers = 24;
                opt.Endpoints.Add(new EndpointTopologyDefinition("dl-mix-src", EnableNativePoisonMessageHandling: true));
                opt.Endpoints.Add(new EndpointTopologyDefinition("dl-mix-t0"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("dl-mix-t1"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("dl-mix-t2"));
            },
            logCapture,
            ct);

        var capture = new DeliveryCapture();
        var barrier = new WorkerGate(expectedCount: 8);
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-dl-mixed",
            capture,
            cfg =>
            {
                cfg.ReceiveEndpoint("dl-mix-src", ep =>
                {
                    ep.ConcurrencyLimit = 8;
                    ep.ReceiveBatchSize = 1;
                    ep.EnableNativePoisonMessageHandling = true;
                    ep.ConfigureConsumer<MixedOpsConsumer>();
                });
                cfg.ReceiveEndpoint("dl-mix-t0", ep =>
                {
                    ep.ConfigureConsumer<MixT0TargetConsumer>();
                    ep.ConfigureConsumer<MixT0EventConsumer>();
                });
                cfg.ReceiveEndpoint("dl-mix-t1", ep =>
                {
                    ep.ConfigureConsumer<MixT1TargetConsumer>();
                    ep.ConfigureConsumer<MixT1EventConsumer>();
                });
                cfg.ReceiveEndpoint("dl-mix-t2", ep =>
                {
                    ep.ConfigureConsumer<MixT2TargetConsumer>();
                    ep.ConfigureConsumer<MixT2EventConsumer>();
                });
            },
            extraServices: services => services.AddSingleton(barrier));

        await clientHost.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
            IBus bus = clientHost.Services.GetRequiredService<IBus>();

            // Warm up all 3 dialogs for PartitionKey "k".
            foreach (string target in new[] { "dl-mix-t0", "dl-mix-t1", "dl-mix-t2" })
            {
                ISendEndpoint endpoint = await bus.GetSendEndpointAsync(target, ct);
                await endpoint.SendAsync(new TargetPayload(-1, "warmup", "k"), ctx => ctx.PartitionKey = "k", ct);
            }

            await Task.WhenAll(
                capture.WaitForCountAsync("mix-t0-cmd", 1, TimeSpan.FromSeconds(10), ct),
                capture.WaitForCountAsync("mix-t1-cmd", 1, TimeSpan.FromSeconds(10), ct),
                capture.WaitForCountAsync("mix-t2-cmd", 1, TimeSpan.FromSeconds(10), ct));
            capture.Clear();

            const int triggerCount = 24;
            ISendEndpoint src = await bus.GetSendEndpointAsync("dl-mix-src", ct);
            for (int n = 0; n < triggerCount; n++)
            {
                await src.SendAsync(new TriggerWorkItem(n), ct);
            }

            await barrier.AllEnteredOrTimeoutAsync(TimeSpan.FromSeconds(10), ct);
            barrier.Release();

            // Concurrently issue standalone multicast PublishAsync and PublishBatchAsync with PartitionKey "k".
            const int standaloneSinglePublishes = 5;
            const int standaloneBatchEvents = 4;
            Task standalonePublishesTask = Task.Run(async () =>
            {
                for (int i = 0; i < standaloneSinglePublishes; i++)
                {
                    await bus.PublishAsync(new MixedEvent(1000 + i, "single"), ctx => ctx.PartitionKey = "k", ct);
                }

                MixedEvent[] batchEvents = Enumerable.Range(0, standaloneBatchEvents)
                    .Select(static i => new MixedEvent(2000 + i, "batch"))
                    .ToArray();
                await bus.PublishBatchAsync(batchEvents, ctx => ctx.PartitionKey = "k", ct);
            }, ct);

            await standalonePublishesTask;

            int expectedEvents = triggerCount + standaloneSinglePublishes + standaloneBatchEvents;
            await Task.WhenAll(
                // t0: 1 partitioned send + 1 unordered send per trigger
                capture.WaitForCountAsync("mix-t0-cmd", triggerCount * 2, TimeSpan.FromSeconds(25), ct),
                // t1: 1 immediate ScheduleSend per trigger
                capture.WaitForCountAsync("mix-t1-cmd", triggerCount, TimeSpan.FromSeconds(25), ct),
                // t2: 2 ordered partitioned sends (seq=1, seq=2) + 1 unordered send per trigger
                capture.WaitForCountAsync("mix-t2-cmd", triggerCount * 3, TimeSpan.FromSeconds(25), ct),
                capture.WaitForCountAsync("mix-t0-evt", expectedEvents, TimeSpan.FromSeconds(25), ct),
                capture.WaitForCountAsync("mix-t1-evt", expectedEvents, TimeSpan.FromSeconds(25), ct),
                capture.WaitForCountAsync("mix-t2-evt", expectedEvents, TimeSpan.FromSeconds(25), ct));

            Assert.IsTrue(await IsQueueEnabledAsync(testDb.ConnectionString, "q_dl_mix_src", ct), "q_dl_mix_src must stay enabled.");
            Assert.AreEqual(0, logCapture.CountEventId(ServiceBrokerLogEventIds.QueueDisabledDetected));
            Assert.AreEqual(0, logCapture.CountDeadlocks(), "Canonical ordering must eliminate AB-BA deadlocks.");

            // Verify FIFO ordering on t2 for every trigger's (seq=1, seq=2) pair sent on PartitionKey "k".
            IReadOnlyList<CapturedTargetItem> t2Cmds = capture.GetItems("mix-t2-cmd");
            Assert.AreEqual(triggerCount * 3, t2Cmds.Select(static i => i.MessageId).Distinct().Count());
            for (int n = 0; n < triggerCount; n++)
            {
                int seq1Idx = IndexOfLabel(t2Cmds, $"n{n}-seq1");
                int seq2Idx = IndexOfLabel(t2Cmds, $"n{n}-seq2");
                Assert.IsGreaterThanOrEqualTo(0, seq1Idx, $"Missing n{n}-seq1 on t2.");
                Assert.IsGreaterThanOrEqualTo(0, seq2Idx, $"Missing n{n}-seq2 on t2.");
                Assert.IsLessThan(seq2Idx, seq1Idx, $"FIFO order violated on dl-mix-t2 for n={n}: seq1 at {seq1Idx}, seq2 at {seq2Idx}.");
            }

            // Verify zero duplicates across all event buckets.
            foreach (string evtBucket in new[] { "mix-t0-evt", "mix-t1-evt", "mix-t2-evt" })
            {
                IReadOnlyList<CapturedTargetItem> evts = capture.GetItems(evtBucket);
                Assert.AreEqual(expectedEvents, evts.Count);
                Assert.AreEqual(expectedEvents, evts.Select(static i => i.MessageId).Distinct().Count());
            }

            TestContext.WriteLine($"[DEADLOCK-MIXED-OK] deadlocks={logCapture.CountDeadlocks()} events={expectedEvents}");
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task ConcurrentConsumers_ReceiveBatchSizeGreaterThanOne_CrossMessageOppositeOrderNoDeadlock()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        using var logCapture = new LogCaptureProvider();
        await using DeadlockTestServerHost server = await DeadlockTestServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(50);
                opt.SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(500);
                opt.MaxTotalSqlReceiveWorkers = 24;
                opt.Endpoints.Add(new EndpointTopologyDefinition("dl-bat-src", EnableNativePoisonMessageHandling: true));
                opt.Endpoints.Add(new EndpointTopologyDefinition("dl-bat-t0"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("dl-bat-t1"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("dl-bat-t2"));
            },
            logCapture,
            ct);

        var capture = new DeliveryCapture();
        var barrier = new WorkerGate(expectedCount: 8);
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-dl-batch",
            capture,
            cfg =>
            {
                cfg.ReceiveEndpoint("dl-bat-src", ep =>
                {
                    ep.ConcurrencyLimit = 32;
                    ep.ReceiveBatchSize = 4;
                    ep.EnableNativePoisonMessageHandling = true;
                    ep.ConfigureConsumer<BatchSingleTargetAlternatingConsumer>();
                });
                cfg.ReceiveEndpoint("dl-bat-t0", ep => ep.ConfigureConsumer<BatT0CaptureConsumer>());
                cfg.ReceiveEndpoint("dl-bat-t1", ep => ep.ConfigureConsumer<BatT1CaptureConsumer>());
                cfg.ReceiveEndpoint("dl-bat-t2", ep => ep.ConfigureConsumer<BatT2CaptureConsumer>());
            },
            extraServices: services => services.AddSingleton(barrier));

        await clientHost.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
            IBus bus = clientHost.Services.GetRequiredService<IBus>();

            // Warm dialogs for PartitionKey "k".
            foreach (string target in new[] { "dl-bat-t0", "dl-bat-t1", "dl-bat-t2" })
            {
                ISendEndpoint endpoint = await bus.GetSendEndpointAsync(target, ct);
                await endpoint.SendAsync(new TargetPayload(-1, "warmup", "k"), ctx => ctx.PartitionKey = "k", ct);
            }

            await Task.WhenAll(
                capture.WaitForCountAsync("bat-t0", 1, TimeSpan.FromSeconds(10), ct),
                capture.WaitForCountAsync("bat-t1", 1, TimeSpan.FromSeconds(10), ct),
                capture.WaitForCountAsync("bat-t2", 1, TimeSpan.FromSeconds(10), ct));
            capture.Clear();

            // 8 source partition keys x 24 messages = 192 messages.
            // Even source keys send i % 3; odd source keys send 2 - (i % 3), all with PartitionKey "k".
            const int sourceKeys = 8;
            const int messagesPerKey = 24;
            const int expectedPerTarget = (sourceKeys * messagesPerKey) / 3;
            ISendEndpoint src = await bus.GetSendEndpointAsync("dl-bat-src", ct);
            for (int s = 0; s < sourceKeys; s++)
            {
                string srcKey = $"src-{s}";
                for (int i = 0; i < messagesPerKey; i++)
                {
                    await src.SendAsync(new SourcedWorkItem(s, i), ctx => ctx.PartitionKey = srcKey, ct);
                }
            }

            await barrier.AllEnteredOrTimeoutAsync(TimeSpan.FromSeconds(10), ct);
            barrier.Release();

            await Task.WhenAll(
                capture.WaitForCountAsync("bat-t0", expectedPerTarget, TimeSpan.FromSeconds(30), ct),
                capture.WaitForCountAsync("bat-t1", expectedPerTarget, TimeSpan.FromSeconds(30), ct),
                capture.WaitForCountAsync("bat-t2", expectedPerTarget, TimeSpan.FromSeconds(30), ct));

            bool qEnabled = await IsQueueEnabledAsync(testDb.ConnectionString, "q_dl_bat_src", ct);
            int deadlocks = logCapture.CountDeadlocks();
            int disabled = logCapture.CountEventId(ServiceBrokerLogEventIds.QueueDisabledDetected);
            TestContext.WriteLine(
                $"[DEADLOCK-BATCH-OK] t0={capture.GetItems("bat-t0").Count} t1={capture.GetItems("bat-t1").Count} t2={capture.GetItems("bat-t2").Count} " +
                $"q_enabled={qEnabled} deadlocks={deadlocks} disabled={disabled}");

            Assert.IsTrue(qEnabled, "q_dl_bat_src must stay enabled.");
            Assert.AreEqual(0, disabled);
            Assert.AreEqual(0, deadlocks, "Canonical ordering must eliminate AB-BA deadlocks.");

            foreach (string bucket in new[] { "bat-t0", "bat-t1", "bat-t2" })
            {
                IReadOnlyList<CapturedTargetItem> items = capture.GetItems(bucket);
                Assert.AreEqual(expectedPerTarget, items.Count, $"{bucket} must receive exactly {expectedPerTarget} messages.");
                Assert.AreEqual(expectedPerTarget, items.Select(static i => i.MessageId).Distinct().Count(), $"{bucket} must have zero duplicates.");

                // Verify strict monotonic ordering per (sourceKey, target) on PartitionKey "k".
                for (int s = 0; s < sourceKeys; s++)
                {
                    string prefix = $"s{s}-i";
                    int[] indices = items
                        .Where(i => i.Label.StartsWith(prefix, StringComparison.Ordinal))
                        .Select(static i => i.SourceIndex)
                        .ToArray();
                    Assert.AreEqual(messagesPerKey / 3, indices.Length, $"Expected {messagesPerKey / 3} items from s{s} on {bucket}.");
                    for (int j = 1; j < indices.Length; j++)
                    {
                        Assert.IsGreaterThan(indices[j - 1], indices[j], $"FIFO order violated on {bucket} for source s{s}: {indices[j - 1]} before {indices[j]}.");
                    }
                }
            }
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task TwoEndpoints_SendingToSameTargetsInOppositeOrder_AllDeliverOnceAndBothQueuesStayEnabled()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        using var logCapture = new LogCaptureProvider();
        await using DeadlockTestServerHost server = await DeadlockTestServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(50);
                opt.SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(500);
                opt.MaxTotalSqlReceiveWorkers = 24;
                opt.Endpoints.Add(new EndpointTopologyDefinition("dl-epa", EnableNativePoisonMessageHandling: true));
                opt.Endpoints.Add(new EndpointTopologyDefinition("dl-epb", EnableNativePoisonMessageHandling: true));
                opt.Endpoints.Add(new EndpointTopologyDefinition("dl-2e-t0"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("dl-2e-t1"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("dl-2e-t2"));
            },
            logCapture,
            ct);

        var capture = new DeliveryCapture();
        var barrier = new WorkerGate(expectedCount: 8);
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-dl-two-ep",
            capture,
            cfg =>
            {
                cfg.ReceiveEndpoint("dl-epa", ep =>
                {
                    ep.ConcurrencyLimit = 4;
                    ep.EnableNativePoisonMessageHandling = true;
                    ep.ConfigureConsumer<EndpointAForwardConsumer>();
                });
                cfg.ReceiveEndpoint("dl-epb", ep =>
                {
                    ep.ConcurrencyLimit = 4;
                    ep.EnableNativePoisonMessageHandling = true;
                    ep.ConfigureConsumer<EndpointBReverseConsumer>();
                });
                cfg.ReceiveEndpoint("dl-2e-t0", ep => ep.ConfigureConsumer<TwoEpT0Consumer>());
                cfg.ReceiveEndpoint("dl-2e-t1", ep => ep.ConfigureConsumer<TwoEpT1Consumer>());
                cfg.ReceiveEndpoint("dl-2e-t2", ep => ep.ConfigureConsumer<TwoEpT2Consumer>());
            },
            extraServices: services => services.AddSingleton(barrier));

        await clientHost.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
            IBus bus = clientHost.Services.GetRequiredService<IBus>();

            // Warm dialogs for PartitionKey "k".
            foreach (string target in new[] { "dl-2e-t0", "dl-2e-t1", "dl-2e-t2" })
            {
                ISendEndpoint endpoint = await bus.GetSendEndpointAsync(target, ct);
                await endpoint.SendAsync(new TargetPayload(-1, "warmup", "k"), ctx => ctx.PartitionKey = "k", ct);
            }

            await Task.WhenAll(
                capture.WaitForCountAsync("2e-t0", 1, TimeSpan.FromSeconds(10), ct),
                capture.WaitForCountAsync("2e-t1", 1, TimeSpan.FromSeconds(10), ct),
                capture.WaitForCountAsync("2e-t2", 1, TimeSpan.FromSeconds(10), ct));
            capture.Clear();

            ISendEndpoint epA = await bus.GetSendEndpointAsync("dl-epa", ct);
            ISendEndpoint epB = await bus.GetSendEndpointAsync("dl-epb", ct);
            for (int n = 0; n < 30; n++)
            {
                await epA.SendAsync(new TriggerWorkItem(n), ct);
                await epB.SendAsync(new TriggerWorkItem(n), ct);
            }

            await barrier.AllEnteredOrTimeoutAsync(TimeSpan.FromSeconds(10), ct);
            barrier.Release();

            await Task.WhenAll(
                capture.WaitForCountAsync("2e-t0", 60, TimeSpan.FromSeconds(25), ct),
                capture.WaitForCountAsync("2e-t1", 60, TimeSpan.FromSeconds(25), ct),
                capture.WaitForCountAsync("2e-t2", 60, TimeSpan.FromSeconds(25), ct));

            Assert.IsTrue(await IsQueueEnabledAsync(testDb.ConnectionString, "q_dl_epa", ct), "q_dl_epa must stay enabled.");
            Assert.IsTrue(await IsQueueEnabledAsync(testDb.ConnectionString, "q_dl_epb", ct), "q_dl_epb must stay enabled.");
            Assert.AreEqual(0, logCapture.CountEventId(ServiceBrokerLogEventIds.QueueDisabledDetected));
            Assert.AreEqual(0, logCapture.CountDeadlocks(), "Canonical ordering must eliminate AB-BA deadlocks.");

            foreach (string bucket in new[] { "2e-t0", "2e-t1", "2e-t2" })
            {
                IReadOnlyList<CapturedTargetItem> items = capture.GetItems(bucket);
                Assert.AreEqual(60, items.Count, $"{bucket} must receive exactly 60 messages.");
                Assert.AreEqual(60, items.Select(static i => i.MessageId).Distinct().Count(), $"{bucket} must have zero duplicates.");
            }

            TestContext.WriteLine($"[DEADLOCK-TWO-EP-OK] deadlocks={logCapture.CountDeadlocks()}");
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task EndpointQueue_InjectedTransientDeadlocksAcrossConcurrentWorkers_StaysEnabledAndDeliversAllOnce()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        using var logCapture = new LogCaptureProvider();
        ConcurrentDeadlockInjectingTransport? faultTransport = null;

        await using DeadlockTestServerHost server = await DeadlockTestServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(25);
                opt.SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(40);
                opt.MaxTotalSqlReceiveWorkers = 16;
                opt.Endpoints.Add(new EndpointTopologyDefinition("dl-inj-src", EnableNativePoisonMessageHandling: true));
                opt.Endpoints.Add(new EndpointTopologyDefinition("dl-inj-dst"));
            },
            logCapture,
            ct,
            configureServices: services =>
            {
                ServiceDescriptor existing = services.Single(static d => d.ServiceType == typeof(IServiceBrokerTransport));
                services.Remove(existing);
                services.AddSingleton<IServiceBrokerTransport>(sp =>
                {
                    var inner = (IServiceBrokerTransport)ActivatorUtilities.CreateInstance(sp, existing.ImplementationType!);
                    faultTransport = new ConcurrentDeadlockInjectingTransport(inner, maxInjectedDeadlocks: 60);
                    return faultTransport;
                });
            });

        var capture = new DeliveryCapture();
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-dl-injected",
            capture,
            cfg =>
            {
                cfg.ReceiveEndpoint("dl-inj-src", ep =>
                {
                    ep.ConcurrencyLimit = 4;
                    ep.EnableNativePoisonMessageHandling = true;
                    ep.ConfigureConsumer<SimpleForwardConsumer>();
                });
                cfg.ReceiveEndpoint("dl-inj-dst", ep => ep.ConfigureConsumer<InjectedDstCaptureConsumer>());
            });

        await clientHost.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
            IBus bus = clientHost.Services.GetRequiredService<IBus>();

            // Warm destination dialog so SEND goes straight through our wrapper without cold-slot setup noise.
            ISendEndpoint dst = await bus.GetSendEndpointAsync("dl-inj-dst", ct);
            await dst.SendAsync(new TargetPayload(-1, "warmup", "k"), ctx => ctx.PartitionKey = "k", ct);
            await capture.WaitForCountAsync("inj-dst", 1, TimeSpan.FromSeconds(10), ct);
            capture.Clear();

            Assert.IsNotNull(faultTransport);
            faultTransport.Arm();

            const int totalMessages = 12;
            ISendEndpoint src = await bus.GetSendEndpointAsync("dl-inj-src", ct);
            for (int n = 0; n < totalMessages; n++)
            {
                await src.SendAsync(new TriggerWorkItem(n), ct);
            }

            await capture.WaitForCountAsync("inj-dst", totalMessages, TimeSpan.FromSeconds(25), ct);

            // Also verify single-worker consecutive deadlocks (3 in a row < threshold 4) recover cleanly on attempt 4.
            Assert.IsTrue(await IsQueueEnabledAsync(testDb.ConnectionString, "q_dl_inj_src", ct), "q_dl_inj_src must stay enabled.");
            Assert.AreEqual(0, logCapture.CountEventId(ServiceBrokerLogEventIds.QueueDisabledDetected));

            IReadOnlyList<CapturedTargetItem> items = capture.GetItems("inj-dst");
            Assert.AreEqual(totalMessages, items.Count);
            Assert.AreEqual(totalMessages, items.Select(static i => i.SourceIndex).Distinct().Count());
            Assert.IsGreaterThan(0, faultTransport.InjectedCount, "Expected at least one injected 1205 deadlock.");

            TestContext.WriteLine($"[DEADLOCK-INJECTED-OK] injected_deadlocks={faultTransport.InjectedCount}");
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task BatchWithOneBadMessage_QuarantinesOnlyBadMessageAndDeliversGoodMessages()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        using var logCapture = new LogCaptureProvider();
        await using DeadlockTestServerHost server = await DeadlockTestServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(25);
                opt.SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(150);
                opt.Endpoints.Add(new EndpointTopologyDefinition("dl-bad-src", EnableNativePoisonMessageHandling: true));
                opt.Endpoints.Add(new EndpointTopologyDefinition("dl-bad-ok"));
            },
            logCapture,
            ct,
            configureServices: services =>
            {
                ServiceDescriptor existing = services.Single(static d => d.ServiceType == typeof(IServiceBrokerTransport));
                services.Remove(existing);
                services.AddSingleton<IServiceBrokerTransport>(sp =>
                {
                    var inner = (IServiceBrokerTransport)ActivatorUtilities.CreateInstance(sp, existing.ImplementationType!);
                    return new PayloadFailingTransportDecorator(inner, "bad-p2-2");
                });
            });

        var capture = new DeliveryCapture();
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-dl-bad-p2",
            capture,
            cfg =>
            {
                cfg.ReceiveEndpoint("dl-bad-src", ep =>
                {
                    ep.ConcurrencyLimit = 5;
                    ep.ReceiveBatchSize = 5;
                    ep.EnableNativePoisonMessageHandling = true;
                    ep.ConfigureConsumer<BatchOneBadPhase2Consumer>();
                });
                cfg.ReceiveEndpoint("dl-bad-ok", ep => ep.ConfigureConsumer<BadOkCaptureConsumer>());
            });

        await clientHost.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            ISendEndpoint src = await bus.GetSendEndpointAsync("dl-bad-src", ct);

            // Same PartitionKey puts all 5 messages into one ReceiveBatchSize=5 batch.
            for (int i = 0; i < 5; i++)
            {
                await src.SendAsync(new TriggerWorkItem(i), ctx => ctx.PartitionKey = "bad-p2-batch", ct);
            }

            await WaitForQueueCountAsync(testDb.ConnectionString, "q_dl_bad_src_dlq", expected: 1, TimeSpan.FromSeconds(20), ct);
            await capture.WaitForCountAsync("bad-ok", 4, TimeSpan.FromSeconds(20), ct);
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);

            long dlqCount = await CountQueueMessagesAsync(testDb.ConnectionString, "q_dl_bad_src_dlq", ct);
            long srcRemaining = await CountQueueMessagesAsync(testDb.ConnectionString, "q_dl_bad_src", ct);
            bool qEnabled = await IsQueueEnabledAsync(testDb.ConnectionString, "q_dl_bad_src", ct);
            TestContext.WriteLine($"[BATCH-BAD-P2] delivered={capture.GetItems("bad-ok").Count} dlq={dlqCount} src_remaining={srcRemaining} q_enabled={qEnabled}");

            Assert.IsTrue(qEnabled, "q_dl_bad_src must stay enabled.");
            Assert.AreEqual(0, logCapture.CountEventId(ServiceBrokerLogEventIds.QueueDisabledDetected));
            Assert.AreEqual(1L, dlqCount, "Exactly the 1 bad message must be quarantined to DLQ.");
            Assert.AreEqual(4, capture.GetItems("bad-ok").Count, "All 4 good messages must be delivered.");
            Assert.AreEqual(4, capture.GetItems("bad-ok").Select(static i => i.SourceIndex).Distinct().Count());
            Assert.IsFalse(capture.GetItems("bad-ok").Any(static i => i.SourceIndex == 2));
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task BatchWithOneFailingPhase1Operation_QuarantinesOnlyBadMessageAndDeliversGoodMessages()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        using var logCapture = new LogCaptureProvider();
        await using DeadlockTestServerHost server = await DeadlockTestServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(25);
                opt.SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(150);
                opt.Endpoints.Add(new EndpointTopologyDefinition("dl-p1-src", EnableNativePoisonMessageHandling: true));
                opt.Endpoints.Add(new EndpointTopologyDefinition("dl-p1-ok"));
            },
            logCapture,
            ct,
            configureServices: services =>
            {
                ServiceDescriptor existing = services.Single(static d => d.ServiceType == typeof(IScheduledMessageService));
                services.Remove(existing);
                services.AddSingleton<IScheduledMessageService>(sp =>
                {
                    var inner = (IScheduledMessageService)ActivatorUtilities.CreateInstance(sp, existing.ImplementationType!);
                    return new FailingScheduleDecorator(inner, "dl-p1-fail-target");
                });
            });

        var capture = new DeliveryCapture();
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-dl-bad-p1",
            capture,
            cfg =>
            {
                cfg.ReceiveEndpoint("dl-p1-src", ep =>
                {
                    ep.ConcurrencyLimit = 5;
                    ep.ReceiveBatchSize = 5;
                    ep.EnableNativePoisonMessageHandling = true;
                    ep.ConfigureConsumer<BatchOneBadPhase1Consumer>();
                });
                cfg.ReceiveEndpoint("dl-p1-ok", ep => ep.ConfigureConsumer<BadP1OkCaptureConsumer>());
            });

        await clientHost.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            ISendEndpoint src = await bus.GetSendEndpointAsync("dl-p1-src", ct);

            for (int i = 0; i < 5; i++)
            {
                await src.SendAsync(new TriggerWorkItem(i), ctx => ctx.PartitionKey = "bad-p1-batch", ct);
            }

            await WaitForQueueCountAsync(testDb.ConnectionString, "q_dl_p1_src_dlq", expected: 1, TimeSpan.FromSeconds(20), ct);
            await capture.WaitForCountAsync("bad-p1-ok", 4, TimeSpan.FromSeconds(20), ct);
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);

            long dlqCount = await CountQueueMessagesAsync(testDb.ConnectionString, "q_dl_p1_src_dlq", ct);
            long srcRemaining = await CountQueueMessagesAsync(testDb.ConnectionString, "q_dl_p1_src", ct);
            bool qEnabled = await IsQueueEnabledAsync(testDb.ConnectionString, "q_dl_p1_src", ct);
            TestContext.WriteLine($"[BATCH-BAD-P1] delivered={capture.GetItems("bad-p1-ok").Count} dlq={dlqCount} src_remaining={srcRemaining} q_enabled={qEnabled}");

            Assert.IsTrue(qEnabled, "q_dl_p1_src must stay enabled.");
            Assert.AreEqual(0, logCapture.CountEventId(ServiceBrokerLogEventIds.QueueDisabledDetected));
            Assert.AreEqual(1L, dlqCount, "Exactly the 1 bad Phase 1 message must be quarantined to DLQ.");
            Assert.AreEqual(4, capture.GetItems("bad-p1-ok").Count, "All 4 good messages must be delivered.");
            Assert.AreEqual(4, capture.GetItems("bad-p1-ok").Select(static i => i.SourceIndex).Distinct().Count());
            Assert.IsFalse(capture.GetItems("bad-p1-ok").Any(static i => i.SourceIndex == 2));
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task PublishBatch_MultipleEventsToMultipleSubscribers_UsesNativeMulticastSend()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        using var logCapture = new LogCaptureProvider();
        CountingSendTransportDecorator? sendCounter = null;
        await using DeadlockTestServerHost server = await DeadlockTestServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.MaxTotalSqlReceiveWorkers = 24;
                for (int s = 0; s < 5; s++)
                {
                    opt.Endpoints.Add(new EndpointTopologyDefinition($"dl-mc-sub{s}"));
                }
            },
            logCapture,
            ct,
            configureServices: services =>
            {
                ServiceDescriptor existing = services.Single(static d => d.ServiceType == typeof(IServiceBrokerTransport));
                services.Remove(existing);
                services.AddSingleton<IServiceBrokerTransport>(sp =>
                {
                    var inner = (IServiceBrokerTransport)ActivatorUtilities.CreateInstance(sp, existing.ImplementationType!);
                    sendCounter = new CountingSendTransportDecorator(inner);
                    return sendCounter;
                });
            });

        var capture = new DeliveryCapture();
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-dl-mc-batch",
            capture,
            cfg =>
            {
                cfg.ReceiveEndpoint("dl-mc-sub0", ep => ep.ConfigureConsumer<McSub0Consumer>());
                cfg.ReceiveEndpoint("dl-mc-sub1", ep => ep.ConfigureConsumer<McSub1Consumer>());
                cfg.ReceiveEndpoint("dl-mc-sub2", ep => ep.ConfigureConsumer<McSub2Consumer>());
                cfg.ReceiveEndpoint("dl-mc-sub3", ep => ep.ConfigureConsumer<McSub3Consumer>());
                cfg.ReceiveEndpoint("dl-mc-sub4", ep => ep.ConfigureConsumer<McSub4Consumer>());
            });

        await clientHost.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            MulticastPublishEndpoint multicast = server.Services.GetRequiredService<MulticastPublishEndpoint>();

            // Warm dialogs with 1 publish for PartitionKey "k" and 1 unordered.
            await bus.PublishAsync(new MulticastBatchEvent(-1, "warmup-pk"), ctx => ctx.PartitionKey = "k", ct);
            await bus.PublishAsync(new MulticastBatchEvent(-2, "warmup-un"), ct);
            await Task.WhenAll(Enumerable.Range(0, 5).Select(s =>
                capture.WaitForCountAsync($"mc-sub{s}", 2, TimeSpan.FromSeconds(10), ct)));
            capture.Clear();

            const int batchSize = 20;
            Assert.IsNotNull(sendCounter);
            sendCounter.Reset();
            long multicastBefore = multicast.MulticastSqlSendCount;

            MulticastBatchEvent[] unorderedBatch = Enumerable.Range(0, batchSize)
                .Select(static i => new MulticastBatchEvent(i, "unordered"))
                .ToArray();
            var swUnordered = Stopwatch.StartNew();
            await bus.PublishBatchAsync(unorderedBatch, cancellationToken: ct);
            swUnordered.Stop();

            MulticastBatchEvent[] partitionedBatch = Enumerable.Range(batchSize, batchSize)
                .Select(static i => new MulticastBatchEvent(i, "partitioned"))
                .ToArray();
            var swPartitioned = Stopwatch.StartNew();
            await bus.PublishBatchAsync(partitionedBatch, ctx => ctx.PartitionKey = "k", ct);
            swPartitioned.Stop();

            int actualMulticastCalls = sendCounter.MulticastSendCalls;
            int actualSingleCalls = sendCounter.SingleSendCalls;
            long multicastDelta = multicast.MulticastSqlSendCount - multicastBefore;
            int totalExpected = batchSize * 2;
            await Task.WhenAll(Enumerable.Range(0, 5).Select(s =>
                capture.WaitForCountAsync($"mc-sub{s}", totalExpected, TimeSpan.FromSeconds(25), ct)));

            TestContext.WriteLine(
                $"[PUBLISH-BATCH-BENCH] events={totalExpected} subscribers=5 sql_multicast_calls={actualMulticastCalls} sql_single_calls={actualSingleCalls} " +
                $"logical_counter_delta={multicastDelta} unordered_ms={swUnordered.Elapsed.TotalMilliseconds:F1} partitioned_ms={swPartitioned.Elapsed.TotalMilliseconds:F1}");

            Assert.AreEqual(totalExpected, actualMulticastCalls, "Each 5-subscriber event in PublishBatchAsync must issue 1 real SQL SendMulticastAsync call.");
            Assert.AreEqual(0, actualSingleCalls, "PublishBatchAsync must not flatten 5-subscriber events into individual SendAsync calls.");
            Assert.AreEqual(totalExpected, multicastDelta, "MulticastSqlSendCount must equal the number of events.");

            for (int s = 0; s < 5; s++)
            {
                IReadOnlyList<CapturedTargetItem> items = capture.GetItems($"mc-sub{s}");
                Assert.AreEqual(totalExpected, items.Count);
                Assert.AreEqual(totalExpected, items.Select(static i => i.MessageId).Distinct().Count());
                int[] partOrder = items.Where(static i => i.Label == "partitioned").Select(static i => i.SourceIndex).ToArray();
                CollectionAssert.AreEqual(Enumerable.Range(batchSize, batchSize).ToArray(), partOrder, $"Partitioned order mismatch on mc-sub{s}.");
            }
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task DeadLetterReplay_AgainstRunningConsumers_AllDeliverOnceAndDlqStaysEnabled()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        using var logCapture = new LogCaptureProvider();
        await using DeadlockTestServerHost server = await DeadlockTestServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(25);
                opt.SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(150);
                opt.MaxTotalSqlReceiveWorkers = 24;
                opt.Endpoints.Add(new EndpointTopologyDefinition("dl-p0"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("dl-feeder"));
            },
            logCapture,
            ct);

        const int dlqCount = 240;
        const int feederCount = 300;
        const int keysCount = 8;

        // Seed 240 dead letters directly into [sb].[q_dl_p0_dlq] across 8 partition keys.
        ITopologyStateProvider topoProvider = server.Services.GetRequiredService<ITopologyStateProvider>();
        await topoProvider.InitializeAsync(ct);
        DeadLetterRouter dlqRouter = server.Services.GetRequiredService<DeadLetterRouter>();
        IBrokerTransactionFactory txFactory = server.Services.GetRequiredService<IBrokerTransactionFactory>();
        var serializer = new SystemTextJsonMessageSerializer();
        var registry = new MessageTypeRegistry();
        EndpointTopologyModel p0Model = topoProvider.CurrentModel.Endpoints.Single(static e => e.EndpointName == "dl-p0");

        await txFactory.ExecuteAutonomousAsync(async (tx, txCt) =>
        {
            for (int i = 0; i < dlqCount; i++)
            {
                string pk = $"pk-{i % keysCount}";
                MessageEnvelope env = serializer.CreateEnvelope(new TargetPayload(i, $"dlq-{i}", pk), registry, "seed")
                    with
                {
                    DestinationService = p0Model.ServiceUri,
                    Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
                    {
                        [ServiceBrokerHeaders.PartitionKey] = pk,
                    },
                };
                byte[] envBytes = serializer.SerializeEnvelope(env).ToArray();
                var raw = new ReceivedBrokerMessage(Guid.NewGuid(), Guid.NewGuid(), i + 1, topoProvider.CurrentModel.EnvelopeMessageTypeUri, envBytes, p0Model.ServiceUri, topoProvider.CurrentModel.MessagingContractUri, i + 1);
                await dlqRouter.SendToDeadLetterAsync(
                    topoProvider.CurrentModel,
                    p0Model,
                    tx,
                    raw,
                    env,
                    DeadLetterReason.RetryExhausted,
                    new FaultMetadata(typeof(InvalidOperationException).FullName!, "seeded dlq", null, 1, 0, "seed"),
                    txCt).ConfigureAwait(false);
            }
        }, ct);

        Assert.AreEqual(dlqCount, await CountQueueMessagesAsync(testDb.ConnectionString, "q_dl_p0_dlq", ct));

        var capture = new DeliveryCapture();
        var feederGate = new WorkerGate(expectedCount: 8);
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-dl-replay",
            capture,
            cfg =>
            {
                cfg.ReceiveEndpoint("dl-p0", ep =>
                {
                    ep.ConcurrencyLimit = 8;
                    ep.ConfigureConsumer<ReplayTargetP0Consumer>();
                });
                cfg.ReceiveEndpoint("dl-feeder", ep =>
                {
                    ep.ConcurrencyLimit = 8;
                    ep.ConfigureConsumer<ReplayFeederConsumer>();
                });
            },
            extraServices: services => services.AddSingleton(feederGate));

        await clientHost.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            DeadLetterManagementService dlqMgmt = server.Services.GetRequiredService<DeadLetterManagementService>();

            ISendEndpoint feeder = await bus.GetSendEndpointAsync("dl-feeder", ct);
            for (int i = 0; i < feederCount; i++)
            {
                await feeder.SendAsync(new TriggerWorkItem(i), ct);
            }

            await feederGate.AllEnteredOrTimeoutAsync(TimeSpan.FromSeconds(10), ct);
            feederGate.Release();

            // Run ReplayDeadLettersAsync(MaxCount = 20) in a tight loop with ZERO pause against running consumers.
            int totalReplayed = 0;
            int replayCalls = 0;
            int failedReplayCalls = 0;
            while (totalReplayed < dlqCount && replayCalls < 40)
            {
                replayCalls++;
                try
                {
                    DeadLetterReplayResponse resp = await dlqMgmt.ReplayDeadLettersAsync(
                        "dl-p0",
                        new DeadLetterReplayRequest(MaxCount: 20),
                        ct);
                    totalReplayed += resp.ReplayedCount;
                    if (resp.ReplayedCount == 0 && await CountQueueMessagesAsync(testDb.ConnectionString, "q_dl_p0_dlq", ct) == 0)
                    {
                        break;
                    }
                }
                catch (Exception ex) when (SqlTransientErrorDetector.IsDeadlock(ex) || SqlTransientErrorDetector.IsQueueDisabled(ex))
                {
                    failedReplayCalls++;
                    if (SqlTransientErrorDetector.IsQueueDisabled(ex))
                    {
                        break;
                    }
                }
            }

            int expectedTotal = dlqCount + (feederCount * keysCount);
            await capture.WaitForCountAsync("dl-p0", expectedTotal, TimeSpan.FromSeconds(45), ct);

            bool dlqEnabled = await IsQueueEnabledAsync(testDb.ConnectionString, "q_dl_p0_dlq", ct);
            bool feederEnabled = await IsQueueEnabledAsync(testDb.ConnectionString, "q_dl_feeder", ct);
            long dlqRemaining = await CountQueueMessagesAsync(testDb.ConnectionString, "q_dl_p0_dlq", ct);
            TestContext.WriteLine(
                $"[DLQ-REPLAY-OK] replayed={totalReplayed}/{dlqCount} calls={replayCalls} failed_calls={failedReplayCalls} " +
                $"dlq_enabled={dlqEnabled} feeder_enabled={feederEnabled} dlq_remaining={dlqRemaining} delivered={capture.GetItems("dl-p0").Count}");

            Assert.IsTrue(dlqEnabled, "q_dl_p0_dlq must stay enabled.");
            Assert.IsTrue(feederEnabled, "q_dl_feeder must stay enabled.");
            Assert.AreEqual(0, failedReplayCalls, "ReplayDeadLettersAsync must not fail with deadlock or queue-disabled errors.");
            Assert.AreEqual(dlqCount, totalReplayed, "All 240 dead letters must be replayed.");
            Assert.AreEqual(0L, dlqRemaining, "q_dl_p0_dlq must be empty after replay.");
            Assert.AreEqual(expectedTotal, capture.GetItems("dl-p0").Count);
            Assert.AreEqual(expectedTotal, capture.GetItems("dl-p0").Select(static i => i.MessageId).Distinct().Count());
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task ConcurrentPublishAndSend_TenTargetsNonTargetOrderDialogs_NoDeadlocksAndAllDeliverOnce()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        var connBuilder = new SqlConnectionStringBuilder(testDb.ConnectionString)
        {
            MaxPoolSize = 100,
            Pooling = true,
        };
        using var logCapture = new LogCaptureProvider();
        await using DeadlockTestServerHost server = await DeadlockTestServerHost.StartAsync(
            connBuilder.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(25);
                opt.SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(250);
                opt.MaxTotalSqlReceiveWorkers = 32;
                opt.Endpoints.Add(new EndpointTopologyDefinition("dl-f1-src", EnableNativePoisonMessageHandling: true));
                for (int i = 0; i < 10; i++)
                {
                    opt.Endpoints.Add(new EndpointTopologyDefinition($"dl-f1-p{i}"));
                }
            },
            logCapture,
            ct);

        var capture = new DeliveryCapture();
        var gate = new WorkerGate(expectedCount: 8);
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-dl-f1-ten",
            capture,
            cfg =>
            {
                cfg.ReceiveEndpoint("dl-f1-src", ep =>
                {
                    ep.ConcurrencyLimit = 8;
                    ep.ReceiveBatchSize = 1;
                    ep.EnableNativePoisonMessageHandling = true;
                    ep.ConfigureConsumer<TenTargetPublishOrSendConsumer>();
                });
                cfg.ReceiveEndpoint("dl-f1-p0", ep => { ep.ConfigureConsumer<F1P0EventConsumer>(); ep.ConfigureConsumer<F1P0CmdConsumer>(); });
                cfg.ReceiveEndpoint("dl-f1-p1", ep => { ep.ConfigureConsumer<F1P1EventConsumer>(); ep.ConfigureConsumer<F1P1CmdConsumer>(); });
                cfg.ReceiveEndpoint("dl-f1-p2", ep => { ep.ConfigureConsumer<F1P2EventConsumer>(); ep.ConfigureConsumer<F1P2CmdConsumer>(); });
                cfg.ReceiveEndpoint("dl-f1-p3", ep => { ep.ConfigureConsumer<F1P3EventConsumer>(); ep.ConfigureConsumer<F1P3CmdConsumer>(); });
                cfg.ReceiveEndpoint("dl-f1-p4", ep => { ep.ConfigureConsumer<F1P4EventConsumer>(); ep.ConfigureConsumer<F1P4CmdConsumer>(); });
                cfg.ReceiveEndpoint("dl-f1-p5", ep => { ep.ConfigureConsumer<F1P5EventConsumer>(); ep.ConfigureConsumer<F1P5CmdConsumer>(); });
                cfg.ReceiveEndpoint("dl-f1-p6", ep => { ep.ConfigureConsumer<F1P6EventConsumer>(); ep.ConfigureConsumer<F1P6CmdConsumer>(); });
                cfg.ReceiveEndpoint("dl-f1-p7", ep => { ep.ConfigureConsumer<F1P7EventConsumer>(); ep.ConfigureConsumer<F1P7CmdConsumer>(); });
                cfg.ReceiveEndpoint("dl-f1-p8", ep => { ep.ConfigureConsumer<F1P8EventConsumer>(); ep.ConfigureConsumer<F1P8CmdConsumer>(); });
                cfg.ReceiveEndpoint("dl-f1-p9", ep => { ep.ConfigureConsumer<F1P9EventConsumer>(); ep.ConfigureConsumer<F1P9CmdConsumer>(); });
            },
            extraServices: services => services.AddSingleton(gate));

        await clientHost.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
            IBus bus = clientHost.Services.GetRequiredService<IBus>();

            // Warm up with 40 unordered publishes so pooled dialogs are NOT created in target URI order.
            for (int w = 0; w < 40; w++)
            {
                await bus.PublishAsync(new TenTargetEvent(-1 - w, "warmup"), ct);
            }

            await Task.WhenAll(Enumerable.Range(0, 10).Select(i =>
                capture.WaitForCountAsync($"f1-p{i}", 40, TimeSpan.FromSeconds(15), ct)));
            capture.Clear();

            const int totalMessages = 600;
            ISendEndpoint src = await bus.GetSendEndpointAsync("dl-f1-src", ct);
            for (int n = 0; n < totalMessages; n++)
            {
                await src.SendAsync(new TriggerWorkItem(n), ct);
            }

            await gate.AllEnteredOrTimeoutAsync(TimeSpan.FromSeconds(10), ct);
            gate.Release();

            await Task.WhenAll(Enumerable.Range(0, 10).Select(i =>
                capture.WaitForCountAsync($"f1-p{i}", totalMessages, TimeSpan.FromSeconds(60), ct)));

            bool srcEnabled = await IsQueueEnabledAsync(testDb.ConnectionString, "q_dl_f1_src", ct);
            int deadlocks = logCapture.CountDeadlocks();
            int totalDelivered = Enumerable.Range(0, 10).Sum(i => capture.GetItems($"f1-p{i}").Count);
            TestContext.WriteLine($"[F1-TEN-TARGETS] delivered={totalDelivered}/{totalMessages * 10} deadlocks={deadlocks} src_enabled={srcEnabled}");

            Assert.IsTrue(srcEnabled, "q_dl_f1_src must stay enabled.");
            Assert.AreEqual(0, logCapture.CountEventId(ServiceBrokerLogEventIds.QueueDisabledDetected));
            Assert.AreEqual(0, deadlocks, "Pre-locking in ascending SqlGuid order must eliminate publish/send AB-BA deadlocks.");
            for (int i = 0; i < 10; i++)
            {
                IReadOnlyList<CapturedTargetItem> items = capture.GetItems($"f1-p{i}");
                Assert.AreEqual(totalMessages, items.Count, $"f1-p{i} must receive {totalMessages} messages.");
                Assert.AreEqual(totalMessages, items.Select(static x => x.MessageId).Distinct().Count(), $"f1-p{i} must have zero duplicates.");
            }
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task PublishBatchAsync_DifferentPartitionKeyPerEvent_UsesNativeMulticastSendPerEvent()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        using var logCapture = new LogCaptureProvider();
        CountingSendTransportDecorator? sendCounter = null;
        await using DeadlockTestServerHost server = await DeadlockTestServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.MaxTotalSqlReceiveWorkers = 24;
                for (int s = 0; s < 10; s++)
                {
                    opt.Endpoints.Add(new EndpointTopologyDefinition($"dl-mck-sub{s}"));
                }
            },
            logCapture,
            ct,
            configureServices: services =>
            {
                ServiceDescriptor existing = services.Single(static d => d.ServiceType == typeof(IServiceBrokerTransport));
                services.Remove(existing);
                services.AddSingleton<IServiceBrokerTransport>(sp =>
                {
                    var inner = (IServiceBrokerTransport)ActivatorUtilities.CreateInstance(sp, existing.ImplementationType!);
                    sendCounter = new CountingSendTransportDecorator(inner);
                    return sendCounter;
                });
            });

        var capture = new DeliveryCapture();
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-dl-mc-diffpk",
            capture,
            cfg =>
            {
                cfg.ReceiveEndpoint("dl-mck-sub0", ep => ep.ConfigureConsumer<MckSub0Consumer>());
                cfg.ReceiveEndpoint("dl-mck-sub1", ep => ep.ConfigureConsumer<MckSub1Consumer>());
                cfg.ReceiveEndpoint("dl-mck-sub2", ep => ep.ConfigureConsumer<MckSub2Consumer>());
                cfg.ReceiveEndpoint("dl-mck-sub3", ep => ep.ConfigureConsumer<MckSub3Consumer>());
                cfg.ReceiveEndpoint("dl-mck-sub4", ep => ep.ConfigureConsumer<MckSub4Consumer>());
                cfg.ReceiveEndpoint("dl-mck-sub5", ep => ep.ConfigureConsumer<MckSub5Consumer>());
                cfg.ReceiveEndpoint("dl-mck-sub6", ep => ep.ConfigureConsumer<MckSub6Consumer>());
                cfg.ReceiveEndpoint("dl-mck-sub7", ep => ep.ConfigureConsumer<MckSub7Consumer>());
                cfg.ReceiveEndpoint("dl-mck-sub8", ep => ep.ConfigureConsumer<MckSub8Consumer>());
                cfg.ReceiveEndpoint("dl-mck-sub9", ep => ep.ConfigureConsumer<MckSub9Consumer>());
            });

        await clientHost.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            MulticastPublishEndpoint multicast = server.Services.GetRequiredService<MulticastPublishEndpoint>();

            // Warm up all partition slots across all 10 subscribers.
            for (int w = 0; w < 100; w++)
            {
                int idx = w;
                await bus.PublishAsync(new LargeMulticastEvent(-1 - idx, "warm"), ctx => ctx.PartitionKey = $"pk-{idx}", ct);
            }

            await Task.WhenAll(Enumerable.Range(0, 10).Select(s =>
                capture.WaitForCountAsync($"mck-sub{s}", 100, TimeSpan.FromSeconds(25), ct)));
            capture.Clear();

            const int eventCount = 100;
            const int sampleCount = 3;
            string payload2Kb = new('A', 2_048);
            LargeMulticastEvent[] events = Enumerable.Range(0, eventCount)
                .Select(i => new LargeMulticastEvent(i, payload2Kb))
                .ToArray();
            Assert.IsNotNull(sendCounter);

            double[] sampleMs = new double[sampleCount];
            for (int sample = 0; sample < sampleCount; sample++)
            {
                sendCounter.Reset();
                long multicastBefore = multicast.MulticastSqlSendCount;

                var sw = Stopwatch.StartNew();
                await bus.PublishBatchAsync(
                    events,
                    static ctx => ctx.PartitionKey = $"pk-{ctx.Message.Index}",
                    ct);
                sw.Stop();
                sampleMs[sample] = sw.Elapsed.TotalMilliseconds;

                Assert.AreEqual(eventCount, sendCounter.MulticastSendCalls, $"Sample {sample + 1}: each 10-subscriber event with a distinct PartitionKey must execute 1 native SQL multicast SEND.");
                Assert.AreEqual(0, sendCounter.SingleSendCalls, $"Sample {sample + 1}: distinct-key PublishBatchAsync must not flatten into individual SendAsync calls.");
                Assert.AreEqual(eventCount, multicast.MulticastSqlSendCount - multicastBefore, $"Sample {sample + 1}: MulticastSqlSendCount must equal the number of events.");
            }

            double[] sortedMs = [.. sampleMs];
            Array.Sort(sortedMs);
            int expectedTotal = eventCount * sampleCount;
            await Task.WhenAll(Enumerable.Range(0, 10).Select(s =>
                capture.WaitForCountAsync($"mck-sub{s}", expectedTotal, TimeSpan.FromSeconds(45), ct)));

            TestContext.WriteLine(
                $"[PUBLISH-BATCH-DIFFPK-BENCH] events={eventCount} subscribers=10 payload_bytes=2048 " +
                $"sql_multicast_calls={eventCount} sql_single_calls=0 " +
                $"samples_ms=[{string.Join(", ", sampleMs.Select(static ms => ms.ToString("F1", CultureInfo.InvariantCulture)))}] " +
                $"median_ms={sortedMs[sampleCount / 2]:F1}");

            for (int s = 0; s < 10; s++)
            {
                IReadOnlyList<CapturedTargetItem> items = capture.GetItems($"mck-sub{s}");
                Assert.AreEqual(expectedTotal, items.Count);
                Assert.AreEqual(expectedTotal, items.Select(static i => i.MessageId).Distinct().Count());
            }
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task BatchReceive_TwoBadMessagesInSameBatch_QuarantinesBothDeliversHealthyAndKeepsQueueEnabled()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        using var logCapture = new LogCaptureProvider();
        await using DeadlockTestServerHost server = await DeadlockTestServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(25);
                opt.SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(150);
                opt.MaxMessageSizeBytes = 200_000;
                opt.Endpoints.Add(new EndpointTopologyDefinition("dl-2bad-src", EnableNativePoisonMessageHandling: true));
                opt.Endpoints.Add(new EndpointTopologyDefinition("dl-2bad-t0"));
            },
            logCapture,
            ct);

        var capture = new DeliveryCapture();
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-dl-2bad",
            capture,
            cfg =>
            {
                cfg.ReceiveEndpoint("dl-2bad-src", ep =>
                {
                    ep.ConcurrencyLimit = 5;
                    ep.ReceiveBatchSize = 5;
                    ep.EnableNativePoisonMessageHandling = true;
                    ep.ConfigureConsumer<BatchTwoBadConsumer>();
                });
                cfg.ReceiveEndpoint("dl-2bad-t0", ep => ep.ConfigureConsumer<TwoBadT0Consumer>());
            });

        await clientHost.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            ISendEndpoint src = await bus.GetSendEndpointAsync("dl-2bad-src", ct);

            // Same source partition key puts all 5 messages into one ReceiveBatchSize=5 batch.
            // Messages 3 and 4 trigger oversized 300,000-char downstream sends (> 200,000 MaxMessageSizeBytes).
            for (int i = 0; i < 5; i++)
            {
                bool isBad = i >= 3;
                await src.SendAsync(new TwoBadWorkItem(i, isBad), ctx => ctx.PartitionKey = "same-pk", ct);
            }

            await WaitForQueueCountAsync(testDb.ConnectionString, "q_dl_2bad_src_dlq", expected: 2, TimeSpan.FromSeconds(25), ct);
            await capture.WaitForCountAsync("2bad-t0", 3, TimeSpan.FromSeconds(25), ct);
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);

            long dlqCount = await CountQueueMessagesAsync(testDb.ConnectionString, "q_dl_2bad_src_dlq", ct);
            long srcRemaining = await CountQueueMessagesAsync(testDb.ConnectionString, "q_dl_2bad_src", ct);
            bool qEnabled = await IsQueueEnabledAsync(testDb.ConnectionString, "q_dl_2bad_src", ct);
            TestContext.WriteLine($"[BATCH-2BAD] delivered={capture.GetItems("2bad-t0").Count} dlq={dlqCount} src_remaining={srcRemaining} q_enabled={qEnabled}");

            Assert.IsTrue(qEnabled, "q_dl_2bad_src must stay enabled when a batch contains two bad messages.");
            Assert.AreEqual(0, logCapture.CountEventId(ServiceBrokerLogEventIds.QueueDisabledDetected));
            Assert.AreEqual(2L, dlqCount, "Both bad messages must be quarantined to DLQ.");
            Assert.AreEqual(0L, srcRemaining, "No messages should remain stuck in q_dl_2bad_src.");
            Assert.AreEqual(3, capture.GetItems("2bad-t0").Count, "All 3 healthy messages must be delivered.");
            CollectionAssert.AreEquivalent(
                ExpectedTwoBadHealthyIndices,
                capture.GetItems("2bad-t0").Select(static i => i.SourceIndex).ToArray());
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task PublishExceedingMaxMulticastBatchSize_MixedWithSends_NoDeadlocksAndOneMulticastPerChunk()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        using var logCapture = new LogCaptureProvider();
        CountingSendTransportDecorator? sendCounter = null;
        await using DeadlockTestServerHost server = await DeadlockTestServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.MaxMulticastBatchSize = 4;
                opt.MaxTotalSqlReceiveWorkers = 32;
                opt.Endpoints.Add(new EndpointTopologyDefinition("dl-chk-src", EnableNativePoisonMessageHandling: true));
                for (int i = 0; i < 10; i++)
                {
                    opt.Endpoints.Add(new EndpointTopologyDefinition($"dl-chk-c{i}"));
                }
            },
            logCapture,
            ct,
            configureServices: services =>
            {
                ServiceDescriptor existing = services.Single(static d => d.ServiceType == typeof(IServiceBrokerTransport));
                services.Remove(existing);
                services.AddSingleton<IServiceBrokerTransport>(sp =>
                {
                    var inner = (IServiceBrokerTransport)ActivatorUtilities.CreateInstance(sp, existing.ImplementationType!);
                    sendCounter = new CountingSendTransportDecorator(inner);
                    return sendCounter;
                });
            });

        var capture = new DeliveryCapture();
        var gate = new WorkerGate(expectedCount: 8);
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-dl-chunked",
            capture,
            cfg =>
            {
                cfg.ReceiveEndpoint("dl-chk-src", ep =>
                {
                    ep.ConcurrencyLimit = 8;
                    ep.ReceiveBatchSize = 1;
                    ep.EnableNativePoisonMessageHandling = true;
                    ep.ConfigureConsumer<ChunkedPublishOrSendConsumer>();
                });
                cfg.ReceiveEndpoint("dl-chk-c0", ep => { ep.ConfigureConsumer<ChkC0EventConsumer>(); ep.ConfigureConsumer<ChkC0CmdConsumer>(); });
                cfg.ReceiveEndpoint("dl-chk-c1", ep => { ep.ConfigureConsumer<ChkC1EventConsumer>(); ep.ConfigureConsumer<ChkC1CmdConsumer>(); });
                cfg.ReceiveEndpoint("dl-chk-c2", ep => { ep.ConfigureConsumer<ChkC2EventConsumer>(); ep.ConfigureConsumer<ChkC2CmdConsumer>(); });
                cfg.ReceiveEndpoint("dl-chk-c3", ep => { ep.ConfigureConsumer<ChkC3EventConsumer>(); ep.ConfigureConsumer<ChkC3CmdConsumer>(); });
                cfg.ReceiveEndpoint("dl-chk-c4", ep => { ep.ConfigureConsumer<ChkC4EventConsumer>(); ep.ConfigureConsumer<ChkC4CmdConsumer>(); });
                cfg.ReceiveEndpoint("dl-chk-c5", ep => { ep.ConfigureConsumer<ChkC5EventConsumer>(); ep.ConfigureConsumer<ChkC5CmdConsumer>(); });
                cfg.ReceiveEndpoint("dl-chk-c6", ep => { ep.ConfigureConsumer<ChkC6EventConsumer>(); ep.ConfigureConsumer<ChkC6CmdConsumer>(); });
                cfg.ReceiveEndpoint("dl-chk-c7", ep => { ep.ConfigureConsumer<ChkC7EventConsumer>(); ep.ConfigureConsumer<ChkC7CmdConsumer>(); });
                cfg.ReceiveEndpoint("dl-chk-c8", ep => { ep.ConfigureConsumer<ChkC8EventConsumer>(); ep.ConfigureConsumer<ChkC8CmdConsumer>(); });
                cfg.ReceiveEndpoint("dl-chk-c9", ep => { ep.ConfigureConsumer<ChkC9EventConsumer>(); ep.ConfigureConsumer<ChkC9CmdConsumer>(); });
            },
            extraServices: services => services.AddSingleton(gate));

        await clientHost.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
            IBus bus = clientHost.Services.GetRequiredService<IBus>();

            // Warm up with out-of-order sends so dialog handles are NOT in target URI order.
            for (int w = 9; w >= 0; w--)
            {
                ISendEndpoint ep = await bus.GetSendEndpointAsync($"dl-chk-c{w}", ct);
                await ep.SendAsync(new TargetPayload(-1, $"warm-{w}", "k"), ctx => ctx.PartitionKey = "k", ct);
            }

            await Task.WhenAll(Enumerable.Range(0, 10).Select(i =>
                capture.WaitForCountAsync($"chk-c{i}", 1, TimeSpan.FromSeconds(15), ct)));
            capture.Clear();

            Assert.IsNotNull(sendCounter);
            sendCounter.Reset();

            const int totalMessages = 80;
            ISendEndpoint src = await bus.GetSendEndpointAsync("dl-chk-src", ct);
            for (int n = 0; n < totalMessages; n++)
            {
                await src.SendAsync(new TriggerWorkItem(n), ct);
            }

            await gate.AllEnteredOrTimeoutAsync(TimeSpan.FromSeconds(10), ct);
            gate.Release();

            await Task.WhenAll(Enumerable.Range(0, 10).Select(i =>
                capture.WaitForCountAsync($"chk-c{i}", totalMessages, TimeSpan.FromSeconds(45), ct)));

            bool srcEnabled = await IsQueueEnabledAsync(testDb.ConnectionString, "q_dl_chk_src", ct);
            int deadlocks = logCapture.CountDeadlocks();
            int expectedPublishes = totalMessages / 2;
            int expectedMulticastChunks = expectedPublishes * 3; // 10 subscribers / MaxMulticastBatchSize(4) = 3 chunks (4+4+2).
            TestContext.WriteLine(
                $"[CHUNKED-MC-OK] deadlocks={deadlocks} src_enabled={srcEnabled} multicast_calls={sendCounter.MulticastSendCalls} " +
                $"expected_multicast_chunks={expectedMulticastChunks} single_calls={sendCounter.SingleSendCalls}");

            Assert.IsTrue(srcEnabled, "q_dl_chk_src must stay enabled.");
            Assert.AreEqual(0, deadlocks, "Pre-locking across all multicast chunks must eliminate AB-BA deadlocks.");
            Assert.AreEqual(expectedMulticastChunks, sendCounter.MulticastSendCalls, "Each 10-subscriber publish with chunk size 4 must issue 3 multicast SENDs.");
            for (int i = 0; i < 10; i++)
            {
                IReadOnlyList<CapturedTargetItem> items = capture.GetItems($"chk-c{i}");
                Assert.AreEqual(totalMessages, items.Count);
                Assert.AreEqual(totalMessages, items.Select(static x => x.MessageId).Distinct().Count());
            }
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task SqlServiceBrokerTransport_LockConversationsAsync_DoesNotMutateDialogGroupStateOrSendSequence()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        await using DeadlockTestServerHost server = await DeadlockTestServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.Endpoints.Add(new EndpointTopologyDefinition("dl-lock-a"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("dl-lock-b"));
            },
            new LogCaptureProvider(),
            ct);

        ITopologyStateProvider topoProvider = server.Services.GetRequiredService<ITopologyStateProvider>();
        await topoProvider.InitializeAsync(ct);
        ITopologyModel model = topoProvider.CurrentModel;
        IServiceBrokerTransport transport = server.Services.GetRequiredService<IServiceBrokerTransport>();
        IBrokerTransactionFactory txFactory = server.Services.GetRequiredService<IBrokerTransactionFactory>();

        Guid[] activeHandles = new Guid[20];
        Guid closedHandle = Guid.Empty;

        await txFactory.ExecuteAutonomousAsync(async (tx, txCt) =>
        {
            for (int i = 0; i < activeHandles.Length; i++)
            {
                string target = model.Endpoints[i % 2].ServiceUri;
                activeHandles[i] = await transport.BeginDialogAsync(tx, model.BusInitiatorServiceUri, target, model.MessagingContractUri, cancellationToken: txCt).ConfigureAwait(false);
            }

            closedHandle = await transport.BeginDialogAsync(tx, model.BusInitiatorServiceUri, model.Endpoints[1].ServiceUri, model.MessagingContractUri, cancellationToken: txCt).ConfigureAwait(false);
            await transport.SendAsync(tx, activeHandles[0], model.EnvelopeMessageTypeUri, System.Text.Encoding.UTF8.GetBytes("{}"), txCt).ConfigureAwait(false);
            await transport.EndConversationAsync(tx, closedHandle, cancellationToken: txCt).ConfigureAwait(false);
        }, ct);

        Dictionary<Guid, (Guid GroupId, string State, long SendSequence)> before = await ReadDialogStatesAsync(testDb.ConnectionString, activeHandles, ct);
        Assert.AreEqual(activeHandles.Length, before.Count);

        // Path 1: <= 16 handles (unrolled SQL statements).
        await txFactory.ExecuteAutonomousAsync(async (tx, txCt) =>
        {
            await transport.LockConversationsAsync(tx, [activeHandles[0], activeHandles[1], activeHandles[2], closedHandle, Guid.NewGuid(), Guid.Empty], txCt).ConfigureAwait(false);
        }, ct);

        Dictionary<Guid, (Guid GroupId, string State, long SendSequence)> afterSmall = await ReadDialogStatesAsync(testDb.ConnectionString, activeHandles, ct);
        Assert.AreEqual(activeHandles.Length, afterSmall.Count);
        foreach (Guid handle in activeHandles)
        {
            Assert.AreEqual(before[handle], afterSmall[handle], $"Unrolled LockConversationsAsync must not mutate dialog {handle}.");
        }

        // Path 2: > 16 handles (fixed-plan OPENJSON cursor).
        await txFactory.ExecuteAutonomousAsync(async (tx, txCt) =>
        {
            Guid[] cursorHandles = [.. activeHandles, closedHandle, Guid.NewGuid(), Guid.Empty];
            await transport.LockConversationsAsync(tx, cursorHandles, txCt).ConfigureAwait(false);
        }, ct);

        Dictionary<Guid, (Guid GroupId, string State, long SendSequence)> afterCursor = await ReadDialogStatesAsync(testDb.ConnectionString, activeHandles, ct);
        Assert.AreEqual(activeHandles.Length, afterCursor.Count);
        foreach (Guid handle in activeHandles)
        {
            Assert.AreEqual(before[handle], afterCursor[handle], $"OPENJSON cursor LockConversationsAsync must not mutate dialog {handle}.");
        }
    }

    private static async Task<Dictionary<Guid, (Guid GroupId, string State, long SendSequence)>> ReadDialogStatesAsync(
        string connectionString,
        Guid[] handles,
        CancellationToken ct)
    {
        var result = new Dictionary<Guid, (Guid, string, long)>();
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        string[] paramNames = new string[handles.Length];
        for (int i = 0; i < handles.Length; i++)
        {
            paramNames[i] = string.Create(CultureInfo.InvariantCulture, $"@h{i}");
        }

        await using var cmd = new SqlCommand(
            $"""
            SELECT [conversation_handle], [conversation_group_id], [state], [send_sequence]
            FROM sys.conversation_endpoints
            WHERE [conversation_handle] IN ({string.Join(", ", paramNames)});
            """,
            conn);
        for (int i = 0; i < handles.Length; i++)
        {
            cmd.Parameters.AddWithValue(paramNames[i], handles[i]);
        }

        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            result[reader.GetGuid(0)] = (reader.GetGuid(1), reader.GetString(2), reader.GetInt64(3));
        }

        return result;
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

    private static int IndexOfLabel(IReadOnlyList<CapturedTargetItem> items, string label)
    {
        for (int i = 0; i < items.Count; i++)
        {
            if (string.Equals(items[i].Label, label, StringComparison.Ordinal))
            {
                return i;
            }
        }

        return -1;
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

    [MessageType("urn:message:it-dl:trigger-work:v1")]
    private sealed record TriggerWorkItem(int Index);

    [MessageType("urn:message:it-dl:target-payload:v1")]
    private sealed record TargetPayload(int SourceIndex, string Label, string PartitionKey);

    private sealed record CapturedTargetItem(Guid MessageId, int SourceIndex, string Label, string PartitionKey);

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
                // Safety valve if fewer than expectedCount workers entered simultaneously.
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

    private sealed class OppositeOrderSendConsumer(WorkerGate gate) : IConsumer<TriggerWorkItem>
    {
        public async Task ConsumeAsync(ConsumeContext<TriggerWorkItem> context, CancellationToken cancellationToken = default)
        {
            int n = context.Message.Index;
            if (!gate.IsReleased)
            {
                await gate.EnterAndWaitAsync(cancellationToken).ConfigureAwait(false);
            }

            string[] order = (n % 2 == 0)
                ? [Targets[n % 3], Targets[(n + 1) % 3], Targets[(n + 2) % 3]]
                : [Targets[n % 3], Targets[(n + 2) % 3], Targets[(n + 1) % 3]];

            foreach (string target in order)
            {
                ISendEndpoint endpoint = await context.GetSendEndpointAsync(target, cancellationToken).ConfigureAwait(false);
                await endpoint.SendAsync(
                    new TargetPayload(n, $"n{n}-{target}", "k"),
                    ctx => ctx.PartitionKey = "k",
                    cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private sealed class Target0CaptureConsumer(DeliveryCapture capture) : IConsumer<TargetPayload>
    {
        public Task ConsumeAsync(ConsumeContext<TargetPayload> context, CancellationToken cancellationToken = default)
        {
            capture.Record("dl-t0", new CapturedTargetItem(context.MessageId, context.Message.SourceIndex, context.Message.Label, context.Message.PartitionKey));
            return Task.CompletedTask;
        }
    }

    private sealed class Target1CaptureConsumer(DeliveryCapture capture) : IConsumer<TargetPayload>
    {
        public Task ConsumeAsync(ConsumeContext<TargetPayload> context, CancellationToken cancellationToken = default)
        {
            capture.Record("dl-t1", new CapturedTargetItem(context.MessageId, context.Message.SourceIndex, context.Message.Label, context.Message.PartitionKey));
            return Task.CompletedTask;
        }
    }

    private sealed class Target2CaptureConsumer(DeliveryCapture capture) : IConsumer<TargetPayload>
    {
        public Task ConsumeAsync(ConsumeContext<TargetPayload> context, CancellationToken cancellationToken = default)
        {
            capture.Record("dl-t2", new CapturedTargetItem(context.MessageId, context.Message.SourceIndex, context.Message.Label, context.Message.PartitionKey));
            return Task.CompletedTask;
        }
    }

    [MessageType("urn:message:it-dl:mixed-event:v1")]
    private sealed record MixedEvent(int SourceIndex, string Kind);

    private sealed class MixedOpsConsumer(WorkerGate gate) : IConsumer<TriggerWorkItem>
    {
        public async Task ConsumeAsync(ConsumeContext<TriggerWorkItem> context, CancellationToken cancellationToken = default)
        {
            int n = context.Message.Index;
            if (!gate.IsReleased)
            {
                await gate.EnterAndWaitAsync(cancellationToken).ConfigureAwait(false);
            }

            if (n % 2 == 0)
            {
                ISendEndpoint t2 = await context.GetSendEndpointAsync("dl-mix-t2", cancellationToken).ConfigureAwait(false);
                await t2.SendAsync(new TargetPayload(n, $"n{n}-seq1", "k"), ctx => ctx.PartitionKey = "k", cancellationToken).ConfigureAwait(false);
                await t2.SendAsync(new TargetPayload(n, $"n{n}-seq2", "k"), ctx => ctx.PartitionKey = "k", cancellationToken).ConfigureAwait(false);
                await context.PublishAsync(new MixedEvent(n, "even"), ctx => ctx.PartitionKey = "k", cancellationToken).ConfigureAwait(false);
                ISendEndpoint t0 = await context.GetSendEndpointAsync("dl-mix-t0", cancellationToken).ConfigureAwait(false);
                await t0.SendAsync(new TargetPayload(n, $"n{n}-t0", "k"), ctx => ctx.PartitionKey = "k", cancellationToken).ConfigureAwait(false);
                await t0.SendAsync(new TargetPayload(n, $"n{n}-t0-unordered", string.Empty), cancellationToken).ConfigureAwait(false);
                await context.ScheduleSendAsync(
                    "dl-mix-t1",
                    DateTimeOffset.UtcNow.AddSeconds(-1),
                    new TargetPayload(n, $"n{n}-sched", "k"),
                    ctx => ctx.PartitionKey = "k",
                    cancellationToken).ConfigureAwait(false);
            }
            else
            {
                await context.PublishAsync(new MixedEvent(n, "odd"), ctx => ctx.PartitionKey = "k", cancellationToken).ConfigureAwait(false);
                ISendEndpoint t0 = await context.GetSendEndpointAsync("dl-mix-t0", cancellationToken).ConfigureAwait(false);
                await t0.SendAsync(new TargetPayload(n, $"n{n}-t0", "k"), ctx => ctx.PartitionKey = "k", cancellationToken).ConfigureAwait(false);
                await t0.SendAsync(new TargetPayload(n, $"n{n}-t0-unordered", string.Empty), cancellationToken).ConfigureAwait(false);
                ISendEndpoint t2 = await context.GetSendEndpointAsync("dl-mix-t2", cancellationToken).ConfigureAwait(false);
                await t2.SendAsync(new TargetPayload(n, $"n{n}-seq1", "k"), ctx => ctx.PartitionKey = "k", cancellationToken).ConfigureAwait(false);
                await t2.SendAsync(new TargetPayload(n, $"n{n}-seq2", "k"), ctx => ctx.PartitionKey = "k", cancellationToken).ConfigureAwait(false);
                await t2.SendAsync(new TargetPayload(n, $"n{n}-t2-unordered", string.Empty), cancellationToken).ConfigureAwait(false);
                await context.ScheduleSendAsync(
                    "dl-mix-t1",
                    DateTimeOffset.UtcNow.AddSeconds(-1),
                    new TargetPayload(n, $"n{n}-sched", "k"),
                    ctx => ctx.PartitionKey = "k",
                    cancellationToken).ConfigureAwait(false);
                return;
            }

            ISendEndpoint t2Unordered = await context.GetSendEndpointAsync("dl-mix-t2", cancellationToken).ConfigureAwait(false);
            await t2Unordered.SendAsync(new TargetPayload(n, $"n{n}-t2-unordered", string.Empty), cancellationToken).ConfigureAwait(false);
        }
    }

    private sealed class MixT0TargetConsumer(DeliveryCapture capture) : IConsumer<TargetPayload>
    {
        public Task ConsumeAsync(ConsumeContext<TargetPayload> context, CancellationToken cancellationToken = default)
        {
            capture.Record("mix-t0-cmd", new CapturedTargetItem(context.MessageId, context.Message.SourceIndex, context.Message.Label, context.Message.PartitionKey));
            return Task.CompletedTask;
        }
    }

    private sealed class MixT1TargetConsumer(DeliveryCapture capture) : IConsumer<TargetPayload>
    {
        public Task ConsumeAsync(ConsumeContext<TargetPayload> context, CancellationToken cancellationToken = default)
        {
            capture.Record("mix-t1-cmd", new CapturedTargetItem(context.MessageId, context.Message.SourceIndex, context.Message.Label, context.Message.PartitionKey));
            return Task.CompletedTask;
        }
    }

    private sealed class MixT2TargetConsumer(DeliveryCapture capture) : IConsumer<TargetPayload>
    {
        public Task ConsumeAsync(ConsumeContext<TargetPayload> context, CancellationToken cancellationToken = default)
        {
            capture.Record("mix-t2-cmd", new CapturedTargetItem(context.MessageId, context.Message.SourceIndex, context.Message.Label, context.Message.PartitionKey));
            return Task.CompletedTask;
        }
    }

    private sealed class MixT0EventConsumer(DeliveryCapture capture) : IConsumer<MixedEvent>
    {
        public Task ConsumeAsync(ConsumeContext<MixedEvent> context, CancellationToken cancellationToken = default)
        {
            capture.Record("mix-t0-evt", new CapturedTargetItem(context.MessageId, context.Message.SourceIndex, context.Message.Kind, "k"));
            return Task.CompletedTask;
        }
    }

    private sealed class MixT1EventConsumer(DeliveryCapture capture) : IConsumer<MixedEvent>
    {
        public Task ConsumeAsync(ConsumeContext<MixedEvent> context, CancellationToken cancellationToken = default)
        {
            capture.Record("mix-t1-evt", new CapturedTargetItem(context.MessageId, context.Message.SourceIndex, context.Message.Kind, "k"));
            return Task.CompletedTask;
        }
    }

    private sealed class MixT2EventConsumer(DeliveryCapture capture) : IConsumer<MixedEvent>
    {
        public Task ConsumeAsync(ConsumeContext<MixedEvent> context, CancellationToken cancellationToken = default)
        {
            capture.Record("mix-t2-evt", new CapturedTargetItem(context.MessageId, context.Message.SourceIndex, context.Message.Kind, "k"));
            return Task.CompletedTask;
        }
    }

    [MessageType("urn:message:it-dl:sourced-work:v1")]
    private sealed record SourcedWorkItem(int SourceKey, int Index);

    private sealed class BatchSingleTargetAlternatingConsumer(WorkerGate gate) : IConsumer<SourcedWorkItem>
    {
        private static readonly string[] BatTargets = ["dl-bat-t0", "dl-bat-t1", "dl-bat-t2"];

        public async Task ConsumeAsync(ConsumeContext<SourcedWorkItem> context, CancellationToken cancellationToken = default)
        {
            if (!gate.IsReleased)
            {
                await gate.EnterAndWaitAsync(cancellationToken).ConfigureAwait(false);
            }

            int s = context.Message.SourceKey;
            int i = context.Message.Index;
            int targetIdx = (s % 2 == 0) ? (i % 3) : (2 - (i % 3));
            string target = BatTargets[targetIdx];
            ISendEndpoint endpoint = await context.GetSendEndpointAsync(target, cancellationToken).ConfigureAwait(false);
            await endpoint.SendAsync(new TargetPayload(i, $"s{s}-i{i}", "k"), ctx => ctx.PartitionKey = "k", cancellationToken).ConfigureAwait(false);
        }
    }

    private sealed class BatT0CaptureConsumer(DeliveryCapture capture) : IConsumer<TargetPayload>
    {
        public Task ConsumeAsync(ConsumeContext<TargetPayload> context, CancellationToken cancellationToken = default)
        {
            capture.Record("bat-t0", new CapturedTargetItem(context.MessageId, context.Message.SourceIndex, context.Message.Label, context.Message.PartitionKey));
            return Task.CompletedTask;
        }
    }

    private sealed class BatT1CaptureConsumer(DeliveryCapture capture) : IConsumer<TargetPayload>
    {
        public Task ConsumeAsync(ConsumeContext<TargetPayload> context, CancellationToken cancellationToken = default)
        {
            capture.Record("bat-t1", new CapturedTargetItem(context.MessageId, context.Message.SourceIndex, context.Message.Label, context.Message.PartitionKey));
            return Task.CompletedTask;
        }
    }

    private sealed class BatT2CaptureConsumer(DeliveryCapture capture) : IConsumer<TargetPayload>
    {
        public Task ConsumeAsync(ConsumeContext<TargetPayload> context, CancellationToken cancellationToken = default)
        {
            capture.Record("bat-t2", new CapturedTargetItem(context.MessageId, context.Message.SourceIndex, context.Message.Label, context.Message.PartitionKey));
            return Task.CompletedTask;
        }
    }

    private sealed class EndpointAForwardConsumer(WorkerGate gate) : IConsumer<TriggerWorkItem>
    {
        public async Task ConsumeAsync(ConsumeContext<TriggerWorkItem> context, CancellationToken cancellationToken = default)
        {
            int n = context.Message.Index;
            if (!gate.IsReleased)
            {
                await gate.EnterAndWaitAsync(cancellationToken).ConfigureAwait(false);
            }

            foreach (string target in new[] { "dl-2e-t0", "dl-2e-t1", "dl-2e-t2" })
            {
                ISendEndpoint endpoint = await context.GetSendEndpointAsync(target, cancellationToken).ConfigureAwait(false);
                await endpoint.SendAsync(new TargetPayload(n, $"a-{n}-{target}", "k"), ctx => ctx.PartitionKey = "k", cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private sealed class EndpointBReverseConsumer(WorkerGate gate) : IConsumer<TriggerWorkItem>
    {
        public async Task ConsumeAsync(ConsumeContext<TriggerWorkItem> context, CancellationToken cancellationToken = default)
        {
            int n = context.Message.Index;
            if (!gate.IsReleased)
            {
                await gate.EnterAndWaitAsync(cancellationToken).ConfigureAwait(false);
            }

            foreach (string target in new[] { "dl-2e-t2", "dl-2e-t1", "dl-2e-t0" })
            {
                ISendEndpoint endpoint = await context.GetSendEndpointAsync(target, cancellationToken).ConfigureAwait(false);
                await endpoint.SendAsync(new TargetPayload(n, $"b-{n}-{target}", "k"), ctx => ctx.PartitionKey = "k", cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private sealed class TwoEpT0Consumer(DeliveryCapture capture) : IConsumer<TargetPayload>
    {
        public Task ConsumeAsync(ConsumeContext<TargetPayload> context, CancellationToken cancellationToken = default)
        {
            capture.Record("2e-t0", new CapturedTargetItem(context.MessageId, context.Message.SourceIndex, context.Message.Label, context.Message.PartitionKey));
            return Task.CompletedTask;
        }
    }

    private sealed class TwoEpT1Consumer(DeliveryCapture capture) : IConsumer<TargetPayload>
    {
        public Task ConsumeAsync(ConsumeContext<TargetPayload> context, CancellationToken cancellationToken = default)
        {
            capture.Record("2e-t1", new CapturedTargetItem(context.MessageId, context.Message.SourceIndex, context.Message.Label, context.Message.PartitionKey));
            return Task.CompletedTask;
        }
    }

    private sealed class TwoEpT2Consumer(DeliveryCapture capture) : IConsumer<TargetPayload>
    {
        public Task ConsumeAsync(ConsumeContext<TargetPayload> context, CancellationToken cancellationToken = default)
        {
            capture.Record("2e-t2", new CapturedTargetItem(context.MessageId, context.Message.SourceIndex, context.Message.Label, context.Message.PartitionKey));
            return Task.CompletedTask;
        }
    }

    private sealed class SimpleForwardConsumer : IConsumer<TriggerWorkItem>
    {
        public async Task ConsumeAsync(ConsumeContext<TriggerWorkItem> context, CancellationToken cancellationToken = default)
        {
            ISendEndpoint dst = await context.GetSendEndpointAsync("dl-inj-dst", cancellationToken).ConfigureAwait(false);
            await dst.SendAsync(new TargetPayload(context.Message.Index, $"inj-{context.Message.Index}", "k"), ctx => ctx.PartitionKey = "k", cancellationToken).ConfigureAwait(false);
        }
    }

    private sealed class InjectedDstCaptureConsumer(DeliveryCapture capture) : IConsumer<TargetPayload>
    {
        public Task ConsumeAsync(ConsumeContext<TargetPayload> context, CancellationToken cancellationToken = default)
        {
            capture.Record("inj-dst", new CapturedTargetItem(context.MessageId, context.Message.SourceIndex, context.Message.Label, context.Message.PartitionKey));
            return Task.CompletedTask;
        }
    }

    private sealed class SimulatedDeadlockException()
        : Exception("Transaction was deadlocked on lock resources (simulated SQL 1205)."), ISqlErrorCodeProvider
    {
        public int SqlErrorNumber => SqlErrorNumbers.DeadlockVictim;
    }

    private sealed class ConcurrentDeadlockInjectingTransport(
        IServiceBrokerTransport inner,
        int maxInjectedDeadlocks) : IServiceBrokerTransport
    {
        private static readonly byte[] ForwardMarkerBytes = "inj-"u8.ToArray();
        private int _armed;
        private int _inFlightSends;
        private int _overlapDetected;
        private int _injectedCount;

        public int InjectedCount => Volatile.Read(ref _injectedCount);

        public void Arm() => Volatile.Write(ref _armed, 1);

        public Task<Guid> BeginDialogAsync(IBrokerTransactionContext transaction, string fromServiceUri, string toServiceUri, string contractUri, bool enableEncryption = false, int? lifetimeSeconds = null, string? brokerInstanceSpecifier = null, Guid? relatedConversationGroupId = null, CancellationToken cancellationToken = default) =>
            inner.BeginDialogAsync(transaction, fromServiceUri, toServiceUri, contractUri, enableEncryption, lifetimeSeconds, brokerInstanceSpecifier, relatedConversationGroupId, cancellationToken);

        public async Task SendAsync(IBrokerTransactionContext transaction, Guid conversationHandle, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default)
        {
            // Only model collisions among downstream consumer forward sends (ignore producer TriggerWorkItem sends to dl-inj-src).
            if (Volatile.Read(ref _armed) == 1
                && Volatile.Read(ref _injectedCount) < maxInjectedDeadlocks
                && messageBody.Span.IndexOf(ForwardMarkerBytes) >= 0)
            {
                int concurrent = Interlocked.Increment(ref _inFlightSends);
                try
                {
                    bool overlapped;
                    if (concurrent == 1)
                    {
                        // Hold longer than SqlReconnectMaxDelay (40ms) so concurrent retries overlap on unserialized endpoints.
                        Volatile.Write(ref _overlapDetected, 0);
                        await Task.Delay(TimeSpan.FromMilliseconds(80), cancellationToken).ConfigureAwait(false);
                        overlapped = Volatile.Read(ref _overlapDetected) != 0 || Volatile.Read(ref _inFlightSends) > 1;
                    }
                    else
                    {
                        Volatile.Write(ref _overlapDetected, 1);
                        overlapped = true;
                    }

                    if (overlapped && Interlocked.Increment(ref _injectedCount) <= maxInjectedDeadlocks)
                    {
                        throw new SimulatedDeadlockException();
                    }
                }
                finally
                {
                    Interlocked.Decrement(ref _inFlightSends);
                }
            }

            await inner.SendAsync(transaction, conversationHandle, messageTypeUri, messageBody, cancellationToken).ConfigureAwait(false);
        }

        public Task SendMulticastAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            inner.SendMulticastAsync(transaction, conversationHandles, messageTypeUri, messageBody, cancellationToken);

        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) =>
            inner.LockConversationsAsync(transaction, conversationHandles, cancellationToken);

        public Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(IBrokerTransactionContext transaction, string schemaName, string queueName, int batchSize, int waitTimeoutMs, CancellationToken cancellationToken = default) =>
            inner.ReceiveBatchAsync(transaction, schemaName, queueName, batchSize, waitTimeoutMs, cancellationToken);

        public Task EndConversationAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int? errorCode = null, string? errorDescription = null, CancellationToken cancellationToken = default) =>
            inner.EndConversationAsync(transaction, conversationHandle, errorCode, errorDescription, cancellationToken);

        public Task BeginConversationTimerAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int timeoutSeconds, CancellationToken cancellationToken = default) =>
            inner.BeginConversationTimerAsync(transaction, conversationHandle, timeoutSeconds, cancellationToken);
    }

    private sealed class LogCaptureProvider : ILoggerProvider
    {
        public ConcurrentQueue<(LogLevel Level, int EventId, string Message, Exception? Exception)> Entries { get; } = new();

        public ILogger CreateLogger(string categoryName) => new CaptureLogger(Entries);

        public void Dispose()
        {
        }

        public int CountEventId(int eventId) => Entries.Count(e => e.EventId == eventId);

        public int CountDeadlocks() => Entries.Count(static e =>
            e.Exception is not null && SqlTransientErrorDetector.IsDeadlock(e.Exception));

        private sealed class CaptureLogger(ConcurrentQueue<(LogLevel, int, string, Exception?)> entries) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Warning;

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

    private sealed class DeadlockTestServerHost : IAsyncDisposable
    {
        private readonly WebApplication _app;

        private DeadlockTestServerHost(WebApplication app, Uri grpcAddress)
        {
            _app = app;
            GrpcAddress = grpcAddress;
        }

        public IServiceProvider Services => _app.Services;

        public Uri GrpcAddress { get; }

        public static async Task<DeadlockTestServerHost> StartAsync(
            string connectionString,
            Action<SqlServerTransportOptions> configureOptions,
            LogCaptureProvider logCapture,
            CancellationToken ct,
            Action<IServiceCollection>? configureServices = null)
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.SetMinimumLevel(LogLevel.Warning);
            builder.Logging.AddProvider(logCapture);

            builder.WebHost.ConfigureKestrel(kestrel =>
                kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2));

            builder.Services.AddServiceBrokerService(opt =>
            {
                opt.ConnectionString = connectionString;
                opt.ProvisioningMode = ProvisioningMode.AutoCreate;
                configureOptions(opt);
            });

            configureServices?.Invoke(builder.Services);

            WebApplication app = builder.Build();
            app.MapServiceBrokerGrpc();
            await app.StartAsync(ct).ConfigureAwait(false);

            IServer server = app.Services.GetRequiredService<IServer>();
            Uri grpcUri = new(server.Features.Get<IServerAddressesFeature>()!.Addresses.Single());
            return new DeadlockTestServerHost(app, grpcUri);
        }

        public async ValueTask DisposeAsync()
        {
            await _app.StopAsync(CancellationToken.None).ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
        }
    }

    private sealed class BatchOneBadPhase2Consumer : IConsumer<TriggerWorkItem>
    {
        public async Task ConsumeAsync(ConsumeContext<TriggerWorkItem> context, CancellationToken cancellationToken = default)
        {
            int idx = context.Message.Index;
            ISendEndpoint endpoint = await context.GetSendEndpointAsync("dl-bad-ok", cancellationToken).ConfigureAwait(false);
            await endpoint.SendAsync(new TargetPayload(idx, $"bad-p2-{idx}", "k"), ctx => ctx.PartitionKey = "k", cancellationToken).ConfigureAwait(false);
        }
    }

    private sealed class PayloadFailingTransportDecorator(IServiceBrokerTransport inner, string poisonToken) : IServiceBrokerTransport
    {
        private readonly byte[] _tokenBytes = System.Text.Encoding.UTF8.GetBytes(poisonToken);

        public Task<Guid> BeginDialogAsync(IBrokerTransactionContext transaction, string fromServiceUri, string toServiceUri, string contractUri, bool enableEncryption = false, int? lifetimeSeconds = null, string? brokerInstanceSpecifier = null, Guid? relatedConversationGroupId = null, CancellationToken cancellationToken = default) =>
            inner.BeginDialogAsync(transaction, fromServiceUri, toServiceUri, contractUri, enableEncryption, lifetimeSeconds, brokerInstanceSpecifier, relatedConversationGroupId, cancellationToken);

        public Task SendAsync(IBrokerTransactionContext transaction, Guid conversationHandle, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default)
        {
            if (!messageTypeUri.EndsWith("/dlq", StringComparison.OrdinalIgnoreCase)
                && messageBody.Span.IndexOf(_tokenBytes) >= 0)
            {
                throw new InvalidOperationException($"Simulated deterministic Phase 2 failure for payload token '{poisonToken}'.");
            }

            return inner.SendAsync(transaction, conversationHandle, messageTypeUri, messageBody, cancellationToken);
        }

        public Task SendMulticastAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            inner.SendMulticastAsync(transaction, conversationHandles, messageTypeUri, messageBody, cancellationToken);

        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) =>
            inner.LockConversationsAsync(transaction, conversationHandles, cancellationToken);

        public Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(IBrokerTransactionContext transaction, string schemaName, string queueName, int batchSize, int waitTimeoutMs, CancellationToken cancellationToken = default) =>
            inner.ReceiveBatchAsync(transaction, schemaName, queueName, batchSize, waitTimeoutMs, cancellationToken);

        public Task EndConversationAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int? errorCode = null, string? errorDescription = null, CancellationToken cancellationToken = default) =>
            inner.EndConversationAsync(transaction, conversationHandle, errorCode, errorDescription, cancellationToken);

        public Task BeginConversationTimerAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int timeoutSeconds, CancellationToken cancellationToken = default) =>
            inner.BeginConversationTimerAsync(transaction, conversationHandle, timeoutSeconds, cancellationToken);
    }

    private sealed class CountingSendTransportDecorator(IServiceBrokerTransport inner) : IServiceBrokerTransport
    {
        private int _singleSendCalls;
        private int _multicastSendCalls;

        public int SingleSendCalls => Volatile.Read(ref _singleSendCalls);

        public int MulticastSendCalls => Volatile.Read(ref _multicastSendCalls);

        public void Reset()
        {
            Volatile.Write(ref _singleSendCalls, 0);
            Volatile.Write(ref _multicastSendCalls, 0);
        }

        public Task<Guid> BeginDialogAsync(IBrokerTransactionContext transaction, string fromServiceUri, string toServiceUri, string contractUri, bool enableEncryption = false, int? lifetimeSeconds = null, string? brokerInstanceSpecifier = null, Guid? relatedConversationGroupId = null, CancellationToken cancellationToken = default) =>
            inner.BeginDialogAsync(transaction, fromServiceUri, toServiceUri, contractUri, enableEncryption, lifetimeSeconds, brokerInstanceSpecifier, relatedConversationGroupId, cancellationToken);

        public Task SendAsync(IBrokerTransactionContext transaction, Guid conversationHandle, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _singleSendCalls);
            return inner.SendAsync(transaction, conversationHandle, messageTypeUri, messageBody, cancellationToken);
        }

        public Task SendMulticastAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _multicastSendCalls);
            return inner.SendMulticastAsync(transaction, conversationHandles, messageTypeUri, messageBody, cancellationToken);
        }

        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) =>
            inner.LockConversationsAsync(transaction, conversationHandles, cancellationToken);

        public Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(IBrokerTransactionContext transaction, string schemaName, string queueName, int batchSize, int waitTimeoutMs, CancellationToken cancellationToken = default) =>
            inner.ReceiveBatchAsync(transaction, schemaName, queueName, batchSize, waitTimeoutMs, cancellationToken);

        public Task EndConversationAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int? errorCode = null, string? errorDescription = null, CancellationToken cancellationToken = default) =>
            inner.EndConversationAsync(transaction, conversationHandle, errorCode, errorDescription, cancellationToken);

        public Task BeginConversationTimerAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int timeoutSeconds, CancellationToken cancellationToken = default) =>
            inner.BeginConversationTimerAsync(transaction, conversationHandle, timeoutSeconds, cancellationToken);
    }

    private sealed class BadOkCaptureConsumer(DeliveryCapture capture) : IConsumer<TargetPayload>
    {
        public Task ConsumeAsync(ConsumeContext<TargetPayload> context, CancellationToken cancellationToken = default)
        {
            capture.Record("bad-ok", new CapturedTargetItem(context.MessageId, context.Message.SourceIndex, context.Message.Label, context.Message.PartitionKey));
            return Task.CompletedTask;
        }
    }

    private sealed class BatchOneBadPhase1Consumer : IConsumer<TriggerWorkItem>
    {
        public async Task ConsumeAsync(ConsumeContext<TriggerWorkItem> context, CancellationToken cancellationToken = default)
        {
            int idx = context.Message.Index;
            if (idx == 2)
            {
                await context.ScheduleSendAsync(
                    "dl-p1-fail-target",
                    DateTimeOffset.UtcNow.AddSeconds(30),
                    new TargetPayload(idx, $"bad-p1-{idx}", "k"),
                    cancellationToken: cancellationToken).ConfigureAwait(false);
                return;
            }

            ISendEndpoint ok = await context.GetSendEndpointAsync("dl-p1-ok", cancellationToken).ConfigureAwait(false);
            await ok.SendAsync(new TargetPayload(idx, $"good-p1-{idx}", "k"), ctx => ctx.PartitionKey = "k", cancellationToken).ConfigureAwait(false);
        }
    }

    private sealed class BadP1OkCaptureConsumer(DeliveryCapture capture) : IConsumer<TargetPayload>
    {
        public Task ConsumeAsync(ConsumeContext<TargetPayload> context, CancellationToken cancellationToken = default)
        {
            capture.Record("bad-p1-ok", new CapturedTargetItem(context.MessageId, context.Message.SourceIndex, context.Message.Label, context.Message.PartitionKey));
            return Task.CompletedTask;
        }
    }

    private sealed class FailingScheduleDecorator(IScheduledMessageService inner, string failEndpoint) : IScheduledMessageService
    {
        public Task<ScheduledMessageResult> ScheduleAsync(ScheduleMessageCommand command, CancellationToken cancellationToken = default) =>
            inner.ScheduleAsync(command, cancellationToken);

        public Task<ScheduledMessageResult> ScheduleOnTransactionAsync(IBrokerTransactionContext transaction, ScheduleMessageCommand command, CancellationToken cancellationToken = default)
        {
            if (string.Equals(command.EndpointName, failEndpoint, StringComparison.OrdinalIgnoreCase))
            {
                throw new InvalidOperationException($"Simulated permanent Phase 1 schedule failure for '{failEndpoint}'.");
            }

            return inner.ScheduleOnTransactionAsync(transaction, command, cancellationToken);
        }

        public Task<bool> CancelAsync(Guid tokenId, CancellationToken cancellationToken = default) =>
            inner.CancelAsync(tokenId, cancellationToken);
    }

    [MessageType("urn:message:it-dl:multicast-batch-event:v1")]
    private sealed record MulticastBatchEvent(int Index, string Kind);

    private sealed class McSub0Consumer(DeliveryCapture capture) : IConsumer<MulticastBatchEvent>
    {
        public Task ConsumeAsync(ConsumeContext<MulticastBatchEvent> context, CancellationToken cancellationToken = default)
        {
            capture.Record("mc-sub0", new CapturedTargetItem(context.MessageId, context.Message.Index, context.Message.Kind, string.Empty));
            return Task.CompletedTask;
        }
    }

    private sealed class McSub1Consumer(DeliveryCapture capture) : IConsumer<MulticastBatchEvent>
    {
        public Task ConsumeAsync(ConsumeContext<MulticastBatchEvent> context, CancellationToken cancellationToken = default)
        {
            capture.Record("mc-sub1", new CapturedTargetItem(context.MessageId, context.Message.Index, context.Message.Kind, string.Empty));
            return Task.CompletedTask;
        }
    }

    private sealed class McSub2Consumer(DeliveryCapture capture) : IConsumer<MulticastBatchEvent>
    {
        public Task ConsumeAsync(ConsumeContext<MulticastBatchEvent> context, CancellationToken cancellationToken = default)
        {
            capture.Record("mc-sub2", new CapturedTargetItem(context.MessageId, context.Message.Index, context.Message.Kind, string.Empty));
            return Task.CompletedTask;
        }
    }

    private sealed class McSub3Consumer(DeliveryCapture capture) : IConsumer<MulticastBatchEvent>
    {
        public Task ConsumeAsync(ConsumeContext<MulticastBatchEvent> context, CancellationToken cancellationToken = default)
        {
            capture.Record("mc-sub3", new CapturedTargetItem(context.MessageId, context.Message.Index, context.Message.Kind, string.Empty));
            return Task.CompletedTask;
        }
    }

    private sealed class McSub4Consumer(DeliveryCapture capture) : IConsumer<MulticastBatchEvent>
    {
        public Task ConsumeAsync(ConsumeContext<MulticastBatchEvent> context, CancellationToken cancellationToken = default)
        {
            capture.Record("mc-sub4", new CapturedTargetItem(context.MessageId, context.Message.Index, context.Message.Kind, string.Empty));
            return Task.CompletedTask;
        }
    }

    private sealed class ReplayTargetP0Consumer(DeliveryCapture capture) : IConsumer<TargetPayload>
    {
        public Task ConsumeAsync(ConsumeContext<TargetPayload> context, CancellationToken cancellationToken = default)
        {
            capture.Record("dl-p0", new CapturedTargetItem(context.MessageId, context.Message.SourceIndex, context.Message.Label, context.Message.PartitionKey));
            return Task.CompletedTask;
        }
    }

    private sealed class ReplayFeederConsumer(WorkerGate gate) : IConsumer<TriggerWorkItem>
    {
        public async Task ConsumeAsync(ConsumeContext<TriggerWorkItem> context, CancellationToken cancellationToken = default)
        {
            if (!gate.IsReleased)
            {
                await gate.EnterAndWaitAsync(cancellationToken).ConfigureAwait(false);
            }

            ISendEndpoint p0 = await context.GetSendEndpointAsync("dl-p0", cancellationToken).ConfigureAwait(false);
            for (int k = 0; k < 8; k++)
            {
                string pk = $"pk-{k}";
                await p0.SendAsync(new TargetPayload(context.Message.Index, $"feed-{context.Message.Index}-{pk}", pk), ctx => ctx.PartitionKey = pk, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    [MessageType("urn:message:it-dl:ten-target-event:v1")]
    private sealed record TenTargetEvent(int SourceIndex, string Kind);

    private sealed class TenTargetPublishOrSendConsumer(WorkerGate gate) : IConsumer<TriggerWorkItem>
    {
        private static readonly string[] ReverseTargets =
        [
            "dl-f1-p9", "dl-f1-p8", "dl-f1-p7", "dl-f1-p6", "dl-f1-p5",
            "dl-f1-p4", "dl-f1-p3", "dl-f1-p2", "dl-f1-p1", "dl-f1-p0",
        ];

        public async Task ConsumeAsync(ConsumeContext<TriggerWorkItem> context, CancellationToken cancellationToken = default)
        {
            int n = context.Message.Index;
            if (!gate.IsReleased)
            {
                await gate.EnterAndWaitAsync(cancellationToken).ConfigureAwait(false);
            }

            if (n % 2 == 0)
            {
                await context.PublishAsync(new TenTargetEvent(n, "even-pub"), ctx => ctx.PartitionKey = "k", cancellationToken).ConfigureAwait(false);
            }
            else
            {
                foreach (string target in ReverseTargets)
                {
                    ISendEndpoint ep = await context.GetSendEndpointAsync(target, cancellationToken).ConfigureAwait(false);
                    await ep.SendAsync(new TargetPayload(n, $"odd-{n}-{target}", "k"), ctx => ctx.PartitionKey = "k", cancellationToken).ConfigureAwait(false);
                }
            }
        }
    }

    private sealed class F1P0EventConsumer(DeliveryCapture c) : IConsumer<TenTargetEvent> { public Task ConsumeAsync(ConsumeContext<TenTargetEvent> ctx, CancellationToken ct = default) { c.Record("f1-p0", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Kind, "k")); return Task.CompletedTask; } }
    private sealed class F1P1EventConsumer(DeliveryCapture c) : IConsumer<TenTargetEvent> { public Task ConsumeAsync(ConsumeContext<TenTargetEvent> ctx, CancellationToken ct = default) { c.Record("f1-p1", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Kind, "k")); return Task.CompletedTask; } }
    private sealed class F1P2EventConsumer(DeliveryCapture c) : IConsumer<TenTargetEvent> { public Task ConsumeAsync(ConsumeContext<TenTargetEvent> ctx, CancellationToken ct = default) { c.Record("f1-p2", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Kind, "k")); return Task.CompletedTask; } }
    private sealed class F1P3EventConsumer(DeliveryCapture c) : IConsumer<TenTargetEvent> { public Task ConsumeAsync(ConsumeContext<TenTargetEvent> ctx, CancellationToken ct = default) { c.Record("f1-p3", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Kind, "k")); return Task.CompletedTask; } }
    private sealed class F1P4EventConsumer(DeliveryCapture c) : IConsumer<TenTargetEvent> { public Task ConsumeAsync(ConsumeContext<TenTargetEvent> ctx, CancellationToken ct = default) { c.Record("f1-p4", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Kind, "k")); return Task.CompletedTask; } }
    private sealed class F1P5EventConsumer(DeliveryCapture c) : IConsumer<TenTargetEvent> { public Task ConsumeAsync(ConsumeContext<TenTargetEvent> ctx, CancellationToken ct = default) { c.Record("f1-p5", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Kind, "k")); return Task.CompletedTask; } }
    private sealed class F1P6EventConsumer(DeliveryCapture c) : IConsumer<TenTargetEvent> { public Task ConsumeAsync(ConsumeContext<TenTargetEvent> ctx, CancellationToken ct = default) { c.Record("f1-p6", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Kind, "k")); return Task.CompletedTask; } }
    private sealed class F1P7EventConsumer(DeliveryCapture c) : IConsumer<TenTargetEvent> { public Task ConsumeAsync(ConsumeContext<TenTargetEvent> ctx, CancellationToken ct = default) { c.Record("f1-p7", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Kind, "k")); return Task.CompletedTask; } }
    private sealed class F1P8EventConsumer(DeliveryCapture c) : IConsumer<TenTargetEvent> { public Task ConsumeAsync(ConsumeContext<TenTargetEvent> ctx, CancellationToken ct = default) { c.Record("f1-p8", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Kind, "k")); return Task.CompletedTask; } }
    private sealed class F1P9EventConsumer(DeliveryCapture c) : IConsumer<TenTargetEvent> { public Task ConsumeAsync(ConsumeContext<TenTargetEvent> ctx, CancellationToken ct = default) { c.Record("f1-p9", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Kind, "k")); return Task.CompletedTask; } }

    private sealed class F1P0CmdConsumer(DeliveryCapture c) : IConsumer<TargetPayload> { public Task ConsumeAsync(ConsumeContext<TargetPayload> ctx, CancellationToken ct = default) { c.Record("f1-p0", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Label, ctx.Message.PartitionKey)); return Task.CompletedTask; } }
    private sealed class F1P1CmdConsumer(DeliveryCapture c) : IConsumer<TargetPayload> { public Task ConsumeAsync(ConsumeContext<TargetPayload> ctx, CancellationToken ct = default) { c.Record("f1-p1", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Label, ctx.Message.PartitionKey)); return Task.CompletedTask; } }
    private sealed class F1P2CmdConsumer(DeliveryCapture c) : IConsumer<TargetPayload> { public Task ConsumeAsync(ConsumeContext<TargetPayload> ctx, CancellationToken ct = default) { c.Record("f1-p2", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Label, ctx.Message.PartitionKey)); return Task.CompletedTask; } }
    private sealed class F1P3CmdConsumer(DeliveryCapture c) : IConsumer<TargetPayload> { public Task ConsumeAsync(ConsumeContext<TargetPayload> ctx, CancellationToken ct = default) { c.Record("f1-p3", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Label, ctx.Message.PartitionKey)); return Task.CompletedTask; } }
    private sealed class F1P4CmdConsumer(DeliveryCapture c) : IConsumer<TargetPayload> { public Task ConsumeAsync(ConsumeContext<TargetPayload> ctx, CancellationToken ct = default) { c.Record("f1-p4", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Label, ctx.Message.PartitionKey)); return Task.CompletedTask; } }
    private sealed class F1P5CmdConsumer(DeliveryCapture c) : IConsumer<TargetPayload> { public Task ConsumeAsync(ConsumeContext<TargetPayload> ctx, CancellationToken ct = default) { c.Record("f1-p5", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Label, ctx.Message.PartitionKey)); return Task.CompletedTask; } }
    private sealed class F1P6CmdConsumer(DeliveryCapture c) : IConsumer<TargetPayload> { public Task ConsumeAsync(ConsumeContext<TargetPayload> ctx, CancellationToken ct = default) { c.Record("f1-p6", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Label, ctx.Message.PartitionKey)); return Task.CompletedTask; } }
    private sealed class F1P7CmdConsumer(DeliveryCapture c) : IConsumer<TargetPayload> { public Task ConsumeAsync(ConsumeContext<TargetPayload> ctx, CancellationToken ct = default) { c.Record("f1-p7", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Label, ctx.Message.PartitionKey)); return Task.CompletedTask; } }
    private sealed class F1P8CmdConsumer(DeliveryCapture c) : IConsumer<TargetPayload> { public Task ConsumeAsync(ConsumeContext<TargetPayload> ctx, CancellationToken ct = default) { c.Record("f1-p8", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Label, ctx.Message.PartitionKey)); return Task.CompletedTask; } }
    private sealed class F1P9CmdConsumer(DeliveryCapture c) : IConsumer<TargetPayload> { public Task ConsumeAsync(ConsumeContext<TargetPayload> ctx, CancellationToken ct = default) { c.Record("f1-p9", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Label, ctx.Message.PartitionKey)); return Task.CompletedTask; } }

    [MessageType("urn:message:it-dl:large-multicast-event:v1")]
    private sealed record LargeMulticastEvent(int Index, string Body);

    private sealed class MckSub0Consumer(DeliveryCapture c) : IConsumer<LargeMulticastEvent> { public Task ConsumeAsync(ConsumeContext<LargeMulticastEvent> ctx, CancellationToken ct = default) { c.Record("mck-sub0", new(ctx.MessageId, ctx.Message.Index, "mck", string.Empty)); return Task.CompletedTask; } }
    private sealed class MckSub1Consumer(DeliveryCapture c) : IConsumer<LargeMulticastEvent> { public Task ConsumeAsync(ConsumeContext<LargeMulticastEvent> ctx, CancellationToken ct = default) { c.Record("mck-sub1", new(ctx.MessageId, ctx.Message.Index, "mck", string.Empty)); return Task.CompletedTask; } }
    private sealed class MckSub2Consumer(DeliveryCapture c) : IConsumer<LargeMulticastEvent> { public Task ConsumeAsync(ConsumeContext<LargeMulticastEvent> ctx, CancellationToken ct = default) { c.Record("mck-sub2", new(ctx.MessageId, ctx.Message.Index, "mck", string.Empty)); return Task.CompletedTask; } }
    private sealed class MckSub3Consumer(DeliveryCapture c) : IConsumer<LargeMulticastEvent> { public Task ConsumeAsync(ConsumeContext<LargeMulticastEvent> ctx, CancellationToken ct = default) { c.Record("mck-sub3", new(ctx.MessageId, ctx.Message.Index, "mck", string.Empty)); return Task.CompletedTask; } }
    private sealed class MckSub4Consumer(DeliveryCapture c) : IConsumer<LargeMulticastEvent> { public Task ConsumeAsync(ConsumeContext<LargeMulticastEvent> ctx, CancellationToken ct = default) { c.Record("mck-sub4", new(ctx.MessageId, ctx.Message.Index, "mck", string.Empty)); return Task.CompletedTask; } }
    private sealed class MckSub5Consumer(DeliveryCapture c) : IConsumer<LargeMulticastEvent> { public Task ConsumeAsync(ConsumeContext<LargeMulticastEvent> ctx, CancellationToken ct = default) { c.Record("mck-sub5", new(ctx.MessageId, ctx.Message.Index, "mck", string.Empty)); return Task.CompletedTask; } }
    private sealed class MckSub6Consumer(DeliveryCapture c) : IConsumer<LargeMulticastEvent> { public Task ConsumeAsync(ConsumeContext<LargeMulticastEvent> ctx, CancellationToken ct = default) { c.Record("mck-sub6", new(ctx.MessageId, ctx.Message.Index, "mck", string.Empty)); return Task.CompletedTask; } }
    private sealed class MckSub7Consumer(DeliveryCapture c) : IConsumer<LargeMulticastEvent> { public Task ConsumeAsync(ConsumeContext<LargeMulticastEvent> ctx, CancellationToken ct = default) { c.Record("mck-sub7", new(ctx.MessageId, ctx.Message.Index, "mck", string.Empty)); return Task.CompletedTask; } }
    private sealed class MckSub8Consumer(DeliveryCapture c) : IConsumer<LargeMulticastEvent> { public Task ConsumeAsync(ConsumeContext<LargeMulticastEvent> ctx, CancellationToken ct = default) { c.Record("mck-sub8", new(ctx.MessageId, ctx.Message.Index, "mck", string.Empty)); return Task.CompletedTask; } }
    private sealed class MckSub9Consumer(DeliveryCapture c) : IConsumer<LargeMulticastEvent> { public Task ConsumeAsync(ConsumeContext<LargeMulticastEvent> ctx, CancellationToken ct = default) { c.Record("mck-sub9", new(ctx.MessageId, ctx.Message.Index, "mck", string.Empty)); return Task.CompletedTask; } }

    [MessageType("urn:message:it-dl:two-bad-work:v1")]
    private sealed record TwoBadWorkItem(int Index, bool Oversized);

    private sealed class BatchTwoBadConsumer : IConsumer<TwoBadWorkItem>
    {
        private static readonly string OversizedPayload = new('x', 300_000);

        public async Task ConsumeAsync(ConsumeContext<TwoBadWorkItem> context, CancellationToken cancellationToken = default)
        {
            ISendEndpoint endpoint = await context.GetSendEndpointAsync("dl-2bad-t0", cancellationToken).ConfigureAwait(false);
            string label = context.Message.Oversized ? OversizedPayload : $"ok-{context.Message.Index}";
            await endpoint.SendAsync(new TargetPayload(context.Message.Index, label, "k"), ctx => ctx.PartitionKey = "k", cancellationToken).ConfigureAwait(false);
        }
    }

    private sealed class TwoBadT0Consumer(DeliveryCapture capture) : IConsumer<TargetPayload>
    {
        public Task ConsumeAsync(ConsumeContext<TargetPayload> context, CancellationToken cancellationToken = default)
        {
            capture.Record("2bad-t0", new CapturedTargetItem(context.MessageId, context.Message.SourceIndex, context.Message.Label, context.Message.PartitionKey));
            return Task.CompletedTask;
        }
    }

    [MessageType("urn:message:it-dl:chunked-event:v1")]
    private sealed record ChunkedEvent(int SourceIndex, string Kind);

    private sealed class ChunkedPublishOrSendConsumer(WorkerGate gate) : IConsumer<TriggerWorkItem>
    {
        private static readonly string[] ReverseTargets =
        [
            "dl-chk-c9", "dl-chk-c8", "dl-chk-c7", "dl-chk-c6", "dl-chk-c5",
            "dl-chk-c4", "dl-chk-c3", "dl-chk-c2", "dl-chk-c1", "dl-chk-c0",
        ];

        public async Task ConsumeAsync(ConsumeContext<TriggerWorkItem> context, CancellationToken cancellationToken = default)
        {
            int n = context.Message.Index;
            if (!gate.IsReleased)
            {
                await gate.EnterAndWaitAsync(cancellationToken).ConfigureAwait(false);
            }

            if (n % 2 == 0)
            {
                await context.PublishAsync(new ChunkedEvent(n, "chunked-pub"), ctx => ctx.PartitionKey = "k", cancellationToken).ConfigureAwait(false);
            }
            else
            {
                foreach (string target in ReverseTargets)
                {
                    ISendEndpoint ep = await context.GetSendEndpointAsync(target, cancellationToken).ConfigureAwait(false);
                    await ep.SendAsync(new TargetPayload(n, $"chk-odd-{n}-{target}", "k"), ctx => ctx.PartitionKey = "k", cancellationToken).ConfigureAwait(false);
                }
            }
        }
    }

    private sealed class ChkC0EventConsumer(DeliveryCapture c) : IConsumer<ChunkedEvent> { public Task ConsumeAsync(ConsumeContext<ChunkedEvent> ctx, CancellationToken ct = default) { c.Record("chk-c0", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Kind, "k")); return Task.CompletedTask; } }
    private sealed class ChkC1EventConsumer(DeliveryCapture c) : IConsumer<ChunkedEvent> { public Task ConsumeAsync(ConsumeContext<ChunkedEvent> ctx, CancellationToken ct = default) { c.Record("chk-c1", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Kind, "k")); return Task.CompletedTask; } }
    private sealed class ChkC2EventConsumer(DeliveryCapture c) : IConsumer<ChunkedEvent> { public Task ConsumeAsync(ConsumeContext<ChunkedEvent> ctx, CancellationToken ct = default) { c.Record("chk-c2", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Kind, "k")); return Task.CompletedTask; } }
    private sealed class ChkC3EventConsumer(DeliveryCapture c) : IConsumer<ChunkedEvent> { public Task ConsumeAsync(ConsumeContext<ChunkedEvent> ctx, CancellationToken ct = default) { c.Record("chk-c3", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Kind, "k")); return Task.CompletedTask; } }
    private sealed class ChkC4EventConsumer(DeliveryCapture c) : IConsumer<ChunkedEvent> { public Task ConsumeAsync(ConsumeContext<ChunkedEvent> ctx, CancellationToken ct = default) { c.Record("chk-c4", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Kind, "k")); return Task.CompletedTask; } }
    private sealed class ChkC5EventConsumer(DeliveryCapture c) : IConsumer<ChunkedEvent> { public Task ConsumeAsync(ConsumeContext<ChunkedEvent> ctx, CancellationToken ct = default) { c.Record("chk-c5", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Kind, "k")); return Task.CompletedTask; } }
    private sealed class ChkC6EventConsumer(DeliveryCapture c) : IConsumer<ChunkedEvent> { public Task ConsumeAsync(ConsumeContext<ChunkedEvent> ctx, CancellationToken ct = default) { c.Record("chk-c6", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Kind, "k")); return Task.CompletedTask; } }
    private sealed class ChkC7EventConsumer(DeliveryCapture c) : IConsumer<ChunkedEvent> { public Task ConsumeAsync(ConsumeContext<ChunkedEvent> ctx, CancellationToken ct = default) { c.Record("chk-c7", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Kind, "k")); return Task.CompletedTask; } }
    private sealed class ChkC8EventConsumer(DeliveryCapture c) : IConsumer<ChunkedEvent> { public Task ConsumeAsync(ConsumeContext<ChunkedEvent> ctx, CancellationToken ct = default) { c.Record("chk-c8", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Kind, "k")); return Task.CompletedTask; } }
    private sealed class ChkC9EventConsumer(DeliveryCapture c) : IConsumer<ChunkedEvent> { public Task ConsumeAsync(ConsumeContext<ChunkedEvent> ctx, CancellationToken ct = default) { c.Record("chk-c9", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Kind, "k")); return Task.CompletedTask; } }

    private sealed class ChkC0CmdConsumer(DeliveryCapture c) : IConsumer<TargetPayload> { public Task ConsumeAsync(ConsumeContext<TargetPayload> ctx, CancellationToken ct = default) { c.Record("chk-c0", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Label, ctx.Message.PartitionKey)); return Task.CompletedTask; } }
    private sealed class ChkC1CmdConsumer(DeliveryCapture c) : IConsumer<TargetPayload> { public Task ConsumeAsync(ConsumeContext<TargetPayload> ctx, CancellationToken ct = default) { c.Record("chk-c1", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Label, ctx.Message.PartitionKey)); return Task.CompletedTask; } }
    private sealed class ChkC2CmdConsumer(DeliveryCapture c) : IConsumer<TargetPayload> { public Task ConsumeAsync(ConsumeContext<TargetPayload> ctx, CancellationToken ct = default) { c.Record("chk-c2", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Label, ctx.Message.PartitionKey)); return Task.CompletedTask; } }
    private sealed class ChkC3CmdConsumer(DeliveryCapture c) : IConsumer<TargetPayload> { public Task ConsumeAsync(ConsumeContext<TargetPayload> ctx, CancellationToken ct = default) { c.Record("chk-c3", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Label, ctx.Message.PartitionKey)); return Task.CompletedTask; } }
    private sealed class ChkC4CmdConsumer(DeliveryCapture c) : IConsumer<TargetPayload> { public Task ConsumeAsync(ConsumeContext<TargetPayload> ctx, CancellationToken ct = default) { c.Record("chk-c4", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Label, ctx.Message.PartitionKey)); return Task.CompletedTask; } }
    private sealed class ChkC5CmdConsumer(DeliveryCapture c) : IConsumer<TargetPayload> { public Task ConsumeAsync(ConsumeContext<TargetPayload> ctx, CancellationToken ct = default) { c.Record("chk-c5", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Label, ctx.Message.PartitionKey)); return Task.CompletedTask; } }
    private sealed class ChkC6CmdConsumer(DeliveryCapture c) : IConsumer<TargetPayload> { public Task ConsumeAsync(ConsumeContext<TargetPayload> ctx, CancellationToken ct = default) { c.Record("chk-c6", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Label, ctx.Message.PartitionKey)); return Task.CompletedTask; } }
    private sealed class ChkC7CmdConsumer(DeliveryCapture c) : IConsumer<TargetPayload> { public Task ConsumeAsync(ConsumeContext<TargetPayload> ctx, CancellationToken ct = default) { c.Record("chk-c7", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Label, ctx.Message.PartitionKey)); return Task.CompletedTask; } }
    private sealed class ChkC8CmdConsumer(DeliveryCapture c) : IConsumer<TargetPayload> { public Task ConsumeAsync(ConsumeContext<TargetPayload> ctx, CancellationToken ct = default) { c.Record("chk-c8", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Label, ctx.Message.PartitionKey)); return Task.CompletedTask; } }
    private sealed class ChkC9CmdConsumer(DeliveryCapture c) : IConsumer<TargetPayload> { public Task ConsumeAsync(ConsumeContext<TargetPayload> ctx, CancellationToken ct = default) { c.Record("chk-c9", new(ctx.MessageId, ctx.Message.SourceIndex, ctx.Message.Label, ctx.Message.PartitionKey)); return Task.CompletedTask; } }
}
