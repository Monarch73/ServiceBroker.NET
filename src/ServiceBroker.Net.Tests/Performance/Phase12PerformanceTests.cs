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
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Tests.Fixtures;

namespace ServiceBroker.Net.Tests.Performance;

/// <summary>
/// Phase 12 reproducible performance &amp; soak verification suite (<c>[TestCategory("Performance")]</c>)
/// covering all 7 benchmark scenarios defined in <c>SPEC-09</c> Section 7 (<c>NFR-002</c>, <c>NFR-004</c>–<c>NFR-008</c>, <c>NFR-018</c>).
/// </summary>
[TestClass]
[DoNotParallelize]
[TestCategory(TestCategories.Performance)]
public sealed class Phase12PerformanceTests
{
    private static readonly string OneKbPayload = new('A', 900);

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task Perf01MicroBenchmarkSerializationHashingAndDispatchOverhead()
    {
        // NFR-006: Framework serialization & dispatch overhead < 0.5ms avg and < 8 KB alloc per 1 KB message
        var registry = new MessageTypeRegistry();
        var serializer = new SystemTextJsonMessageSerializer();
        RegisteredMessageType reg = registry.Register<PerfMessage>();

        int[] payloadSizes = [256, 900, 16_384, 102_400];
        foreach (int payloadSize in payloadSizes)
        {
            string payload = new('A', payloadSize);
            var sample = new PerfMessage(1, 0, payload);

            for (int i = 0; i < 100; i++)
            {
                MessageEnvelope env = BuildEnvelope(sample, reg, serializer);
                ReadOnlyMemory<byte> bytes = serializer.SerializeEnvelope(env);
                MessageEnvelope roundTripped = serializer.DeserializeEnvelope(bytes);
                _ = serializer.DeserializePayload(roundTripped.Payload, typeof(PerfMessage));
                _ = PartitionKeyHasher.ComputeSlot("order-42", 16);
            }

            const int iterations = 1_000;
            long allocBefore = GC.GetAllocatedBytesForCurrentThread();
            var sw = Stopwatch.StartNew();

            for (int i = 0; i < iterations; i++)
            {
                MessageEnvelope env = BuildEnvelope(sample, reg, serializer);
                ReadOnlyMemory<byte> bytes = serializer.SerializeEnvelope(env);
                MessageEnvelope roundTripped = serializer.DeserializeEnvelope(bytes);
                _ = serializer.DeserializePayload(roundTripped.Payload, typeof(PerfMessage));
                _ = PartitionKeyHasher.ComputeSlot("order-42", 16);
            }

            sw.Stop();
            long allocAfter = GC.GetAllocatedBytesForCurrentThread();

            double avgMs = sw.Elapsed.TotalMilliseconds / iterations;
            double avgAllocBytes = (double)(allocAfter - allocBefore) / iterations;
            TestContext.WriteLine($"[PERF-01] Env+SerDe+Hash (payload={payloadSize} B): avg={avgMs:F4} ms/op, alloc={avgAllocBytes:F0} B/op");

            if (payloadSize <= 900)
            {
                Assert.IsLessThan(0.5, avgMs, $"Envelope serialize+deserialize overhead ({avgMs:F4} ms) exceeded NFR-006 0.5 ms target for {payloadSize} B payload.");
                Assert.IsLessThan(8_192.0, avgAllocBytes, $"Envelope serialize+deserialize allocation ({avgAllocBytes:F0} B) exceeded NFR-006 8 KB target for {payloadSize} B payload.");
            }
        }

        // Measure Client MessageDispatcher pipeline overhead (AsyncServiceScope + filters + IConsumer<T>) across 0, 2, 5 filters
        var sample1Kb = new PerfMessage(1, 0, OneKbPayload);
        ReadOnlyMemory<byte> serialized1Kb = serializer.SerializeEnvelope(BuildEnvelope(sample1Kb, reg, serializer));
        int[] filterCounts = [0, 2, 5];

        foreach (int filterCount in filterCounts)
        {
            var services = new ServiceCollection();
            services.AddLogging();
            services.AddSingleton(new PerfCounter());
            services.AddServiceBrokerClient(cfg =>
            {
                cfg.UseBrokerService(opt => opt.ApplicationName = "perf01");
                if (filterCount >= 1)
                {
                    cfg.AddConsumeFilter<NoOpPerfFilter1>();
                }

                if (filterCount >= 2)
                {
                    cfg.AddConsumeFilter<NoOpPerfFilter2>();
                }

                if (filterCount >= 3)
                {
                    cfg.AddConsumeFilter<NoOpPerfFilter3>();
                }

                if (filterCount >= 4)
                {
                    cfg.AddConsumeFilter<NoOpPerfFilter4>();
                }

                if (filterCount >= 5)
                {
                    cfg.AddConsumeFilter<NoOpPerfFilter5>();
                }

                cfg.ReceiveEndpoint("perf-micro", ep => ep.ConfigureConsumer<FastPerfConsumer>());
            });

            await using ServiceProvider sp = services.BuildServiceProvider();
            MessageDispatcher dispatcher = sp.GetRequiredService<MessageDispatcher>();
            ClientEndpointRegistration epReg = sp.GetRequiredService<ClientConfigurationSnapshot>().Endpoints[0];
            var delivery = new ReceivedClientDelivery(
                "d1",
                serialized1Kb,
                new ServiceBrokerReceiveInfo("d1", Guid.NewGuid(), Guid.NewGuid(), 1, "//servicebroker.net/services/perf-micro", "//servicebroker.net/v1/contracts/messaging", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30)),
                ExpectsResponse: false);

            for (int i = 0; i < 100; i++)
            {
                await dispatcher.DispatchAsync(epReg, delivery, TestContext.CancellationToken);
            }

            long dispatchAllocBefore = GC.GetAllocatedBytesForCurrentThread();
            var dispatchSw = Stopwatch.StartNew();
            for (int i = 0; i < 1_000; i++)
            {
                await dispatcher.DispatchAsync(epReg, delivery, TestContext.CancellationToken);
            }

            dispatchSw.Stop();
            long dispatchAllocAfter = GC.GetAllocatedBytesForCurrentThread();
            double avgDispatchMs = dispatchSw.Elapsed.TotalMilliseconds / 1_000;
            double avgDispatchAllocBytes = (double)(dispatchAllocAfter - dispatchAllocBefore) / 1_000;

            TestContext.WriteLine(
                $"[PERF-01] Client Dispatch (1 KB, filters={filterCount}): avg={avgDispatchMs:F4} ms/op, alloc={avgDispatchAllocBytes:F0} B/op");

            Assert.IsLessThan(0.5, avgDispatchMs, $"Client dispatch overhead ({avgDispatchMs:F4} ms, filters={filterCount}) exceeded NFR-006 0.5 ms target.");
            double maxAlloc = filterCount <= 2 ? 8_192.0 : 10_240.0;
            Assert.IsLessThan(maxAlloc, avgDispatchAllocBytes, $"Client dispatch allocation ({avgDispatchAllocBytes:F0} B, filters={filterCount}) exceeded {maxAlloc:F0} B target.");
        }
    }

    [TestMethod]
    public async Task Perf02IdleQueueEndToEndLatencyPercentiles()
    {
        // NFR-004: Idle queue Client -> Service -> SQL -> Service -> Client latency (p50/p95/p99)
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using PerfServerHost server = await PerfServerHost.StartAsync(testDb.ConnectionString, opt => opt.DialogPoolSize = 16, TestContext.CancellationToken);

        var tracker = new LatencyTracker();
        using IHost client = BuildClientHost(server.GrpcAddress, "perf02-client", tracker, cfg =>
        {
            cfg.ReceiveEndpoint("perf-lat", ep =>
            {
                ep.ConcurrencyLimit = 8;
                ep.ConfigureConsumer<LatencyMeasuringConsumer>();
            });
        });

        await client.StartAsync(TestContext.CancellationToken);
        try
        {
            ISendEndpoint ep = await client.Services.GetRequiredService<IBus>().GetSendEndpointAsync("perf-lat", TestContext.CancellationToken);

            // Warmup 15 messages
            for (int i = 0; i < 15; i++)
            {
                tracker.ArmNext();
                await ep.SendAsync(new PerfMessage(i, Stopwatch.GetTimestamp(), OneKbPayload), TestContext.CancellationToken);
                await tracker.WaitNextAsync(TimeSpan.FromSeconds(10), TestContext.CancellationToken);
            }

            tracker.ClearSamples();

            const int samples = 80;
            for (int i = 0; i < samples; i++)
            {
                tracker.ArmNext();
                await ep.SendAsync(new PerfMessage(i, Stopwatch.GetTimestamp(), OneKbPayload), TestContext.CancellationToken);
                await tracker.WaitNextAsync(TimeSpan.FromSeconds(10), TestContext.CancellationToken);
            }

            double[] sorted = tracker.GetSortedLatenciesMs();
            double p50 = Percentile(sorted, 0.50);
            double p95 = Percentile(sorted, 0.95);
            double p99 = Percentile(sorted, 0.99);

            bool strictNfr = IsStrictNfrMode();
            TestContext.WriteLine($"[PERF-02] Idle E2E Latency ({samples} x 1KB, strict={strictNfr}): p50={p50:F2} ms, p95={p95:F2} ms, p99={p99:F2} ms");
            Assert.AreEqual(samples, sorted.Length);
            if (strictNfr)
            {
                Assert.IsLessThan(25.0, p50, $"Strict NFR-004 p50 latency ({p50:F2} ms) exceeded 25 ms.");
                Assert.IsLessThan(50.0, p95, $"Strict NFR-004 p95 latency ({p95:F2} ms) exceeded 50 ms.");
                Assert.IsLessThan(100.0, p99, $"Strict NFR-004 p99 latency ({p99:F2} ms) exceeded 100 ms.");
            }
            else
            {
                Assert.IsLessThan(100.0, p50, $"Idle E2E p50 latency unexpectedly high ({p50:F2} ms).");
                Assert.IsLessThan(250.0, p99, $"Idle E2E p99 latency unexpectedly high ({p99:F2} ms).");
            }
        }
        finally
        {
            await client.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task Perf03SustainedThroughputSingleAndBatchedMode()
    {
        // NFR-005: Sustained throughput comparison Batch=1 (4 workers * 1 credit) vs Batch=10 (4 workers * 10 credits)
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using PerfServerHost server = await PerfServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.DialogPoolSize = 32;
                opt.MaxTotalSqlReceiveWorkers = 48;
            },
            TestContext.CancellationToken);

        const int messageCount = 1_000;
        double batch1Rate = await MeasureThroughputAsync(server, "perf-tp-b1", batchSize: 1, concurrency: 4, messageCount, TestContext.CancellationToken);
        double batch10Rate = await MeasureThroughputAsync(server, "perf-tp-b10", batchSize: 10, concurrency: 40, messageCount, TestContext.CancellationToken);

        bool strictNfr = IsStrictNfrMode();
        TestContext.WriteLine($"[PERF-03] Throughput ({messageCount} x 1KB, strict={strictNfr}): Batch=1 => {batch1Rate:F1} msg/s | Batch=10 => {batch10Rate:F1} msg/s");
        Assert.IsGreaterThan(batch1Rate, batch10Rate, $"Batch=10 throughput ({batch10Rate:F1} msg/s) must beat Batch=1 ({batch1Rate:F1} msg/s).");
        if (strictNfr)
        {
            Assert.IsGreaterThanOrEqualTo(500.0, batch1Rate, $"Strict NFR-005 Batch=1 throughput ({batch1Rate:F1} msg/s) below 500 msg/s.");
            Assert.IsGreaterThanOrEqualTo(2_000.0, batch10Rate, $"Strict NFR-005 Batch=10 throughput ({batch10Rate:F1} msg/s) below 2000 msg/s.");
        }
        else
        {
            Assert.IsGreaterThan(50.0, batch1Rate, "Batch=1 throughput unexpectedly low.");
            Assert.IsGreaterThan(50.0, batch10Rate, "Batch=10 throughput unexpectedly low.");
        }
    }

    [TestMethod]
    public async Task Perf04MulticastPubSubFanOutEfficiency()
    {
        // SPEC-09 §7.2: 1 -> 5 subscriber Pub/Sub fan-out using single native SQL multicast SEND per event
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using PerfServerHost server = await PerfServerHost.StartAsync(testDb.ConnectionString, opt => opt.DialogPoolSize = 16, TestContext.CancellationToken);

        const int subscriberCount = 5;
        const int eventCount = 100;
        var counter = new PerfCounter(targetCount: subscriberCount * eventCount);

        using IHost client = BuildClientHost(server.GrpcAddress, "perf04-pubsub", counter, cfg =>
        {
            for (int s = 1; s <= subscriberCount; s++)
            {
                cfg.ReceiveEndpoint($"perf-sub-{s}", ep =>
                {
                    ep.ConcurrencyLimit = 4;
                    ep.ReceiveBatchSize = 5;
                    ep.ConfigureConsumer<FastPerfConsumer>();
                });
            }
        });

        await client.StartAsync(TestContext.CancellationToken);
        try
        {
            IBus bus = client.Services.GetRequiredService<IBus>();
            MulticastPublishEndpoint multicast = server.Services.GetRequiredService<MulticastPublishEndpoint>();
            long sqlSendsBefore = multicast.MulticastSqlSendCount;

            var sw = Stopwatch.StartNew();
            for (int i = 0; i < eventCount; i++)
            {
                await bus.PublishAsync(new PerfMessage(i, 0, OneKbPayload), TestContext.CancellationToken);
            }

            await counter.AllDone.Task.WaitAsync(TimeSpan.FromSeconds(30), TestContext.CancellationToken);
            sw.Stop();

            long sqlSendsDelta = multicast.MulticastSqlSendCount - sqlSendsBefore;
            TestContext.WriteLine($"[PERF-04] Multicast 1->{subscriberCount} ({eventCount} events = {subscriberCount * eventCount} deliveries) in {sw.Elapsed.TotalMilliseconds:F0} ms using {sqlSendsDelta} SQL multicast SENDs");

            Assert.AreEqual(eventCount, sqlSendsDelta, "Each 5-subscriber event must execute exactly 1 native SQL multicast SEND.");
            Assert.AreEqual(subscriberCount * eventCount, counter.Count);
        }
        finally
        {
            await client.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task Perf05HorizontalScaleOutOneVsFourClientHosts()
    {
        // NFR-007: Scaling from 1 to 4 independent Client hosts with 10ms simulated handler latency
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using PerfServerHost server = await PerfServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.DialogPoolSize = 32;
                opt.MaxTotalSqlReceiveWorkers = 48;
            },
            TestContext.CancellationToken);

        const int msgCount = 160;
        double rate1Host = await MeasureScaleOutAsync(server.GrpcAddress, "perf-scale-1", hostCount: 1, concurrencyPerHost: 2, handlerDelayMs: 10, msgCount, TestContext.CancellationToken);
        double rate4Hosts = await MeasureScaleOutAsync(server.GrpcAddress, "perf-scale-4", hostCount: 4, concurrencyPerHost: 2, handlerDelayMs: 10, msgCount, TestContext.CancellationToken);
        double speedup = rate4Hosts / rate1Host;

        bool strictNfr = IsStrictNfrMode();
        double minSpeedup = strictNfr ? 3.0 : 2.0;
        TestContext.WriteLine($"[PERF-05] Scale-Out (10ms handler, {msgCount} msgs, strict={strictNfr}): 1 host={rate1Host:F1} msg/s | 4 hosts={rate4Hosts:F1} msg/s | speedup={speedup:F2}x");
        Assert.IsGreaterThanOrEqualTo(minSpeedup, speedup, $"Expected >= {minSpeedup:F1}x horizontal scale-out from 1 to 4 client hosts (actual: {speedup:F2}x).");
    }

    [TestMethod]
    public async Task Perf06IdleResourceUtilizationZeroClientsAndActiveWaitfor()
    {
        // NFR-008: 0 clients => 0 SQL receive round-trips/sec; active 8 workers with 5s WAITFOR => <= 1.6 RT/s
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using PerfServerHost server = await PerfServerHost.StartAsync(
            testDb.ConnectionString,
            opt => opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(5),
            TestContext.CancellationToken);

        BrokerEngine engine = server.Services.GetRequiredService<BrokerEngine>();
        IReceiveEndpointDiagnostics receiveDiagnostics = server.Services.GetRequiredService<IReceiveEndpointDiagnostics>();
        await engine.RegisterEndpointAsync("perf-idle", cancellationToken: TestContext.CancellationToken);

        // 1. With 0 connected clients -> 0 active SQL workers, 0 SQL receive round-trips, and 0 receive batches over 2 seconds
        await Task.Delay(TimeSpan.FromSeconds(2), TestContext.CancellationToken);
        Assert.AreEqual(0L, receiveDiagnostics.ActiveSqlWorkerCount, "Zero connected clients must hold 0 active SQL receive workers (NFR-008).");
        Assert.AreEqual(0L, receiveDiagnostics.TotalSqlReceiveRoundTrips, "Zero connected clients must execute 0 SQL receive round-trips (NFR-008).");
        Assert.AreEqual(0L, receiveDiagnostics.GetReceiveBatchCount("perf-idle"));

        // 2. With 1 client advertising ConcurrencyLimit=8 and 5s WAITFOR on empty queue observed over 6s (> 1 full WAITFOR cycle)
        var counter = new PerfCounter();
        using IHost client = BuildClientHost(server.GrpcAddress, "perf06-idle", counter, cfg =>
        {
            cfg.ReceiveEndpoint("perf-idle", ep =>
            {
                ep.ConcurrencyLimit = 8;
                ep.ReceiveWaitTimeout = TimeSpan.FromSeconds(5);
                ep.ConfigureConsumer<FastPerfConsumer>();
            });
        });

        await client.StartAsync(TestContext.CancellationToken);
        try
        {
            DateTimeOffset workerDeadline = DateTimeOffset.UtcNow.AddSeconds(5);
            while (receiveDiagnostics.ActiveSqlWorkerCount < 8 && DateTimeOffset.UtcNow < workerDeadline)
            {
                await Task.Delay(25, TestContext.CancellationToken);
            }

            Assert.AreEqual(8L, receiveDiagnostics.ActiveSqlWorkerCount);
            await Task.Delay(TimeSpan.FromMilliseconds(200), TestContext.CancellationToken);

            long rtBefore = receiveDiagnostics.TotalSqlReceiveRoundTrips;
            var sw = Stopwatch.StartNew();
            await Task.Delay(TimeSpan.FromSeconds(6), TestContext.CancellationToken);
            sw.Stop();

            long rtDelta = receiveDiagnostics.TotalSqlReceiveRoundTrips - rtBefore;
            double rtPerSec = rtDelta / sw.Elapsed.TotalSeconds;
            const double maxAllowedRtPerSec = (8.0 / 5.0) * 1.25;

            Assert.AreEqual(8L, receiveDiagnostics.ActiveSqlWorkerCount);
            Assert.AreEqual(0L, receiveDiagnostics.GetReceiveBatchCount("perf-idle"));
            Assert.IsGreaterThanOrEqualTo(8L, rtDelta, "Expected > 1 full 5s WAITFOR timeout cycle across 8 workers during 6s observation.");
            Assert.IsLessThanOrEqualTo(maxAllowedRtPerSec, rtPerSec, $"Idle WAITFOR round-trips/sec ({rtPerSec:F2}) exceeded NFR-008 ceiling ({maxAllowedRtPerSec:F2}).");
            TestContext.WriteLine($"[PERF-06] Idle check OK: 0-client RT=0, 8-worker WAITFOR(5s) delta={rtDelta} in {sw.Elapsed.TotalSeconds:F2}s ({rtPerSec:F2} RT/s <= {maxAllowedRtPerSec:F2})");
        }
        finally
        {
            await client.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task Perf07DialogRecyclingSoakVerifiesBoundedConversationEndpointsAndFlatMemory()
    {
        // NFR-002 & NFR-018: Soak with dialog rotation ON verifying bounded sys.conversation_endpoints & flat Gen2 heap
        int soakCount = int.TryParse(Environment.GetEnvironmentVariable("SERVICEBROKER_SOAK_MESSAGE_COUNT"), CultureInfo.InvariantCulture, out int configured)
            ? Math.Clamp(configured, 500, 100_000)
            : 2_000;

        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using PerfServerHost server = await PerfServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.DialogPoolSize = 8;
                opt.MaxMessagesPerDialog = 125;
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
            },
            TestContext.CancellationToken);

        var counter = new PerfCounter(targetCount: soakCount);
        using IHost client = BuildClientHost(server.GrpcAddress, "perf07-soak", counter, cfg =>
        {
            cfg.ReceiveEndpoint("perf-soak", ep =>
            {
                ep.ConcurrencyLimit = 8;
                ep.ReceiveBatchSize = 10;
                ep.ConfigureConsumer<FastPerfConsumer>();
            });
        });

        await client.StartAsync(TestContext.CancellationToken);
        try
        {
            ISendEndpoint ep = await client.Services.GetRequiredService<IBus>().GetSendEndpointAsync("perf-soak", TestContext.CancellationToken);

            GC.Collect(2, GCCollectionMode.Forced, blocking: true, compacting: true);
            long memBefore = GC.GetTotalMemory(forceFullCollection: true);

            var sw = Stopwatch.StartNew();
            const int batchSize = 50;
            for (int sent = 0; sent < soakCount; sent += batchSize)
            {
                int count = Math.Min(batchSize, soakCount - sent);
                PerfMessage[] batch = Enumerable.Range(sent, count).Select(i => new PerfMessage(i, 0, OneKbPayload)).ToArray();
                await ep.SendBatchAsync(batch, cancellationToken: TestContext.CancellationToken);
            }

            await counter.AllDone.Task.WaitAsync(TimeSpan.FromSeconds(90), TestContext.CancellationToken);
            sw.Stop();

            // Allow InitiatorBusCleanerWorker a moment to finalize retired EndDialog handshakes
            await Task.Delay(TimeSpan.FromSeconds(1), TestContext.CancellationToken);

            GC.Collect(2, GCCollectionMode.Forced, blocking: true, compacting: true);
            long memAfter = GC.GetTotalMemory(forceFullCollection: true);
            double memDeltaMb = (memAfter - memBefore) / (1024.0 * 1024.0);

            int openEndpoints;
            await using (var conn = new SqlConnection(testDb.ConnectionString))
            {
                await conn.OpenAsync(TestContext.CancellationToken);
                await using var cmd = new SqlCommand(
                    "SELECT COUNT(*) FROM sys.conversation_endpoints WHERE state IN ('SO', 'CO', 'DI', 'DO');",
                    conn);
                openEndpoints = Convert.ToInt32(await cmd.ExecuteScalarAsync(TestContext.CancellationToken), CultureInfo.InvariantCulture);
            }

            long rotations = server.Services.GetRequiredService<IDialogPool>().RotationCount;
            TestContext.WriteLine(
                $"[PERF-07] Soak {soakCount} msgs in {sw.Elapsed.TotalSeconds:F2}s ({soakCount / sw.Elapsed.TotalSeconds:F1} msg/s) | rotations={rotations} | open sys.conversation_endpoints={openEndpoints} | heap delta={memDeltaMb:F2} MiB");

            Assert.IsGreaterThanOrEqualTo(8L, rotations, "Expected multiple dialog rotations during soak.");
            Assert.IsLessThanOrEqualTo(64, openEndpoints, $"Open sys.conversation_endpoints ({openEndpoints}) must stay bounded O(Endpoints * DialogPoolSize * 2) (NFR-002).");
            Assert.IsLessThan(64.0, memDeltaMb, $"Managed heap growth ({memDeltaMb:F2} MiB) exceeded flat soak envelope (NFR-018).");
        }
        finally
        {
            await client.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task Perf08RequestResponseLatencyAndThroughput()
    {
        // Baseline/comparison benchmark for Request/Response latency (p50/p95/p99) and throughput.
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using PerfServerHost server = await PerfServerHost.StartAsync(testDb.ConnectionString, opt => opt.DialogPoolSize = 16, TestContext.CancellationToken);

        var counter = new PerfCounter();
        using IHost client = BuildClientHost(server.GrpcAddress, "perf08-reqrep", counter, cfg =>
        {
            cfg.ReceiveEndpoint("perf-req", ep =>
            {
                ep.ConcurrencyLimit = 8;
                ep.ConfigureConsumer<PerfEchoRequestConsumer>();
            });
        });

        await client.StartAsync(TestContext.CancellationToken);
        try
        {
            IRequestClient<PerfEchoRequest> reqClient = client.Services
                .GetRequiredService<IBus>()
                .CreateRequestClient<PerfEchoRequest>("perf-req", TimeSpan.FromSeconds(10));

            for (int i = 0; i < 15; i++)
            {
                _ = await reqClient.GetResponseAsync<PerfEchoResponse>(new PerfEchoRequest(i, OneKbPayload), TestContext.CancellationToken);
            }

            const int samples = 100;
            var latenciesMs = new double[samples];
            var totalSw = Stopwatch.StartNew();
            for (int i = 0; i < samples; i++)
            {
                long start = Stopwatch.GetTimestamp();
                Response<PerfEchoResponse> reply = await reqClient
                    .GetResponseAsync<PerfEchoResponse>(new PerfEchoRequest(i, OneKbPayload), TestContext.CancellationToken);
                latenciesMs[i] = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
                Assert.AreEqual(i, reply.Message.Sequence);
            }

            totalSw.Stop();
            Array.Sort(latenciesMs);
            double p50 = Percentile(latenciesMs, 0.50);
            double p95 = Percentile(latenciesMs, 0.95);
            double p99 = Percentile(latenciesMs, 0.99);
            double reqPerSec = samples / totalSw.Elapsed.TotalSeconds;

            TestContext.WriteLine($"[PERF-08] Request/Response ({samples} x 1KB): p50={p50:F2} ms, p95={p95:F2} ms, p99={p99:F2} ms, throughput={reqPerSec:F1} req/s");
            Assert.IsLessThan(200.0, p50, $"Request/Response p50 latency unexpectedly high ({p50:F2} ms).");
        }
        finally
        {
            await client.StopAsync(CancellationToken.None);
        }
    }

    private static async Task<double> MeasureThroughputAsync(
        PerfServerHost server,
        string endpointName,
        int batchSize,
        int concurrency,
        int messageCount,
        CancellationToken ct)
    {
        await server.Services.GetRequiredService<BrokerEngine>()
            .RegisterEndpointAsync(endpointName, cancellationToken: ct);

        using IHost producer = BuildClientHost(server.GrpcAddress, $"tp-pub-{endpointName}", new PerfCounter(), static _ => { });
        await producer.StartAsync(ct);
        try
        {
            ISendEndpoint ep = await producer.Services.GetRequiredService<IBus>().GetSendEndpointAsync(endpointName, ct);
            const int sendChunk = 100;
            for (int sent = 0; sent < messageCount; sent += sendChunk)
            {
                int take = Math.Min(sendChunk, messageCount - sent);
                PerfMessage[] chunk = Enumerable.Range(sent, take).Select(i => new PerfMessage(i, 0, OneKbPayload)).ToArray();
                await ep.SendBatchAsync(chunk, cancellationToken: ct);
            }
        }
        finally
        {
            await producer.StopAsync(CancellationToken.None);
        }

        var counter = new PerfCounter(targetCount: messageCount);
        using IHost client = BuildClientHost(server.GrpcAddress, $"tp-{endpointName}", counter, cfg =>
        {
            cfg.ReceiveEndpoint(endpointName, ep =>
            {
                ep.ConcurrencyLimit = concurrency;
                ep.ReceiveBatchSize = batchSize;
                ep.ConfigureConsumer<FastPerfConsumer>();
            });
        });

        var sw = Stopwatch.StartNew();
        await client.StartAsync(ct);
        try
        {
            await counter.AllDone.Task.WaitAsync(TimeSpan.FromSeconds(60), ct);
            sw.Stop();
            return messageCount / sw.Elapsed.TotalSeconds;
        }
        finally
        {
            await client.StopAsync(CancellationToken.None);
        }
    }

    private static async Task<double> MeasureScaleOutAsync(
        Uri grpcAddress,
        string endpointName,
        int hostCount,
        int concurrencyPerHost,
        int handlerDelayMs,
        int messageCount,
        CancellationToken ct)
    {
        var counter = new PerfCounter(targetCount: messageCount, handlerDelayMs: handlerDelayMs);
        var hosts = new List<IHost>(hostCount);

        for (int h = 0; h < hostCount; h++)
        {
            IHost host = BuildClientHost(grpcAddress, $"scale-{endpointName}-{h}", counter, cfg =>
            {
                cfg.ReceiveEndpoint(endpointName, ep =>
                {
                    ep.ConcurrencyLimit = concurrencyPerHost;
                    ep.ConfigureConsumer<DelayedPerfConsumer>();
                });
            });
            await host.StartAsync(ct);
            hosts.Add(host);
        }

        try
        {
            ISendEndpoint ep = await hosts[0].Services.GetRequiredService<IBus>().GetSendEndpointAsync(endpointName, ct);

            // Pre-enqueue all messages in batches, then time consumption drain cleanly
            var sw = Stopwatch.StartNew();
            const int chunk = 20;
            for (int i = 0; i < messageCount; i += chunk)
            {
                int take = Math.Min(chunk, messageCount - i);
                PerfMessage[] batch = Enumerable.Range(i, take).Select(n => new PerfMessage(n, 0, OneKbPayload)).ToArray();
                await ep.SendBatchAsync(batch, cancellationToken: ct);
            }

            await counter.AllDone.Task.WaitAsync(TimeSpan.FromSeconds(60), ct);
            sw.Stop();
            return messageCount / sw.Elapsed.TotalSeconds;
        }
        finally
        {
            foreach (IHost host in hosts)
            {
                await host.StopAsync(CancellationToken.None);
                host.Dispose();
            }
        }
    }

    private static IHost BuildClientHost<TState>(
        Uri grpcAddress,
        string appName,
        TState state,
        Action<IServiceBrokerClientConfigurator> configure)
        where TState : class
    {
        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Error);
        builder.Services.AddSingleton(state);
        builder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = grpcAddress;
                opt.ApplicationName = appName;
                opt.ShutdownTimeout = TimeSpan.FromSeconds(5);
            });
            configure(cfg);
        });
        return builder.Build();
    }

    private static MessageEnvelope BuildEnvelope(PerfMessage message, RegisteredMessageType reg, SystemTextJsonMessageSerializer serializer) =>
        new()
        {
            MessageId = Guid.CreateVersion7(),
            MessageType = reg.PrimaryUrn,
            MessageTypes = reg.MessageTypes,
            SentAt = DateTimeOffset.UtcNow,
            SourceService = "perf-bench",
            Payload = serializer.SerializePayload(message, typeof(PerfMessage)),
        };

    private static bool IsStrictNfrMode() =>
        string.Equals(Environment.GetEnvironmentVariable("SERVICEBROKER_PERF_STRICT"), "1", StringComparison.Ordinal);

    private static double Percentile(double[] sorted, double percentile)
    {
        if (sorted.Length == 0)
        {
            return 0;
        }

        int index = (int)Math.Ceiling(percentile * sorted.Length) - 1;
        return sorted[Math.Clamp(index, 0, sorted.Length - 1)];
    }

    private sealed class PerfServerHost : IAsyncDisposable
    {
        private readonly WebApplication _app;

        private PerfServerHost(WebApplication app, Uri grpcAddress)
        {
            _app = app;
            GrpcAddress = grpcAddress;
        }

        public Uri GrpcAddress { get; }
        public IServiceProvider Services => _app.Services;

        public static async Task<PerfServerHost> StartAsync(
            string sqlConnectionString,
            Action<SqlServerTransportOptions> configure,
            CancellationToken ct)
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.SetMinimumLevel(LogLevel.Error);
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
            await app.StartAsync(ct).ConfigureAwait(false);

            IServer server = app.Services.GetRequiredService<IServer>();
            string address = server.Features.Get<IServerAddressesFeature>()!.Addresses.First();
            return new PerfServerHost(app, new Uri(address));
        }

        public async ValueTask DisposeAsync()
        {
            await _app.StopAsync(CancellationToken.None).ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
        }
    }

    [MessageType("urn:message:perf12:perf-message:v1")]
    private sealed record PerfMessage(int Sequence, long SentTimestamp, string Payload);

    [MessageType("urn:message:perf12:echo-request:v1")]
    private sealed record PerfEchoRequest(int Sequence, string Payload);

    [MessageType("urn:message:perf12:echo-response:v1")]
    private sealed record PerfEchoResponse(int Sequence, string Payload);

    private sealed class PerfCounter(int targetCount = int.MaxValue, int handlerDelayMs = 0)
    {
        private int _count;
        public int Count => Volatile.Read(ref _count);
        public int HandlerDelayMs { get; } = handlerDelayMs;
        public TaskCompletionSource AllDone { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Record()
        {
            if (Interlocked.Increment(ref _count) >= targetCount)
            {
                AllDone.TrySetResult();
            }
        }
    }

    private sealed class LatencyTracker
    {
        private readonly ConcurrentQueue<double> _samples = new();
        private TaskCompletionSource _next = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void ArmNext() => _next = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        public Task WaitNextAsync(TimeSpan timeout, CancellationToken ct) => _next.Task.WaitAsync(timeout, ct);
        public void ClearSamples()
        {
            while (_samples.TryDequeue(out _))
            {
            }
        }

        public void Record(long sentTimestamp)
        {
            double ms = Stopwatch.GetElapsedTime(sentTimestamp).TotalMilliseconds;
            _samples.Enqueue(ms);
            _next.TrySetResult();
        }

        public double[] GetSortedLatenciesMs()
        {
            double[] arr = [.. _samples];
            Array.Sort(arr);
            return arr;
        }
    }

    private sealed class NoOpPerfFilter1 : IConsumeFilter
    {
        public Task InvokeAsync(ConsumeContext context, Func<ConsumeContext, CancellationToken, Task> next, CancellationToken cancellationToken = default) =>
            next(context, cancellationToken);
    }

    private sealed class NoOpPerfFilter2 : IConsumeFilter
    {
        public Task InvokeAsync(ConsumeContext context, Func<ConsumeContext, CancellationToken, Task> next, CancellationToken cancellationToken = default) =>
            next(context, cancellationToken);
    }

    private sealed class NoOpPerfFilter3 : IConsumeFilter
    {
        public Task InvokeAsync(ConsumeContext context, Func<ConsumeContext, CancellationToken, Task> next, CancellationToken cancellationToken = default) =>
            next(context, cancellationToken);
    }

    private sealed class NoOpPerfFilter4 : IConsumeFilter
    {
        public Task InvokeAsync(ConsumeContext context, Func<ConsumeContext, CancellationToken, Task> next, CancellationToken cancellationToken = default) =>
            next(context, cancellationToken);
    }

    private sealed class NoOpPerfFilter5 : IConsumeFilter
    {
        public Task InvokeAsync(ConsumeContext context, Func<ConsumeContext, CancellationToken, Task> next, CancellationToken cancellationToken = default) =>
            next(context, cancellationToken);
    }

    private sealed class FastPerfConsumer(PerfCounter counter) : IConsumer<PerfMessage>
    {
        public Task ConsumeAsync(ConsumeContext<PerfMessage> context, CancellationToken cancellationToken = default)
        {
            counter.Record();
            return Task.CompletedTask;
        }
    }

    private sealed class DelayedPerfConsumer(PerfCounter counter) : IConsumer<PerfMessage>
    {
        public async Task ConsumeAsync(ConsumeContext<PerfMessage> context, CancellationToken cancellationToken = default)
        {
            if (counter.HandlerDelayMs > 0)
            {
                await Task.Delay(counter.HandlerDelayMs, cancellationToken).ConfigureAwait(false);
            }

            counter.Record();
        }
    }

    private sealed class LatencyMeasuringConsumer(LatencyTracker tracker) : IConsumer<PerfMessage>
    {
        public Task ConsumeAsync(ConsumeContext<PerfMessage> context, CancellationToken cancellationToken = default)
        {
            tracker.Record(context.Message.SentTimestamp);
            return Task.CompletedTask;
        }
    }

    private sealed class PerfEchoRequestConsumer : IConsumer<PerfEchoRequest>
    {
        public Task ConsumeAsync(ConsumeContext<PerfEchoRequest> context, CancellationToken cancellationToken = default) =>
            context.RespondAsync(new PerfEchoResponse(context.Message.Sequence, context.Message.Payload), cancellationToken);
    }
}
