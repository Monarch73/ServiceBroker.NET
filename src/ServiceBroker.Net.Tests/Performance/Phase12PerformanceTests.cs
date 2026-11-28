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
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Client.Transport;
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
        var sample = new PerfMessage(1, 0, OneKbPayload);

        // Warmup
        for (int i = 0; i < 200; i++)
        {
            MessageEnvelope env = BuildEnvelope(sample, reg, serializer);
            ReadOnlyMemory<byte> bytes = serializer.SerializeEnvelope(env);
            MessageEnvelope roundTripped = serializer.DeserializeEnvelope(bytes);
            _ = serializer.DeserializePayload(roundTripped.Payload, typeof(PerfMessage));
            _ = PartitionKeyHasher.ComputeSlot("order-42", 16);
        }

        const int iterations = 2_000;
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

        // Also measure Client MessageDispatcher pipeline overhead (AsyncServiceScope + filter + IConsumer<T>)
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(new PerfCounter());
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt => opt.ApplicationName = "perf01");
            cfg.AddConsumeFilter<NoOpPerfFilter>();
            cfg.ReceiveEndpoint("perf-micro", ep => ep.ConfigureConsumer<FastPerfConsumer>());
        });

        await using ServiceProvider sp = services.BuildServiceProvider();
        MessageDispatcher dispatcher = sp.GetRequiredService<MessageDispatcher>();
        ClientEndpointRegistration epReg = sp.GetRequiredService<ClientConfigurationSnapshot>().Endpoints[0];
        ReadOnlyMemory<byte> serializedBytes = serializer.SerializeEnvelope(BuildEnvelope(sample, reg, serializer));
        var delivery = new ReceivedClientDelivery(
            "d1",
            serializedBytes,
            new ServiceBrokerReceiveInfo("d1", Guid.NewGuid(), Guid.NewGuid(), 1, "//servicebroker.net/services/perf-micro", "//servicebroker.net/v1/contracts/messaging", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30)),
            ExpectsResponse: false);

        for (int i = 0; i < 100; i++)
        {
            await dispatcher.DispatchAsync(epReg, delivery, TestContext.CancellationToken);
        }

        var dispatchSw = Stopwatch.StartNew();
        for (int i = 0; i < 1_000; i++)
        {
            await dispatcher.DispatchAsync(epReg, delivery, TestContext.CancellationToken);
        }

        dispatchSw.Stop();
        double avgDispatchMs = dispatchSw.Elapsed.TotalMilliseconds / 1_000;

        TestContext.WriteLine(
            $"[PERF-01] Env+SerDe+Hash: avg={avgMs:F4} ms/op, alloc={avgAllocBytes:F0} B/op | Client Dispatch (scope+filter): avg={avgDispatchMs:F4} ms/op");

        Assert.IsLessThan(0.5, avgMs, $"Envelope serialize+deserialize overhead ({avgMs:F4} ms) exceeded NFR-006 0.5 ms target.");
        Assert.IsLessThan(8_192.0, avgAllocBytes, $"Envelope serialize+deserialize allocation ({avgAllocBytes:F0} B) exceeded NFR-006 8 KB target.");
        Assert.IsLessThan(0.5, avgDispatchMs, $"Client dispatch overhead ({avgDispatchMs:F4} ms) exceeded NFR-006 0.5 ms target.");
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

            TestContext.WriteLine($"[PERF-02] Idle E2E Latency ({samples} x 1KB, WSL/Docker): p50={p50:F2} ms, p95={p95:F2} ms, p99={p99:F2} ms");
            Assert.AreEqual(samples, sorted.Length);
            Assert.IsLessThan(100.0, p50, $"Idle E2E p50 latency unexpectedly high ({p50:F2} ms).");
            Assert.IsLessThan(250.0, p99, $"Idle E2E p99 latency unexpectedly high ({p99:F2} ms).");
        }
        finally
        {
            await client.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task Perf03SustainedThroughputSingleAndBatchedMode()
    {
        // NFR-005: Sustained throughput comparison Batch=1 vs Batch=10 (ConcurrencyLimit=8)
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using PerfServerHost server = await PerfServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.DialogPoolSize = 16;
                opt.MaxTotalSqlReceiveWorkers = 32;
            },
            TestContext.CancellationToken);

        const int messageCount = 500;
        double batch1Rate = await MeasureThroughputAsync(server.GrpcAddress, "perf-tp-b1", batchSize: 1, concurrency: 8, messageCount, TestContext.CancellationToken);
        double batch10Rate = await MeasureThroughputAsync(server.GrpcAddress, "perf-tp-b10", batchSize: 10, concurrency: 8, messageCount, TestContext.CancellationToken);

        TestContext.WriteLine($"[PERF-03] Throughput ({messageCount} x 1KB): Batch=1 => {batch1Rate:F1} msg/s | Batch=10 => {batch10Rate:F1} msg/s");
        Assert.IsGreaterThan(50.0, batch1Rate, "Batch=1 throughput unexpectedly low.");
        Assert.IsGreaterThan(50.0, batch10Rate, "Batch=10 throughput unexpectedly low.");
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

        TestContext.WriteLine($"[PERF-05] Scale-Out (10ms handler, {msgCount} msgs): 1 host={rate1Host:F1} msg/s | 4 hosts={rate4Hosts:F1} msg/s | speedup={speedup:F2}x");
        Assert.IsGreaterThanOrEqualTo(2.0, speedup, $"Expected >= 2.0x horizontal scale-out from 1 to 4 client hosts (actual: {speedup:F2}x).");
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
        EndpointReceiveCoordinator coordinator = server.Services.GetRequiredService<EndpointReceiveCoordinator>();
        await engine.RegisterEndpointAsync("perf-idle", cancellationToken: TestContext.CancellationToken);

        // 1. With 0 connected clients -> 0 active SQL workers and 0 receive batches over 2 seconds
        await Task.Delay(TimeSpan.FromSeconds(2), TestContext.CancellationToken);
        Assert.AreEqual(0L, coordinator.ActiveSqlWorkerCount, "Zero connected clients must hold 0 active SQL receive workers (NFR-008).");
        Assert.AreEqual(0L, coordinator.GetReceiveBatchCount("perf-idle"));

        // 2. With 1 client advertising ConcurrencyLimit=8 and 5s WAITFOR on empty queue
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
            await Task.Delay(TimeSpan.FromSeconds(3), TestContext.CancellationToken);
            Assert.AreEqual(8L, coordinator.ActiveSqlWorkerCount);
            Assert.AreEqual(0L, coordinator.GetReceiveBatchCount("perf-idle"));
            TestContext.WriteLine($"[PERF-06] Idle check OK: 0-client workers=0, 8-credit WAITFOR(5s) active workers={coordinator.ActiveSqlWorkerCount}");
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

            long rotations = server.Services.GetRequiredService<BrokerEngine>().DialogPool.RotationCount;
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

    private static async Task<double> MeasureThroughputAsync(
        Uri grpcAddress,
        string endpointName,
        int batchSize,
        int concurrency,
        int messageCount,
        CancellationToken ct)
    {
        var counter = new PerfCounter(targetCount: messageCount);
        using IHost client = BuildClientHost(grpcAddress, $"tp-{endpointName}", counter, cfg =>
        {
            cfg.ReceiveEndpoint(endpointName, ep =>
            {
                ep.ConcurrencyLimit = concurrency;
                ep.ReceiveBatchSize = batchSize;
                ep.ConfigureConsumer<FastPerfConsumer>();
            });
        });

        await client.StartAsync(ct);
        try
        {
            ISendEndpoint ep = await client.Services.GetRequiredService<IBus>().GetSendEndpointAsync(endpointName, ct);
            var sw = Stopwatch.StartNew();

            const int sendChunk = 25;
            for (int sent = 0; sent < messageCount; sent += sendChunk)
            {
                int take = Math.Min(sendChunk, messageCount - sent);
                PerfMessage[] chunk = Enumerable.Range(sent, take).Select(i => new PerfMessage(i, 0, OneKbPayload)).ToArray();
                await ep.SendBatchAsync(chunk, cancellationToken: ct);
            }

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

    private sealed class NoOpPerfFilter : IConsumeFilter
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
}
