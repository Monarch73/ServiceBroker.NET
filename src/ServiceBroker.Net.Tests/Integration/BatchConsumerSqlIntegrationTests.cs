using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using Grpc.Core;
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
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Health;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Tests.Fixtures;

namespace ServiceBroker.Net.Tests.Integration;

/// <summary>
/// Feature #12 Wave 5 real SQL Server Testcontainers integration tests verifying batch consumption
/// (<see cref="IConsumer{TMessage}"/> for <see cref="Batch{TMessage}"/>) across unordered pooled dialogs,
/// single <c>PartitionKey</c> FIFO ordering, partial tail <c>TimeLimit</c> flush, graceful shutdown flush,
/// abrupt mid-batch consumer termination with zero committed loss, terminal batch failure DLQ + atomic
/// <c>Fault&lt;T&gt;</c> publishing, and server credit-limit rejection.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed class BatchConsumerSqlIntegrationTests
{
    private const string UnorderedEndpoint = "f12-batch-unordered";
    private const string PartitionedEndpoint = "f12-batch-partitioned";
    private const string TailEndpoint = "f12-batch-tail";
    private const string ShutdownEndpoint = "f12-batch-shutdown";
    private const string CrashEndpoint = "f12-batch-crash";
    private const string FailingEndpoint = "f12-batch-failing";
    private const string FaultsEndpoint = "f12-batch-faults";
    private const string CreditLimitEndpoint = "f12-batch-credit-limit";

    private const string UnorderedItemUrn = "urn:message:f12:unordered-batch-item:v1";
    private const string PartitionedItemUrn = "urn:message:f12:partitioned-batch-item:v1";
    private const string TailItemUrn = "urn:message:f12:tail-batch-item:v1";
    private const string ShutdownItemUrn = "urn:message:f12:shutdown-batch-item:v1";
    private const string CrashItemUrn = "urn:message:f12:crash-batch-item:v1";
    private const string FailingItemUrn = "urn:message:f12:failing-batch-item:v1";
    private const string CreditLimitItemUrn = "urn:message:f12:credit-limit-batch-item:v1";

    private static readonly int[] Expected200Sequences = [.. Enumerable.Range(0, 200)];
    private static readonly int[] Expected37Sequences = [.. Enumerable.Range(0, 37)];
    private static readonly int[] Expected10Sequences = [.. Enumerable.Range(0, 10)];
    private static readonly int[] Expected25Sequences = [.. Enumerable.Range(0, 25)];
    private static readonly int[] Expected5Sequences = [.. Enumerable.Range(0, 5)];

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task Unordered200Messages_DeliversEightBatchesOf25WithMessageLimitMode()
    {
        const int totalMessages = 200;
        const int batchSize = 25;

        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using BatchSqlTestServerHost server = await BatchSqlTestServerHost.StartAsync(
            testDb.ConnectionString,
            static opt =>
            {
                opt.DialogPoolSize = 16;
                opt.MaxClientCreditsPerStream = 256;
                opt.Endpoints.Add(new EndpointTopologyDefinition(UnorderedEndpoint));
            },
            ct);

        using (IHost senderHost = BuildClientHost(server.GrpcAddress, "f12-unordered-sender", "f12-unordered-sender-1", static _ => { }))
        {
            await senderHost.StartAsync(ct);
            try
            {
                IBus bus = senderHost.Services.GetRequiredService<IBus>();
                ISendEndpoint target = await bus.GetSendEndpointAsync(UnorderedEndpoint, ct);
                UnorderedBatchItem[] messages = [.. Enumerable.Range(0, totalMessages).Select(static i => new UnorderedBatchItem(i))];
                await target.SendBatchAsync(messages, cancellationToken: ct);
            }
            finally
            {
                await senderHost.StopAsync(CancellationToken.None);
            }
        }

        var capture = new BatchCaptureState(totalMessages);
        HostApplicationBuilder consumerBuilder = CreateClientBuilder(
            server.GrpcAddress,
            "f12-unordered-consumer",
            "f12-unordered-consumer-1",
            cfg => cfg.ReceiveEndpoint(UnorderedEndpoint, ep =>
            {
                ep.ConfigureBatchConsumer<UnorderedBatchConsumer, UnorderedBatchItem>(static batch =>
                {
                    batch.MessageLimit = batchSize;
                    batch.TimeLimit = TimeSpan.FromSeconds(30);
                    batch.ConcurrencyLimit = 1;
                });
            }));
        consumerBuilder.Services.AddSingleton(capture);

        using IHost consumerHost = consumerBuilder.Build();
        await consumerHost.StartAsync(ct);
        try
        {
            await capture.AllReceived.Task.WaitAsync(TimeSpan.FromSeconds(90), ct);

            EndpointTopologyModel topology = FindEndpoint(server.TopologyModel, UnorderedEndpoint);
            await WaitUntilAsync(
                async () => await CountQueueRowsAsync(testDb.ConnectionString, server.TopologyModel.SchemaName, topology.QueueName, ct) == 0,
                TimeSpan.FromSeconds(30),
                "Unordered batch queue drained cleanly",
                ct);

            List<RecordedBatch> batches = capture.Snapshot();
            Assert.HasCount(8, batches, "Expected exactly 8 batches of 25 for 200 messages.");
            foreach (RecordedBatch batch in batches)
            {
                Assert.HasCount(batchSize, batch.Sequences);
                Assert.AreEqual(BatchCompletionMode.MessageLimit, batch.Mode);
            }

            int[] allSequences = [.. batches.SelectMany(static b => b.Sequences).Order()];
            CollectionAssert.AreEqual(Expected200Sequences, allSequences);
        }
        finally
        {
            await consumerHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task Partitioned200Messages_SinglePartitionKey_DeliversStrictFifoEightBatchesOf25()
    {
        const int totalMessages = 200;
        const int batchSize = 25;
        const string partitionKey = "tenant-fifo-01";

        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using BatchSqlTestServerHost server = await BatchSqlTestServerHost.StartAsync(
            testDb.ConnectionString,
            static opt =>
            {
                opt.DialogPoolSize = 16;
                opt.MaxClientCreditsPerStream = 256;
                opt.Endpoints.Add(new EndpointTopologyDefinition(PartitionedEndpoint));
            },
            ct);

        using (IHost senderHost = BuildClientHost(server.GrpcAddress, "f12-partitioned-sender", "f12-partitioned-sender-1", static _ => { }))
        {
            await senderHost.StartAsync(ct);
            try
            {
                IBus bus = senderHost.Services.GetRequiredService<IBus>();
                ISendEndpoint target = await bus.GetSendEndpointAsync(PartitionedEndpoint, ct);
                PartitionedBatchItem[] messages = [.. Enumerable.Range(0, totalMessages).Select(static i => new PartitionedBatchItem(i))];
                await target.SendBatchAsync(
                    messages,
                    static ctx => ctx.PartitionKey = partitionKey,
                    ct);
            }
            finally
            {
                await senderHost.StopAsync(CancellationToken.None);
            }
        }

        var capture = new BatchCaptureState(totalMessages);
        HostApplicationBuilder consumerBuilder = CreateClientBuilder(
            server.GrpcAddress,
            "f12-partitioned-consumer",
            "f12-partitioned-consumer-1",
            cfg => cfg.ReceiveEndpoint(PartitionedEndpoint, ep =>
            {
                ep.ConfigureBatchConsumer<PartitionedBatchConsumer, PartitionedBatchItem>(static batch =>
                {
                    batch.MessageLimit = batchSize;
                    batch.TimeLimit = TimeSpan.FromSeconds(30);
                    batch.ConcurrencyLimit = 1;
                });
            }));
        consumerBuilder.Services.AddSingleton(capture);

        using IHost consumerHost = consumerBuilder.Build();
        await consumerHost.StartAsync(ct);
        try
        {
            await capture.AllReceived.Task.WaitAsync(TimeSpan.FromSeconds(90), ct);

            EndpointTopologyModel topology = FindEndpoint(server.TopologyModel, PartitionedEndpoint);
            await WaitUntilAsync(
                async () => await CountQueueRowsAsync(testDb.ConnectionString, server.TopologyModel.SchemaName, topology.QueueName, ct) == 0,
                TimeSpan.FromSeconds(30),
                "Partitioned batch queue drained cleanly",
                ct);

            List<RecordedBatch> batches = capture.Snapshot();
            Assert.HasCount(8, batches, "Expected exactly 8 batches of 25 for 200 partitioned messages.");
            foreach (RecordedBatch batch in batches)
            {
                Assert.HasCount(batchSize, batch.Sequences);
                Assert.AreEqual(BatchCompletionMode.MessageLimit, batch.Mode);
            }

            int[] deliveredOrder = [.. batches.SelectMany(static b => b.Sequences)];
            CollectionAssert.AreEqual(Expected200Sequences, deliveredOrder);
        }
        finally
        {
            await consumerHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task PartialTailTimeLimitFlush_37Messages_Flushes25ByMessageLimitThen12ByTimeLimit()
    {
        const int totalMessages = 37;
        const int batchSize = 25;
        const string partitionKey = "tail-flush-pk";

        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using BatchSqlTestServerHost server = await BatchSqlTestServerHost.StartAsync(
            testDb.ConnectionString,
            static opt => opt.Endpoints.Add(new EndpointTopologyDefinition(TailEndpoint)),
            ct);

        using (IHost senderHost = BuildClientHost(server.GrpcAddress, "f12-tail-sender", "f12-tail-sender-1", static _ => { }))
        {
            await senderHost.StartAsync(ct);
            try
            {
                IBus bus = senderHost.Services.GetRequiredService<IBus>();
                ISendEndpoint target = await bus.GetSendEndpointAsync(TailEndpoint, ct);
                for (int i = 0; i < totalMessages; i++)
                {
                    await target.SendAsync(
                        new TailBatchItem(i),
                        static ctx => ctx.PartitionKey = partitionKey,
                        ct);
                }
            }
            finally
            {
                await senderHost.StopAsync(CancellationToken.None);
            }
        }

        var capture = new BatchCaptureState(totalMessages);
        HostApplicationBuilder consumerBuilder = CreateClientBuilder(
            server.GrpcAddress,
            "f12-tail-consumer",
            "f12-tail-consumer-1",
            cfg => cfg.ReceiveEndpoint(TailEndpoint, ep =>
            {
                ep.ConfigureBatchConsumer<TailBatchConsumer, TailBatchItem>(static batch =>
                {
                    batch.MessageLimit = batchSize;
                    batch.TimeLimit = TimeSpan.FromMilliseconds(500);
                    batch.ConcurrencyLimit = 1;
                });
            }));
        consumerBuilder.Services.AddSingleton(capture);

        using IHost consumerHost = consumerBuilder.Build();
        await consumerHost.StartAsync(ct);
        try
        {
            await capture.AllReceived.Task.WaitAsync(TimeSpan.FromSeconds(20), ct);

            EndpointTopologyModel topology = FindEndpoint(server.TopologyModel, TailEndpoint);
            await WaitUntilAsync(
                async () => await CountQueueRowsAsync(testDb.ConnectionString, server.TopologyModel.SchemaName, topology.QueueName, ct) == 0,
                TimeSpan.FromSeconds(10),
                "Tail batch queue drained cleanly",
                ct);

            List<RecordedBatch> batches = capture.Snapshot();
            Assert.HasCount(2, batches);
            Assert.HasCount(25, batches[0].Sequences);
            Assert.AreEqual(BatchCompletionMode.MessageLimit, batches[0].Mode);
            Assert.HasCount(12, batches[1].Sequences);
            Assert.AreEqual(BatchCompletionMode.TimeLimit, batches[1].Mode);

            int[] deliveredOrder = [.. batches.SelectMany(static b => b.Sequences)];
            CollectionAssert.AreEqual(Expected37Sequences, deliveredOrder);
        }
        finally
        {
            await consumerHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task GracefulShutdownFlush_10BufferedMessages_FlushesWithShutdownModeBeforeExit()
    {
        const int totalMessages = 10;
        const string partitionKey = "shutdown-flush-pk";

        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using BatchSqlTestServerHost server = await BatchSqlTestServerHost.StartAsync(
            testDb.ConnectionString,
            static opt => opt.Endpoints.Add(new EndpointTopologyDefinition(ShutdownEndpoint)),
            ct);

        using (IHost senderHost = BuildClientHost(server.GrpcAddress, "f12-shutdown-sender", "f12-shutdown-sender-1", static _ => { }))
        {
            await senderHost.StartAsync(ct);
            try
            {
                IBus bus = senderHost.Services.GetRequiredService<IBus>();
                ISendEndpoint target = await bus.GetSendEndpointAsync(ShutdownEndpoint, ct);
                for (int i = 0; i < totalMessages; i++)
                {
                    await target.SendAsync(
                        new ShutdownBatchItem(i),
                        static ctx => ctx.PartitionKey = partitionKey,
                        ct);
                }
            }
            finally
            {
                await senderHost.StopAsync(CancellationToken.None);
            }
        }

        var capture = new BatchCaptureState(totalMessages);
        var receiveTracker = new BufferedReceiveTracker(totalMessages);

        HostApplicationBuilder consumerBuilder = CreateClientBuilder(
            server.GrpcAddress,
            "f12-shutdown-consumer",
            "f12-shutdown-consumer-1",
            cfg =>
            {
                cfg.AddReceiveObserver<BufferedReceiveObserver>();
                cfg.ReceiveEndpoint(ShutdownEndpoint, ep =>
                {
                    ep.ConfigureBatchConsumer<ShutdownBatchConsumer, ShutdownBatchItem>(static batch =>
                    {
                        batch.MessageLimit = 25;
                        batch.TimeLimit = TimeSpan.FromSeconds(15);
                        batch.ConcurrencyLimit = 1;
                    });
                });
            });
        consumerBuilder.Services.AddSingleton(capture);
        consumerBuilder.Services.AddSingleton(receiveTracker);

        using IHost consumerHost = consumerBuilder.Build();
        await consumerHost.StartAsync(ct);

        await receiveTracker.AllReceived.Task.WaitAsync(TimeSpan.FromSeconds(15), ct);
        // Allow PrepareBatchCandidateAsync to finish enqueuing all 10 items into BatchDeliveryCollector.
        await Task.Delay(TimeSpan.FromMilliseconds(200), ct);

        Assert.AreEqual(0, capture.BatchCount, "Partial batch must remain buffered until graceful shutdown.");

        await consumerHost.StopAsync(ct);

        List<RecordedBatch> batches = capture.Snapshot();
        Assert.HasCount(1, batches);
        Assert.HasCount(totalMessages, batches[0].Sequences);
        Assert.AreEqual(BatchCompletionMode.Shutdown, batches[0].Mode);
        CollectionAssert.AreEqual(Expected10Sequences, batches[0].Sequences.Order().ToArray());

        EndpointTopologyModel topology = FindEndpoint(server.TopologyModel, ShutdownEndpoint);
        Assert.AreEqual(0L, await CountQueueRowsAsync(testDb.ConnectionString, server.TopologyModel.SchemaName, topology.QueueName, ct));
    }

    [TestMethod]
    public async Task AbruptConsumerKillMidBatch_RollsBackOuterTransactionAndReplacementDrainsAll25()
    {
        const int totalMessages = 25;
        const string partitionKey = "abrupt-kill-pk";

        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using BatchSqlTestServerHost server = await BatchSqlTestServerHost.StartAsync(
            testDb.ConnectionString,
            static opt =>
            {
                opt.DeliveryLeaseTimeout = TimeSpan.FromSeconds(5);
                opt.Endpoints.Add(new EndpointTopologyDefinition(CrashEndpoint));
            },
            ct);

        using (IHost senderHost = BuildClientHost(server.GrpcAddress, "f12-crash-sender", "f12-crash-sender-1", static _ => { }))
        {
            await senderHost.StartAsync(ct);
            try
            {
                IBus bus = senderHost.Services.GetRequiredService<IBus>();
                ISendEndpoint target = await bus.GetSendEndpointAsync(CrashEndpoint, ct);
                for (int i = 0; i < totalMessages; i++)
                {
                    await target.SendAsync(
                        new CrashBatchItem(i),
                        static ctx => ctx.PartitionKey = partitionKey,
                        ct);
                }
            }
            finally
            {
                await senderHost.StopAsync(CancellationToken.None);
            }
        }

        EndpointTopologyModel topology = FindEndpoint(server.TopologyModel, CrashEndpoint);
        var victimState = new BlockingCrashBatchState();
        HostApplicationBuilder victimBuilder = CreateClientBuilder(
            server.GrpcAddress,
            "f12-crash-victim",
            "f12-crash-victim-1",
            cfg => cfg.ReceiveEndpoint(CrashEndpoint, ep =>
            {
                ep.ConfigureBatchConsumer<BlockingCrashBatchConsumer, CrashBatchItem>(static batch =>
                {
                    batch.MessageLimit = totalMessages;
                    batch.TimeLimit = TimeSpan.FromSeconds(10);
                    batch.ConcurrencyLimit = 1;
                });
            }));
        victimBuilder.Services.AddSingleton(victimState);

        var replacementCapture = new BatchCaptureState(totalMessages);
        HostApplicationBuilder replacementBuilder = CreateClientBuilder(
            server.GrpcAddress,
            "f12-crash-replacement",
            "f12-crash-replacement-1",
            cfg => cfg.ReceiveEndpoint(CrashEndpoint, ep =>
            {
                ep.ConfigureBatchConsumer<RecoveryCrashBatchConsumer, CrashBatchItem>(static batch =>
                {
                    batch.MessageLimit = totalMessages;
                    batch.TimeLimit = TimeSpan.FromSeconds(10);
                    batch.ConcurrencyLimit = 1;
                });
            }));
        replacementBuilder.Services.AddSingleton(replacementCapture);

        using IHost victimHost = victimBuilder.Build();
        await victimHost.StartAsync(ct);
        try
        {
            await victimState.EnteredBatch.Task.WaitAsync(TimeSpan.FromSeconds(15), ct);
            Assert.AreEqual(totalMessages, victimState.ObservedCount);

            // Abruptly kill victim's underlying gRPC transport without sending ACK or graceful drain.
            await victimHost.Services.GetRequiredService<IBrokerGrpcTransport>().DisposeAsync();

            await WaitUntilAsync(
                async () => await CountQueueRowsAsync(testDb.ConnectionString, server.TopologyModel.SchemaName, topology.QueueName, ct) == totalMessages,
                TimeSpan.FromSeconds(15),
                "Outer SQL RECEIVE transaction rolled back all 25 messages to the queue",
                ct);

            using IHost replacementHost = replacementBuilder.Build();
            await replacementHost.StartAsync(ct);
            try
            {
                await replacementCapture.AllReceived.Task.WaitAsync(TimeSpan.FromSeconds(20), ct);

                await WaitUntilAsync(
                    async () => await CountQueueRowsAsync(testDb.ConnectionString, server.TopologyModel.SchemaName, topology.QueueName, ct) == 0,
                    TimeSpan.FromSeconds(15),
                    "Replacement replica committed all 25 messages",
                    ct);

                List<RecordedBatch> batches = replacementCapture.Snapshot();
                Assert.HasCount(1, batches);
                Assert.HasCount(totalMessages, batches[0].Sequences);
                CollectionAssert.AreEqual(Expected25Sequences, batches[0].Sequences.Order().ToArray());
            }
            finally
            {
                await replacementHost.StopAsync(CancellationToken.None);
            }
        }
        finally
        {
            victimState.ReleaseGate.TrySetResult();
            try
            {
                await victimHost.StopAsync(CancellationToken.None);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // Expected because the victim gRPC transport was forcibly disposed.
            }
        }
    }

    [TestMethod]
    public async Task TerminalBatchFailure_DeadLettersAll5AndPublishes5AtomicFaultEvents()
    {
        const int batchSize = 5;
        const string partitionKey = "failing-batch-pk";

        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using BatchSqlTestServerHost server = await BatchSqlTestServerHost.StartAsync(
            testDb.ConnectionString,
            static opt =>
            {
                opt.Endpoints.Add(new EndpointTopologyDefinition(FailingEndpoint));
                opt.Endpoints.Add(new EndpointTopologyDefinition(FaultsEndpoint));
            },
            ct);

        var sentMessageIds = new Dictionary<int, Guid>();
        using (IHost senderHost = BuildClientHost(server.GrpcAddress, "f12-fail-sender", "f12-fail-sender-1", static _ => { }))
        {
            await senderHost.StartAsync(ct);
            try
            {
                IBus bus = senderHost.Services.GetRequiredService<IBus>();
                ISendEndpoint target = await bus.GetSendEndpointAsync(FailingEndpoint, ct);
                for (int i = 0; i < batchSize; i++)
                {
                    Guid msgId = Guid.CreateVersion7();
                    sentMessageIds[i] = msgId;
                    await target.SendAsync(
                        new FailingBatchItem(i),
                        ctx =>
                        {
                            ctx.MessageId = msgId;
                            ctx.PartitionKey = partitionKey;
                        },
                        ct);
                }
            }
            finally
            {
                await senderHost.StopAsync(CancellationToken.None);
            }
        }

        var failState = new FailingBatchState();
        var faultStore = new BatchFaultCaptureStore(batchSize);

        HostApplicationBuilder consumerBuilder = CreateClientBuilder(
            server.GrpcAddress,
            "f12-fail-consumer",
            "f12-fail-consumer-1",
            cfg =>
            {
                cfg.ReceiveEndpoint(FailingEndpoint, ep =>
                {
                    ep.PublishFaults = true;
                    ep.UseImmediateRetry(static r => r.None());
                    ep.UseDelayedRedelivery(static d => d.None());
                    ep.ConfigureBatchConsumer<AlwaysFailingBatchConsumer, FailingBatchItem>(static batch =>
                    {
                        batch.MessageLimit = batchSize;
                        batch.TimeLimit = TimeSpan.FromSeconds(10);
                        batch.ConcurrencyLimit = 1;
                    });
                });
                cfg.ReceiveEndpoint(FaultsEndpoint, ep =>
                    ep.ConfigureConsumer<FailingBatchItemFaultConsumer>());
            });
        consumerBuilder.Services.AddSingleton(failState);
        consumerBuilder.Services.AddSingleton(faultStore);

        using IHost consumerHost = consumerBuilder.Build();
        await consumerHost.StartAsync(ct);
        try
        {
            await failState.BatchFailed.Task.WaitAsync(TimeSpan.FromSeconds(20), ct);
            await faultStore.AllFaultsReceived.Task.WaitAsync(TimeSpan.FromSeconds(20), ct);

            ITopologyModel model = server.TopologyModel;
            EndpointTopologyModel failingTopology = FindEndpoint(model, FailingEndpoint);
            await WaitUntilAsync(
                async () => await CountDlqRowsAsync(testDb.ConnectionString, model.SchemaName, failingTopology.DeadLetterQueueName, model.DlqMessageTypeUri, ct) == batchSize,
                TimeSpan.FromSeconds(10),
                "All 5 failed batch messages written to endpoint DLQ",
                ct);

            Assert.AreEqual(0L, await CountQueueRowsAsync(testDb.ConnectionString, model.SchemaName, failingTopology.QueueName, ct));
            Assert.AreEqual(1, failState.Attempts);
            Assert.AreEqual(batchSize, failState.LastBatchSize);

            List<byte[]> dlqRows = await ReadDlqBodiesAsync(
                testDb.ConnectionString,
                model.SchemaName,
                failingTopology.DeadLetterQueueName,
                model.DlqMessageTypeUri,
                ct);
            Assert.HasCount(batchSize, dlqRows);

            Guid[] dlqMessageIds = dlqRows
                .Select(static bytes => DeadLetterRouter.DeserializeDeadLetterEnvelope(bytes).OriginalEnvelope!.MessageId)
                .Order()
                .ToArray();
            CollectionAssert.AreEqual(sentMessageIds.Values.Order().ToArray(), dlqMessageIds);

            List<Fault<FailingBatchItem>> faults = faultStore.Snapshot();
            Assert.HasCount(batchSize, faults);
            CollectionAssert.AreEqual(Expected5Sequences, faults.Select(static f => f.Message.Sequence).Order().ToArray());
            CollectionAssert.AreEqual(
                sentMessageIds.Values.Order().ToArray(),
                faults.Select(static f => f.FaultedMessageId).Order().ToArray());
            Assert.IsTrue(faults.All(static f => string.Equals(f.Host.EndpointName, FailingEndpoint, StringComparison.Ordinal)));
        }
        finally
        {
            await consumerHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task CreditLimitRejection_StartAsyncFailsFastWithInvalidArgumentConfigurationException()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using BatchSqlTestServerHost server = await BatchSqlTestServerHost.StartAsync(
            testDb.ConnectionString,
            static opt =>
            {
                opt.MaxClientCreditsPerStream = 16;
                opt.Endpoints.Add(new EndpointTopologyDefinition(CreditLimitEndpoint));
            },
            ct);

        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "f12-credit-reject",
            "f12-credit-reject-1",
            cfg => cfg.ReceiveEndpoint(CreditLimitEndpoint, ep =>
            {
                ep.ConfigureBatchConsumer<CreditLimitBatchConsumer, CreditLimitBatchItem>(static batch =>
                {
                    batch.MessageLimit = 32;
                    batch.TimeLimit = TimeSpan.FromSeconds(5);
                    batch.ConcurrencyLimit = 1;
                });
            }));

        try
        {
            ServiceBrokerConfigurationException ex = await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(
                () => clientHost.StartAsync(ct));
            Assert.IsInstanceOfType<RpcException>(ex.InnerException);
            Assert.AreEqual(StatusCode.InvalidArgument, ((RpcException)ex.InnerException).StatusCode);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    private static IHost BuildClientHost(
        Uri grpcAddress,
        string applicationName,
        string clientInstanceId,
        Action<IServiceBrokerClientConfigurator> configure)
    {
        HostApplicationBuilder builder = CreateClientBuilder(grpcAddress, applicationName, clientInstanceId, configure);
        return builder.Build();
    }

    private static HostApplicationBuilder CreateClientBuilder(
        Uri grpcAddress,
        string applicationName,
        string clientInstanceId,
        Action<IServiceBrokerClientConfigurator> configure)
    {
        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = grpcAddress;
                opt.ApplicationName = applicationName;
                opt.ClientInstanceId = clientInstanceId;
                opt.ShutdownTimeout = TimeSpan.FromSeconds(10);
                opt.DefaultRequestTimeout = TimeSpan.FromSeconds(15);
                opt.ReconnectMinDelay = TimeSpan.FromMilliseconds(150);
                opt.ReconnectMaxDelay = TimeSpan.FromMilliseconds(500);
            });
            configure(cfg);
        });

        return builder;
    }

    private static EndpointTopologyModel FindEndpoint(ITopologyModel model, string endpointName) =>
        model.Endpoints.Single(ep => string.Equals(ep.EndpointName, endpointName, StringComparison.OrdinalIgnoreCase));

    private static async Task<long> CountQueueRowsAsync(
        string connectionString,
        string schemaName,
        string queueName,
        CancellationToken ct)
    {
        string escapedQueue = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, queueName);
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using var cmd = new SqlCommand($"SELECT COUNT_BIG(*) FROM {escapedQueue} WITH (NOLOCK);", conn);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false), CultureInfo.InvariantCulture);
    }

    private static async Task<long> CountDlqRowsAsync(
        string connectionString,
        string schemaName,
        string dlqQueueName,
        string dlqMessageTypeUri,
        CancellationToken ct)
    {
        string escapedQueue = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, dlqQueueName);
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using var cmd = new SqlCommand(
            $"SELECT COUNT_BIG(*) FROM {escapedQueue} WITH (NOLOCK) WHERE message_type_name = @msgType;",
            conn);
        cmd.Parameters.AddWithValue("@msgType", dlqMessageTypeUri);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false), CultureInfo.InvariantCulture);
    }

    private static async Task<List<byte[]>> ReadDlqBodiesAsync(
        string connectionString,
        string schemaName,
        string dlqQueueName,
        string dlqMessageTypeUri,
        CancellationToken ct)
    {
        string escapedQueue = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, dlqQueueName);
        var bodies = new List<byte[]>();
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using var cmd = new SqlCommand(
            $"SELECT message_body FROM {escapedQueue} WITH (NOLOCK) WHERE message_type_name = @msgType;",
            conn);
        cmd.Parameters.AddWithValue("@msgType", dlqMessageTypeUri);
        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            bodies.Add((byte[])reader.GetValue(0));
        }

        return bodies;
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

            await Task.Delay(TimeSpan.FromMilliseconds(100), ct).ConfigureAwait(false);
        }

        Assert.Fail($"Timed out waiting for: {description}.");
    }

    [MessageType(UnorderedItemUrn)]
    private sealed record UnorderedBatchItem(int Sequence);

    [MessageType(PartitionedItemUrn)]
    private sealed record PartitionedBatchItem(int Sequence);

    [MessageType(TailItemUrn)]
    private sealed record TailBatchItem(int Sequence);

    [MessageType(ShutdownItemUrn)]
    private sealed record ShutdownBatchItem(int Sequence);

    [MessageType(CrashItemUrn)]
    private sealed record CrashBatchItem(int Sequence);

    [MessageType(FailingItemUrn)]
    private sealed record FailingBatchItem(int Sequence);

    [MessageType(CreditLimitItemUrn)]
    private sealed record CreditLimitBatchItem(int Sequence);

    private sealed record RecordedBatch(int[] Sequences, BatchCompletionMode Mode);

    private sealed class BatchCaptureState(int expectedTotalMessages)
    {
        private readonly Lock _gate = new();
        private readonly List<RecordedBatch> _batches = [];
        private int _totalReceived;

        public TaskCompletionSource AllReceived { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int BatchCount
        {
            get
            {
                lock (_gate)
                {
                    return _batches.Count;
                }
            }
        }

        public void Record(int[] sequences, BatchCompletionMode mode)
        {
            bool completed;
            lock (_gate)
            {
                _batches.Add(new RecordedBatch(sequences, mode));
                _totalReceived += sequences.Length;
                completed = _totalReceived >= expectedTotalMessages;
            }

            if (completed)
            {
                AllReceived.TrySetResult();
            }
        }

        public List<RecordedBatch> Snapshot()
        {
            lock (_gate)
            {
                return [.. _batches];
            }
        }
    }

    private sealed class BufferedReceiveTracker(int expectedCount)
    {
        private int _count;

        public TaskCompletionSource AllReceived { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void RecordReceive()
        {
            if (Interlocked.Increment(ref _count) >= expectedCount)
            {
                AllReceived.TrySetResult();
            }
        }
    }

    private sealed class BufferedReceiveObserver(BufferedReceiveTracker tracker) : IReceiveObserver
    {
        public Task PreReceiveAsync(ReceiveContext context, CancellationToken cancellationToken = default)
        {
            if (string.Equals(context.EndpointName, ShutdownEndpoint, StringComparison.Ordinal))
            {
                tracker.RecordReceive();
            }

            return Task.CompletedTask;
        }

        public Task PostReceiveAsync(ReceiveContext context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task ReceiveFaultAsync(ReceiveContext context, Exception exception, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class BlockingCrashBatchState
    {
        public TaskCompletionSource EnteredBatch { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource ReleaseGate { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int ObservedCount { get; set; }
    }

    private sealed class FailingBatchState
    {
        private int _attempts;

        public int Attempts => Volatile.Read(ref _attempts);

        public int LastBatchSize { get; set; }

        public TaskCompletionSource BatchFailed { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void RecordFailure(int batchSize)
        {
            Interlocked.Increment(ref _attempts);
            LastBatchSize = batchSize;
            BatchFailed.TrySetResult();
        }
    }

    private sealed class BatchFaultCaptureStore(int expectedFaultCount)
    {
        private readonly ConcurrentQueue<Fault<FailingBatchItem>> _faults = new();
        private int _count;

        public TaskCompletionSource AllFaultsReceived { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Record(Fault<FailingBatchItem> fault)
        {
            _faults.Enqueue(fault);
            if (Interlocked.Increment(ref _count) >= expectedFaultCount)
            {
                AllFaultsReceived.TrySetResult();
            }
        }

        public List<Fault<FailingBatchItem>> Snapshot() => [.. _faults];
    }

    private sealed class UnorderedBatchConsumer(BatchCaptureState state) : IConsumer<Batch<UnorderedBatchItem>>
    {
        public Task ConsumeAsync(ConsumeContext<Batch<UnorderedBatchItem>> context, CancellationToken cancellationToken = default)
        {
            int[] sequences = [.. context.Message.Select(static item => item.Message.Sequence)];
            state.Record(sequences, context.Message.Mode);
            return Task.CompletedTask;
        }
    }

    private sealed class PartitionedBatchConsumer(BatchCaptureState state) : IConsumer<Batch<PartitionedBatchItem>>
    {
        public Task ConsumeAsync(ConsumeContext<Batch<PartitionedBatchItem>> context, CancellationToken cancellationToken = default)
        {
            int[] sequences = [.. context.Message.Select(static item => item.Message.Sequence)];
            state.Record(sequences, context.Message.Mode);
            return Task.CompletedTask;
        }
    }

    private sealed class TailBatchConsumer(BatchCaptureState state) : IConsumer<Batch<TailBatchItem>>
    {
        public Task ConsumeAsync(ConsumeContext<Batch<TailBatchItem>> context, CancellationToken cancellationToken = default)
        {
            int[] sequences = [.. context.Message.Select(static item => item.Message.Sequence)];
            state.Record(sequences, context.Message.Mode);
            return Task.CompletedTask;
        }
    }

    private sealed class ShutdownBatchConsumer(BatchCaptureState state) : IConsumer<Batch<ShutdownBatchItem>>
    {
        public Task ConsumeAsync(ConsumeContext<Batch<ShutdownBatchItem>> context, CancellationToken cancellationToken = default)
        {
            int[] sequences = [.. context.Message.Select(static item => item.Message.Sequence)];
            state.Record(sequences, context.Message.Mode);
            return Task.CompletedTask;
        }
    }

    private sealed class BlockingCrashBatchConsumer(BlockingCrashBatchState state) : IConsumer<Batch<CrashBatchItem>>
    {
        public async Task ConsumeAsync(ConsumeContext<Batch<CrashBatchItem>> context, CancellationToken cancellationToken = default)
        {
            state.ObservedCount = context.Message.Count;
            state.EnteredBatch.TrySetResult();
            await state.ReleaseGate.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    private sealed class RecoveryCrashBatchConsumer(BatchCaptureState state) : IConsumer<Batch<CrashBatchItem>>
    {
        public Task ConsumeAsync(ConsumeContext<Batch<CrashBatchItem>> context, CancellationToken cancellationToken = default)
        {
            int[] sequences = [.. context.Message.Select(static item => item.Message.Sequence)];
            state.Record(sequences, context.Message.Mode);
            return Task.CompletedTask;
        }
    }

    private sealed class AlwaysFailingBatchConsumer(FailingBatchState state) : IConsumer<Batch<FailingBatchItem>>
    {
        public Task ConsumeAsync(ConsumeContext<Batch<FailingBatchItem>> context, CancellationToken cancellationToken = default)
        {
            state.RecordFailure(context.Message.Count);
            throw new InvalidOperationException($"Forced terminal batch failure for {context.Message.Count} items.");
        }
    }

    private sealed class FailingBatchItemFaultConsumer(BatchFaultCaptureStore store) : IConsumer<Fault<FailingBatchItem>>
    {
        public Task ConsumeAsync(ConsumeContext<Fault<FailingBatchItem>> context, CancellationToken cancellationToken = default)
        {
            store.Record(context.Message);
            return Task.CompletedTask;
        }
    }

    private sealed class CreditLimitBatchConsumer : IConsumer<Batch<CreditLimitBatchItem>>
    {
        public Task ConsumeAsync(ConsumeContext<Batch<CreditLimitBatchItem>> context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class BatchSqlTestServerHost : IAsyncDisposable
    {
        private readonly WebApplication _app;
        private readonly ITopologyStateProvider _topologyProvider;

        private BatchSqlTestServerHost(
            WebApplication app,
            Uri grpcAddress,
            ITopologyStateProvider topologyProvider)
        {
            _app = app;
            GrpcAddress = grpcAddress;
            _topologyProvider = topologyProvider;
        }

        public Uri GrpcAddress { get; }

        public ITopologyModel TopologyModel => _topologyProvider.CurrentModel;

        public static async Task<BatchSqlTestServerHost> StartAsync(
            string sqlConnectionString,
            Action<SqlServerTransportOptions> configureSql,
            CancellationToken ct)
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.SetMinimumLevel(LogLevel.Warning);

            builder.WebHost.ConfigureKestrel(kestrel =>
            {
                kestrel.Listen(IPAddress.Loopback, 0, static listen => listen.Protocols = HttpProtocols.Http1);
                kestrel.Listen(IPAddress.Loopback, 0, static listen => listen.Protocols = HttpProtocols.Http2);
            });

            builder.Services.AddServiceBrokerService(
                opt =>
                {
                    opt.ConnectionString = sqlConnectionString;
                    opt.ProvisioningMode = ProvisioningMode.AutoCreate;
                    opt.ReceiveWaitTimeout = TimeSpan.FromMilliseconds(250);
                    configureSql(opt);
                },
                static _ => { },
                configureSecurity: null);
            builder.Services.AddHealthChecks().AddServiceBrokerHealthCheck();

            WebApplication app = builder.Build();
            app.MapServiceBrokerHealthChecks();
            app.MapServiceBrokerGrpc();

            await app.StartAsync(ct).ConfigureAwait(false);

            IServer server = app.Services.GetRequiredService<IServer>();
            string[] addresses = server.Features.Get<IServerAddressesFeature>()!.Addresses.ToArray();
            var grpcUri = new Uri(addresses[1]);

            ITopologyStateProvider topologyProvider = app.Services.GetRequiredService<ITopologyStateProvider>();
            await topologyProvider.InitializeAsync(ct).ConfigureAwait(false);

            return new BatchSqlTestServerHost(app, grpcUri, topologyProvider);
        }

        public async ValueTask DisposeAsync()
        {
            await _app.StopAsync(CancellationToken.None).ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
        }
    }
}
