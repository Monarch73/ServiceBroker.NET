extern alias ClientAsm;

using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Resilience;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ClientProto = ClientAsm::ServiceBroker.Net.Protocol.V1;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests covering Wave 2 batch consumer configuration, validation, precedence, collection,
/// context metadata, pre-batch isolation, Tier 1/2/4 settlement, fault publishing, kill-switch
/// credit accounting, and gRPC stream initialization mapping.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class BatchConsumerClientTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public void ConfigureBatchConsumer_BindsInnerMessageUrnAndOptions()
    {
        ClientConfigurationSnapshot snapshot = BuildSnapshot(cfg =>
        {
            cfg.ReceiveEndpoint("telemetry-ingest", ep =>
            {
                ep.ConfigureBatchConsumer<TelemetryBatchConsumer, TelemetryEvent>(batch =>
                {
                    batch.MessageLimit = 25;
                    batch.TimeLimit = TimeSpan.FromSeconds(2);
                    batch.ConcurrencyLimit = 3;
                });
            });
        });

        ClientEndpointRegistration endpoint = snapshot.Endpoints.Single();
        Assert.IsTrue(endpoint.HasBatchConsumers);
        Assert.IsTrue(endpoint.AllowPipelinedBatchDelivery);
        Assert.AreEqual(75, endpoint.EffectiveInitialCredits);
        Assert.AreEqual(25, endpoint.EffectiveReceiveBatchSize);

        ConsumerMessageBinding binding = endpoint.ConsumerBindings.Single();
        Assert.IsTrue(binding.IsBatch);
        Assert.AreEqual(typeof(TelemetryBatchConsumer), binding.ConsumerType);
        Assert.AreEqual(typeof(TelemetryEvent), binding.MessageType);
        Assert.AreEqual(typeof(TelemetryEvent), binding.BatchMessageType);
        Assert.IsNotNull(binding.BatchOptions);
        Assert.AreEqual(25, binding.BatchOptions.MessageLimit);
        Assert.AreEqual(TimeSpan.FromSeconds(2), binding.BatchOptions.TimeLimit);
        Assert.AreEqual(3, binding.BatchOptions.ConcurrencyLimit);
        Assert.IsFalse(binding.MessageTypeUrn.Contains("batch", StringComparison.OrdinalIgnoreCase));
    }

    [TestMethod]
    public void AddConsumerAndConfigureEndpoints_AutoBindsBatchConsumerWithDefaults()
    {
        ClientConfigurationSnapshot snapshot = BuildSnapshot(cfg =>
        {
            cfg.AddConsumer<TelemetryBatchConsumer>();
            cfg.ConfigureEndpoints();
        });

        ClientEndpointRegistration endpoint = snapshot.Endpoints.Single();
        ConsumerMessageBinding binding = endpoint.ConsumerBindings.Single();
        Assert.IsTrue(binding.IsBatch);
        Assert.AreEqual(typeof(TelemetryEvent), binding.BatchMessageType);
        Assert.AreEqual(ServiceBrokerClientDefaults.DefaultBatchMessageLimit, binding.BatchOptions!.MessageLimit);
        Assert.AreEqual(ServiceBrokerClientDefaults.DefaultBatchTimeLimit, binding.BatchOptions.TimeLimit);
        Assert.AreEqual(ServiceBrokerClientDefaults.DefaultBatchConcurrencyLimit, binding.BatchOptions.ConcurrencyLimit);
    }

    [TestMethod]
    public void ConsumerDefinition_BatchOptionsPrecedence_DefaultsLessThanDefinitionLessThanExplicit()
    {
        ClientConfigurationSnapshot fromDefinition = BuildSnapshot(cfg =>
        {
            cfg.AddConsumer<TelemetryBatchConsumer, TelemetryBatchDefinition>();
            cfg.ConfigureEndpoints();
        });

        BatchOptions defOptions = fromDefinition.Endpoints.Single().ConsumerBindings.Single().BatchOptions!;
        Assert.AreEqual(40, defOptions.MessageLimit);
        Assert.AreEqual(TimeSpan.FromSeconds(4), defOptions.TimeLimit);
        Assert.AreEqual(2, defOptions.ConcurrencyLimit);

        ClientConfigurationSnapshot overridden = BuildSnapshot(cfg =>
        {
            cfg.AddConsumer<TelemetryBatchConsumer, TelemetryBatchDefinition>();
            cfg.ReceiveEndpoint("telemetry-def", ep =>
            {
                ep.ConfigureBatchConsumer<TelemetryBatchConsumer, TelemetryEvent>(batch =>
                {
                    batch.MessageLimit = 10;
                    batch.TimeLimit = TimeSpan.FromMilliseconds(250);
                    batch.ConcurrencyLimit = 1;
                });
            });
            cfg.ConfigureEndpoints();
        });

        BatchOptions explicitOptions = overridden.Endpoints.Single().ConsumerBindings.Single().BatchOptions!;
        Assert.AreEqual(10, explicitOptions.MessageLimit);
        Assert.AreEqual(TimeSpan.FromMilliseconds(250), explicitOptions.TimeLimit);
        Assert.AreEqual(1, explicitOptions.ConcurrencyLimit);

        ClientConfigurationSnapshot nullOverride = BuildSnapshot(cfg =>
        {
            cfg.AddConsumer<TelemetryBatchConsumer, TelemetryBatchDefinition>();
            cfg.ReceiveEndpoint("telemetry-def", ep =>
            {
                ep.ConfigureBatchConsumer<TelemetryBatchConsumer, TelemetryEvent>();
            });
            cfg.ConfigureEndpoints();
        });

        BatchOptions preservedOptions = nullOverride.Endpoints.Single().ConsumerBindings.Single().BatchOptions!;
        Assert.AreEqual(40, preservedOptions.MessageLimit);
        Assert.AreEqual(TimeSpan.FromSeconds(4), preservedOptions.TimeLimit);
        Assert.AreEqual(2, preservedOptions.ConcurrencyLimit);

        ClientConfigurationSnapshot partialOverride = BuildSnapshot(cfg =>
        {
            cfg.AddConsumer<TelemetryBatchConsumer, TelemetryBatchDefinition>();
            cfg.ReceiveEndpoint("telemetry-def", ep =>
            {
                ep.ConfigureBatchConsumer<TelemetryBatchConsumer, TelemetryEvent>(batch =>
                {
                    batch.MessageLimit = 15;
                });
            });
            cfg.ConfigureEndpoints();
        });

        BatchOptions mergedOptions = partialOverride.Endpoints.Single().ConsumerBindings.Single().BatchOptions!;
        Assert.AreEqual(15, mergedOptions.MessageLimit);
        Assert.AreEqual(TimeSpan.FromSeconds(4), mergedOptions.TimeLimit);
        Assert.AreEqual(2, mergedOptions.ConcurrencyLimit);
    }

    [TestMethod]
    public void Validation_RejectsInvalidBoundsAndExcessiveCredits()
    {
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            BuildSnapshot(cfg => cfg.ReceiveEndpoint("ep", ep =>
                ep.ConfigureBatchConsumer<TelemetryBatchConsumer, TelemetryEvent>(b => b.MessageLimit = 0))));

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            BuildSnapshot(cfg => cfg.ReceiveEndpoint("ep", ep =>
                ep.ConfigureBatchConsumer<TelemetryBatchConsumer, TelemetryEvent>(b => b.MessageLimit = 1_001))));

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            BuildSnapshot(cfg => cfg.ReceiveEndpoint("ep", ep =>
                ep.ConfigureBatchConsumer<TelemetryBatchConsumer, TelemetryEvent>(b => b.TimeLimit = TimeSpan.Zero))));

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            BuildSnapshot(cfg => cfg.ReceiveEndpoint("ep", ep =>
                ep.ConfigureBatchConsumer<TelemetryBatchConsumer, TelemetryEvent>(b => b.TimeLimit = TimeSpan.FromSeconds(31)))));

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            BuildSnapshot(cfg => cfg.ReceiveEndpoint("ep", ep =>
                ep.ConfigureBatchConsumer<TelemetryBatchConsumer, TelemetryEvent>(b => b.ConcurrencyLimit = 0))));

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            BuildSnapshot(cfg => cfg.ReceiveEndpoint("ep", ep =>
                ep.ConfigureBatchConsumer<TelemetryBatchConsumer, TelemetryEvent>(b => b.ConcurrencyLimit = 65))));

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            BuildSnapshot(cfg => cfg.ReceiveEndpoint("ep", ep =>
                ep.ConfigureBatchConsumer<TelemetryBatchConsumer, TelemetryEvent>(b =>
                {
                    b.MessageLimit = 500;
                    b.ConcurrencyLimit = 9; // 4500 > 4096
                }))));
    }

    [TestMethod]
    public void Validation_RejectsSingleBatchMixDuplicateBatchAndNestedBatch_AllowsDistinctTypes()
    {
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            BuildSnapshot(cfg => cfg.ReceiveEndpoint("ep-mix", ep =>
            {
                ep.ConfigureConsumer<TelemetrySingleConsumer>();
                ep.ConfigureBatchConsumer<TelemetryBatchConsumer, TelemetryEvent>();
            })));

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            BuildSnapshot(cfg => cfg.ReceiveEndpoint("ep-dup", ep =>
            {
                ep.ConfigureBatchConsumer<TelemetryBatchConsumer, TelemetryEvent>();
                ep.ConfigureBatchConsumer<AlternateTelemetryBatchConsumer, TelemetryEvent>();
            })));

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            BuildSnapshot(cfg => cfg.ReceiveEndpoint("ep-nested", ep =>
                ep.ConfigureConsumer<NestedBatchConsumer<TelemetryEvent>>())));

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            BuildSnapshot(cfg => cfg.ReceiveEndpoint("ep-poly-base-single", ep =>
            {
                ep.ConfigureConsumer<OrderEventBaseSingleConsumer>();
                ep.ConfigureBatchConsumer<OrderCreatedBatchConsumer, OrderCreatedEvent>();
            })));

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            BuildSnapshot(cfg => cfg.ReceiveEndpoint("ep-poly-derived-single", ep =>
            {
                ep.ConfigureConsumer<OrderCreatedSingleConsumer>();
                ep.ConfigureBatchConsumer<OrderEventBaseBatchConsumer, IOrderEvent>();
            })));

        ClientConfigurationSnapshot mixedDistinct = BuildSnapshot(cfg =>
            cfg.ReceiveEndpoint("ep-distinct", ep =>
            {
                ep.ConfigureBatchConsumer<TelemetryBatchConsumer, TelemetryEvent>(b => b.MessageLimit = 5);
                ep.ConfigureBatchConsumer<AuditBatchConsumer, AuditEvent>(b => b.MessageLimit = 3);
                ep.ConfigureConsumer<NotificationSingleConsumer>();
            }));

        ClientEndpointRegistration ep = mixedDistinct.Endpoints.Single();
        Assert.AreEqual(3, ep.ConsumerBindings.Count);
        Assert.AreEqual(8, ep.EffectiveInitialCredits);
        Assert.AreEqual(5, ep.EffectiveReceiveBatchSize);
    }

    [TestMethod]
    public async Task BatchDeliveryCollector_FlushesOnMessageLimitTimeLimitAndShutdown_WithExactTimestamps()
    {
        var timeProvider = new ManualTimeProvider(new DateTimeOffset(2026, 5, 1, 10, 0, 0, TimeSpan.Zero));
        var flushed = new ConcurrentQueue<(IReadOnlyList<BufferedBatchItem> Items, BatchCompletionMode Mode)>();
        var options = new BatchOptions
        {
            MessageLimit = 3,
            TimeLimit = TimeSpan.FromSeconds(2),
            ConcurrencyLimit = 1,
        };

        await using var collector = new BatchDeliveryCollector(
            typeof(TelemetryEvent),
            options,
            timeProvider,
            (_, items, mode, _) =>
            {
                flushed.Enqueue((items, mode));
                return Task.CompletedTask;
            },
            CancellationToken.None);

        DateTimeOffset t0 = timeProvider.GetUtcNow();
        BufferedBatchItem m1 = CreateBufferedItem("d1", new TelemetryEvent("1"), t0);
        timeProvider.Advance(TimeSpan.FromMilliseconds(100));
        BufferedBatchItem m2 = CreateBufferedItem("d2", new TelemetryEvent("2"), timeProvider.GetUtcNow());
        timeProvider.Advance(TimeSpan.FromMilliseconds(100));
        BufferedBatchItem m3 = CreateBufferedItem("d3", new TelemetryEvent("3"), timeProvider.GetUtcNow());

        Assert.IsTrue(collector.TryEnqueue(m1));
        Assert.IsTrue(collector.TryEnqueue(m2));
        Assert.IsTrue(collector.TryEnqueue(m3));

        await Task.WhenAll(m1.Completion.Task, m2.Completion.Task, m3.Completion.Task);
        Assert.IsTrue(flushed.TryDequeue(out (IReadOnlyList<BufferedBatchItem> Items, BatchCompletionMode Mode) msgLimitFlush));
        Assert.AreEqual(BatchCompletionMode.MessageLimit, msgLimitFlush.Mode);
        Assert.AreEqual(3, msgLimitFlush.Items.Count);
        Assert.AreEqual("d1", msgLimitFlush.Items[0].Delivery.DeliveryId);
        Assert.AreEqual("d3", msgLimitFlush.Items[2].Delivery.DeliveryId);
        Assert.AreEqual(t0, msgLimitFlush.Items[0].ReceivedAt);
        Assert.AreEqual(t0.AddMilliseconds(200), msgLimitFlush.Items[2].ReceivedAt);

        // TimeLimit flush (deterministic via ManualTimeProvider)
        BufferedBatchItem m4 = CreateBufferedItem("d4", new TelemetryEvent("4"), timeProvider.GetUtcNow());
        Assert.IsTrue(collector.TryEnqueue(m4));
        timeProvider.Advance(TimeSpan.FromMilliseconds(1999));
        Assert.IsFalse(m4.Completion.Task.IsCompleted);
        timeProvider.Advance(TimeSpan.FromMilliseconds(1));
        await m4.Completion.Task;

        Assert.IsTrue(flushed.TryDequeue(out (IReadOnlyList<BufferedBatchItem> Items, BatchCompletionMode Mode) timeLimitFlush));
        Assert.AreEqual(BatchCompletionMode.TimeLimit, timeLimitFlush.Mode);
        Assert.AreEqual(1, timeLimitFlush.Items.Count);

        // Shutdown flush
        BufferedBatchItem m5 = CreateBufferedItem("d5", new TelemetryEvent("5"), timeProvider.GetUtcNow());
        Assert.IsTrue(collector.TryEnqueue(m5));
        await collector.FlushAsync(BatchCompletionMode.Shutdown, closeCollector: true, TestContext.CancellationToken);
        await m5.Completion.Task;

        Assert.IsTrue(flushed.TryDequeue(out (IReadOnlyList<BufferedBatchItem> Items, BatchCompletionMode Mode) shutdownFlush));
        Assert.AreEqual(BatchCompletionMode.Shutdown, shutdownFlush.Mode);
        Assert.AreEqual("d5", shutdownFlush.Items[0].Delivery.DeliveryId);
        Assert.IsFalse(collector.TryEnqueue(CreateBufferedItem("d6", new TelemetryEvent("6"), timeProvider.GetUtcNow())));
    }

    [TestMethod]
    public async Task BatchDeliveryCollector_AbortDiscardsBufferedItemsWithoutFlushing()
    {
        var timeProvider = new ManualTimeProvider();
        int flushCount = 0;

        await using var collector = new BatchDeliveryCollector(
            typeof(TelemetryEvent),
            new BatchOptions { MessageLimit = 10, TimeLimit = TimeSpan.FromSeconds(5) },
            timeProvider,
            (_, _, _, _) =>
            {
                Interlocked.Increment(ref flushCount);
                return Task.CompletedTask;
            },
            CancellationToken.None);

        BufferedBatchItem m1 = CreateBufferedItem("d1", new TelemetryEvent("1"), timeProvider.GetUtcNow());
        Assert.IsTrue(collector.TryEnqueue(m1));

        await collector.AbortAsync();
        Assert.IsTrue(m1.Completion.Task.IsCompleted);
        timeProvider.Advance(TimeSpan.FromSeconds(10));
        Assert.AreEqual(0, Volatile.Read(ref flushCount));
    }

    [TestMethod]
    public async Task ClientBatchConsumeContext_MetadataRulesAndRespondAsyncThrows()
    {
        var registry = new MessageTypeRegistry(new DefaultMessageTypeNameFormatter());
        var serializer = new SystemTextJsonMessageSerializer();
        var config = BuildSnapshot(_ => { });
        var services = new ServiceCollection();
        await using ServiceProvider provider = services.BuildServiceProvider();
        var pipeline = new OutgoingMessagePipeline(
            provider.GetRequiredService<IServiceScopeFactory>(),
            config,
            registry,
            serializer,
            TimeProvider.System);

        Guid sharedCorr = Guid.CreateVersion7();
        Guid conv1 = Guid.CreateVersion7();
        Guid conv2 = Guid.CreateVersion7();
        DateTimeOffset t1 = new(2026, 6, 1, 12, 0, 0, TimeSpan.Zero);
        DateTimeOffset exp1 = t1.AddMinutes(10);
        DateTimeOffset exp2 = t1.AddMinutes(3);

        var buf1 = new AtomicOutgoingBuffer(1024 * 1024);
        var buf2 = new AtomicOutgoingBuffer(1024 * 1024);
        var info1 = CreateReceiveInfo("d1");
        var info2 = CreateReceiveInfo("d2");

        var item1 = new ClientConsumeContext<TelemetryEvent>(
            new TelemetryEvent("a"),
            CreateEnvelope(registry, serializer, new TelemetryEvent("a"), sharedCorr, conv1, t1, exp1),
            info1,
            provider,
            pipeline,
            buf1,
            expectsResponse: false,
            TestContext.CancellationToken);

        var item2 = new ClientConsumeContext<TelemetryEvent>(
            new TelemetryEvent("b"),
            CreateEnvelope(registry, serializer, new TelemetryEvent("b"), sharedCorr, conv2, t1.AddSeconds(1), exp2),
            info2,
            provider,
            pipeline,
            buf2,
            expectsResponse: false,
            TestContext.CancellationToken);

        var batch = new Batch<TelemetryEvent>([item1, item2], t1, t1.AddSeconds(1), BatchCompletionMode.MessageLimit);
        var batchContext = new ClientBatchConsumeContext<TelemetryEvent>(batch, provider, pipeline, buf2, TestContext.CancellationToken);

        Assert.AreNotEqual(Guid.Empty, batchContext.MessageId);
        Assert.AreEqual(sharedCorr, batchContext.CorrelationId);
        Assert.IsNull(batchContext.ConversationId);
        Assert.IsNull(batchContext.CausationId);
        Assert.IsNull(batchContext.ResponseService);
        Assert.AreEqual(0, batchContext.Headers.Count);
        Assert.AreEqual(t1, batchContext.SentAt);
        Assert.AreEqual(exp2, batchContext.ExpiresAt);
        Assert.AreSame(info2, batchContext.BrokerInfo);

        await Assert.ThrowsExactlyAsync<NotSupportedException>(() =>
            batchContext.RespondAsync(new TelemetryEvent("reply"), TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task MessageDispatcher_PrepareBatchCandidate_IsolatesCorruptExpiredUnhandledAndRpc()
    {
        var timeProvider = new ManualTimeProvider(new DateTimeOffset(2026, 7, 1, 0, 0, 0, TimeSpan.Zero));
        var registry = new MessageTypeRegistry(new DefaultMessageTypeNameFormatter());
        var serializer = new SystemTextJsonMessageSerializer();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddScoped<TelemetryBatchConsumer>();
        services.AddScoped<ConsumeContextAccessor>();
        await using ServiceProvider provider = services.BuildServiceProvider();

        ClientConfigurationSnapshot snapshot = BuildSnapshot(cfg =>
        {
            cfg.ReceiveEndpoint("telemetry-batch", ep =>
            {
                ep.ExpiredMessagePolicy = ExpiredMessagePolicy.Discard;
                ep.UnhandledMessagePolicy = UnhandledMessagePolicy.MoveToDeadLetter;
                ep.ConfigureBatchConsumer<TelemetryBatchConsumer, TelemetryEvent>();
            });
        }, registry);

        var dispatcher = new MessageDispatcher(
            provider.GetRequiredService<IServiceScopeFactory>(),
            snapshot,
            registry,
            serializer,
            new MessageUpcasterPipeline([]),
            NullLogger<MessageDispatcher>.Instance,
            timeProvider);
        ClientEndpointRegistration endpoint = snapshot.Endpoints.Single();

        // Corrupt JSON
        var corrupt = new ReceivedClientDelivery("d-corrupt", Encoding.UTF8.GetBytes("{not-json"), CreateReceiveInfo("d-corrupt"), ExpectsResponse: false);
        BatchCandidateResult corruptResult = await dispatcher.PrepareBatchCandidateAsync(endpoint, corrupt, TestContext.CancellationToken);
        Assert.AreEqual(BatchCandidateKind.AlreadySettled, corruptResult.Kind);
        Assert.AreEqual(DeadLetterReason.DeserializationFailed, corruptResult.Settlement!.Value.Settlement.DeadLetterReason);

        // Expired
        byte[] expiredBytes = SerializeEnvelope(registry, serializer, new TelemetryEvent("exp"), expiresAt: timeProvider.GetUtcNow().AddSeconds(-1));
        BatchCandidateResult expiredResult = await dispatcher.PrepareBatchCandidateAsync(
            endpoint,
            new ReceivedClientDelivery("d-exp", expiredBytes, CreateReceiveInfo("d-exp"), ExpectsResponse: false),
            TestContext.CancellationToken);
        Assert.AreEqual(BatchCandidateKind.AlreadySettled, expiredResult.Kind);
        Assert.AreEqual(ClientNackAction.Discard, expiredResult.Settlement!.Value.Settlement.NackAction);

        // Unhandled
        byte[] unhandledBytes = SerializeEnvelope(registry, serializer, new AuditEvent("unhandled"));
        BatchCandidateResult unhandledResult = await dispatcher.PrepareBatchCandidateAsync(
            endpoint,
            new ReceivedClientDelivery("d-unhandled", unhandledBytes, CreateReceiveInfo("d-unhandled"), ExpectsResponse: false),
            TestContext.CancellationToken);
        Assert.AreEqual(BatchCandidateKind.AlreadySettled, unhandledResult.Kind);
        Assert.AreEqual(DeadLetterReason.UnhandledMessageType, unhandledResult.Settlement!.Value.Settlement.DeadLetterReason);

        // ExpectsResponse RPC
        byte[] rpcBytes = SerializeEnvelope(registry, serializer, new TelemetryEvent("rpc"));
        BatchCandidateResult rpcResult = await dispatcher.PrepareBatchCandidateAsync(
            endpoint,
            new ReceivedClientDelivery("d-rpc", rpcBytes, CreateReceiveInfo("d-rpc"), ExpectsResponse: true),
            TestContext.CancellationToken);
        Assert.AreEqual(BatchCandidateKind.AlreadySettled, rpcResult.Kind);
        Assert.AreEqual(ClientNackAction.RequestFault, rpcResult.Settlement!.Value.Settlement.NackAction);
        Assert.AreEqual(typeof(NotSupportedException).FullName, rpcResult.Settlement.Value.Settlement.ExceptionType);

        // Healthy
        byte[] validBytes = SerializeEnvelope(registry, serializer, new TelemetryEvent("ok"));
        BatchCandidateResult validResult = await dispatcher.PrepareBatchCandidateAsync(
            endpoint,
            new ReceivedClientDelivery("d-ok", validBytes, CreateReceiveInfo("d-ok"), ExpectsResponse: false),
            TestContext.CancellationToken);
        Assert.AreEqual(BatchCandidateKind.ReadyToBuffer, validResult.Kind);
        Assert.IsNotNull(validResult.Item);
    }

    [TestMethod]
    public async Task MessageDispatcher_DispatchBatch_RetriesTier1ClearsBuffersAndPublishesPerItemFaultsOnTerminalFailure()
    {
        var timeProvider = new ManualTimeProvider(new DateTimeOffset(2026, 7, 1, 0, 0, 0, TimeSpan.Zero));
        var registry = new MessageTypeRegistry(new DefaultMessageTypeNameFormatter());
        var serializer = new SystemTextJsonMessageSerializer();
        var state = new ScriptedBatchConsumerState { FailAttempts = 2 };

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(state);
        services.AddScoped<ScriptedBatchConsumer>();
        services.AddScoped<ConsumeContextAccessor>();
        await using ServiceProvider provider = services.BuildServiceProvider();

        ClientConfigurationSnapshot snapshot = BuildSnapshot(cfg =>
        {
            cfg.ReceiveEndpoint("telemetry-retry", ep =>
            {
                ep.PublishFaults = true;
                ep.UseImmediateRetry(r => r.Interval(1, TimeSpan.Zero));
                ep.ConfigureBatchConsumer<ScriptedBatchConsumer, TelemetryEvent>();
            });
        }, registry);

        var dispatcher = new MessageDispatcher(
            provider.GetRequiredService<IServiceScopeFactory>(),
            snapshot,
            registry,
            serializer,
            new MessageUpcasterPipeline([]),
            NullLogger<MessageDispatcher>.Instance,
            timeProvider);
        ClientEndpointRegistration endpoint = snapshot.Endpoints.Single();

        BatchCandidateResult c1 = await dispatcher.PrepareBatchCandidateAsync(
            endpoint,
            new ReceivedClientDelivery("d1", SerializeEnvelope(registry, serializer, new TelemetryEvent("e1")), CreateReceiveInfo("d1"), ExpectsResponse: false),
            TestContext.CancellationToken);
        BatchCandidateResult c2 = await dispatcher.PrepareBatchCandidateAsync(
            endpoint,
            new ReceivedClientDelivery("d2", SerializeEnvelope(registry, serializer, new TelemetryEvent("e2")), CreateReceiveInfo("d2"), ExpectsResponse: false),
            TestContext.CancellationToken);

        BatchDispatchOutcome outcome = await dispatcher.DispatchBatchAsync<TelemetryEvent>(
            endpoint,
            [c1.Item!, c2.Item!],
            BatchCompletionMode.MessageLimit,
            TestContext.CancellationToken);

        Assert.AreEqual(2, state.Attempts, "Tier 1 retry should invoke the batch consumer twice.");
        Assert.AreEqual(0, c1.Item!.OutgoingBuffer.TotalBufferedBytes);
        Assert.AreEqual(0, c2.Item!.OutgoingBuffer.TotalBufferedBytes);
        Assert.AreEqual(2, outcome.ItemResults.Count);
        Assert.IsFalse(outcome.ItemResults[0].Settlement.IsAck);
        Assert.AreEqual(ClientNackAction.DeadLetter, outcome.ItemResults[0].Settlement.NackAction);
        Assert.AreEqual(ClientNackAction.DeadLetter, outcome.ItemResults[1].Settlement.NackAction);
        Assert.IsNotNull(outcome.ItemResults[0].Settlement.FaultPublishes);
        Assert.IsNotNull(outcome.ItemResults[1].Settlement.FaultPublishes);
    }

    [TestMethod]
    public async Task MessageDispatcher_DispatchBatch_AttachesBatchLevelOutgoingToLastItemOnly()
    {
        var timeProvider = new ManualTimeProvider(new DateTimeOffset(2026, 7, 1, 0, 0, 0, TimeSpan.Zero));
        var registry = new MessageTypeRegistry(new DefaultMessageTypeNameFormatter());
        var serializer = new SystemTextJsonMessageSerializer();
        var state = new ScriptedBatchConsumerState { FailAttempts = 0, PublishOnBatch = true };

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(state);
        services.AddScoped<ScriptedBatchConsumer>();
        services.AddScoped<ConsumeContextAccessor>();
        await using ServiceProvider provider = services.BuildServiceProvider();

        ClientConfigurationSnapshot snapshot = BuildSnapshot(cfg =>
        {
            cfg.ReceiveEndpoint("telemetry-out", ep =>
            {
                ep.ConfigureBatchConsumer<ScriptedBatchConsumer, TelemetryEvent>();
            });
        }, registry);

        var dispatcher = new MessageDispatcher(
            provider.GetRequiredService<IServiceScopeFactory>(),
            snapshot,
            registry,
            serializer,
            new MessageUpcasterPipeline([]),
            NullLogger<MessageDispatcher>.Instance,
            timeProvider);
        ClientEndpointRegistration endpoint = snapshot.Endpoints.Single();

        BatchCandidateResult c1 = await dispatcher.PrepareBatchCandidateAsync(
            endpoint,
            new ReceivedClientDelivery("d1", SerializeEnvelope(registry, serializer, new TelemetryEvent("e1")), CreateReceiveInfo("d1"), ExpectsResponse: false),
            TestContext.CancellationToken);
        BatchCandidateResult c2 = await dispatcher.PrepareBatchCandidateAsync(
            endpoint,
            new ReceivedClientDelivery("d2", SerializeEnvelope(registry, serializer, new TelemetryEvent("e2")), CreateReceiveInfo("d2"), ExpectsResponse: false),
            TestContext.CancellationToken);

        BatchDispatchOutcome outcome = await dispatcher.DispatchBatchAsync<TelemetryEvent>(
            endpoint,
            [c1.Item!, c2.Item!],
            BatchCompletionMode.MessageLimit,
            TestContext.CancellationToken);

        Assert.IsTrue(outcome.ItemResults[0].Settlement.IsAck);
        Assert.IsTrue(outcome.ItemResults[1].Settlement.IsAck);
        Assert.AreEqual(0, outcome.ItemResults[0].Settlement.DownstreamPublishes?.Count ?? 0);
        Assert.AreEqual(1, outcome.ItemResults[1].Settlement.DownstreamPublishes?.Count ?? 0);
    }

    [TestMethod]
    public void KillSwitchCoordinator_RecordBatchOutcomeAndGetCreditsToGrant_ConservesAllCredits()
    {
        var timeProvider = new ManualTimeProvider();
        var policy = new KillSwitchPolicyDefinition(
            isEnabled: true,
            activationThreshold: 1,
            tripThreshold: 0.5,
            restartTimeout: TimeSpan.FromSeconds(10),
            trackingPeriod: TimeSpan.FromMinutes(1),
            handleRules: [],
            ignoreRules: []);

        using var coordinator = new KillSwitchCoordinator(
            "batch-ks",
            policy,
            timeProvider,
            NullLogger<KillSwitchCoordinator>.Instance);

        // Batch of 5 trips Closed -> Open; holds all 5 credits
        int grantedOnTrip = coordinator.RecordBatchOutcomeAndGetCreditsToGrant(
            ["d1", "d2", "d3", "d4", "d5"],
            ResilienceOutcome.TrackedFailure);
        Assert.AreEqual(0, grantedOnTrip);
        Assert.AreEqual(KillSwitchState.Open, coordinator.State);
        Assert.AreEqual(5, coordinator.HeldCredits);

        // Straggler batch of 2 while Open -> holds 2 more (total 7)
        Assert.AreEqual(0, coordinator.RecordBatchOutcomeAndGetCreditsToGrant(["s1", "s2"], ResilienceOutcome.Success));
        Assert.AreEqual(7, coordinator.HeldCredits);

        // Restart timer fires -> HalfOpen, releases 1 probe credit (6 held)
        timeProvider.Advance(TimeSpan.FromSeconds(10));
        Assert.AreEqual(KillSwitchState.HalfOpen, coordinator.State);
        Assert.AreEqual(6, coordinator.HeldCredits);

        // Probe succeeds -> Closed, restores 1 + 6 = 7 credits (zero leaks!)
        Assert.IsTrue(coordinator.TryClaimProbeDelivery("probe-1"));
        int restored = coordinator.RecordBatchOutcomeAndGetCreditsToGrant(["probe-1"], ResilienceOutcome.Success);
        Assert.AreEqual(7, restored);
        Assert.AreEqual(KillSwitchState.Closed, coordinator.State);
        Assert.AreEqual(0, coordinator.HeldCredits);
    }

    [TestMethod]
    public void GrpcProtoMapper_ToConsumeStreamInitFrame_MapsBatchCreditsSizeAndFlag()
    {
        ClientConfigurationSnapshot snapshot = BuildSnapshot(cfg =>
        {
            cfg.UseBrokerService(opts =>
            {
                opts.ApplicationName = "batch-app";
                opts.ClientInstanceId = "client-1";
            });
            cfg.ReceiveEndpoint("telemetry-grpc", ep =>
            {
                ep.ConfigureBatchConsumer<TelemetryBatchConsumer, TelemetryEvent>(b =>
                {
                    b.MessageLimit = 25;
                    b.ConcurrencyLimit = 2;
                });
            });
        });

        ClientProto.ConsumeClientFrame frame = GrpcProtoMapper.ToConsumeStreamInitFrame(snapshot.Options, snapshot.Endpoints.Single());
        Assert.AreEqual(50, frame.Init.InitialCredits);
        Assert.AreEqual(25, frame.Init.ReceiveBatchSize);
        Assert.IsTrue(frame.Init.AllowPipelinedBatchDelivery);
    }

    private static ClientConfigurationSnapshot BuildSnapshot(
        Action<ServiceBrokerClientConfigurator> configure,
        MessageTypeRegistry? registry = null)
    {
        var configurator = new ServiceBrokerClientConfigurator();
        configurator.UseBrokerService(opts =>
        {
            opts.ServiceAddress = new Uri("http://localhost:5099");
            opts.ApplicationName = "batch-tests";
            opts.ClientInstanceId = "test-instance";
        });
        configure(configurator);
        return configurator.BuildSnapshot(
            registry ?? new MessageTypeRegistry(new DefaultMessageTypeNameFormatter()),
            new KebabCaseEndpointNameFormatter());
    }

    private static ServiceBrokerReceiveInfo CreateReceiveInfo(string deliveryId) =>
        new(
            DeliveryId: deliveryId,
            ConversationGroupId: Guid.NewGuid(),
            ConversationHandle: Guid.NewGuid(),
            MessageSequenceNumber: 1,
            ServiceName: "//servicebroker.net/services/telemetry-batch",
            ContractName: "//servicebroker.net/v1/contracts/messaging",
            RetryAttempt: 0,
            RedeliveryAttempt: 0,
            LeaseExpiresAt: DateTimeOffset.UtcNow.AddSeconds(30));

    private static MessageEnvelope CreateEnvelope<TMessage>(
        MessageTypeRegistry registry,
        SystemTextJsonMessageSerializer serializer,
        TMessage payload,
        Guid? correlationId = null,
        Guid? conversationId = null,
        DateTimeOffset? sentAt = null,
        DateTimeOffset? expiresAt = null)
        where TMessage : class
    {
        RegisteredMessageType reg = registry.Register<TMessage>();
        JsonElement jsonPayload = serializer.SerializePayload(payload, typeof(TMessage));
        return new MessageEnvelope
        {
            EnvelopeVersion = "1.0",
            MessageId = Guid.CreateVersion7(),
            MessageType = reg.PrimaryUrn,
            MessageTypes = reg.MessageTypes,
            SchemaVersion = reg.SchemaVersion,
            CorrelationId = correlationId,
            ConversationId = conversationId,
            SentAt = sentAt ?? DateTimeOffset.UtcNow,
            ExpiresAt = expiresAt,
            SourceService = "urn:service:producer",
            Payload = jsonPayload,
        };
    }

    private static byte[] SerializeEnvelope<TMessage>(
        MessageTypeRegistry registry,
        SystemTextJsonMessageSerializer serializer,
        TMessage payload,
        DateTimeOffset? expiresAt = null)
        where TMessage : class =>
        serializer.SerializeEnvelope(CreateEnvelope(registry, serializer, payload, expiresAt: expiresAt)).ToArray();

    private static BufferedBatchItem CreateBufferedItem(string deliveryId, TelemetryEvent payload, DateTimeOffset receivedAt)
    {
        var envelope = new MessageEnvelope
        {
            EnvelopeVersion = "1.0",
            MessageId = Guid.CreateVersion7(),
            MessageType = "urn:message:ut:telemetry-event:v1",
            MessageTypes = ["urn:message:ut:telemetry-event:v1"],
            SchemaVersion = 1,
            SentAt = receivedAt,
            SourceService = "urn:service:producer",
            Payload = JsonDocument.Parse("{}").RootElement.Clone(),
        };

        return new BufferedBatchItem(
            new ReceivedClientDelivery(deliveryId, ReadOnlyMemory<byte>.Empty, CreateReceiveInfo(deliveryId), ExpectsResponse: false),
            envelope,
            payload,
            typeof(TelemetryEvent),
            typeof(TelemetryBatchConsumer),
            "urn:message:ut:telemetry-event:v1",
            new AtomicOutgoingBuffer(1024 * 1024),
            receivedAt,
            redeliveryAttempt: 0,
            receiveContext: null,
            startTimestamp: 0);
    }

    private sealed record TelemetryEvent(string Value);

    private sealed record AuditEvent(string Action);

    private sealed record NotificationEvent(string Text);

    private sealed class TelemetryBatchConsumer : IConsumer<Batch<TelemetryEvent>>
    {
        public Task ConsumeAsync(ConsumeContext<Batch<TelemetryEvent>> context, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }

    private sealed class AlternateTelemetryBatchConsumer : IConsumer<Batch<TelemetryEvent>>
    {
        public Task ConsumeAsync(ConsumeContext<Batch<TelemetryEvent>> context, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }

    private sealed class TelemetrySingleConsumer : IConsumer<TelemetryEvent>
    {
        public Task ConsumeAsync(ConsumeContext<TelemetryEvent> context, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }

    private sealed class AuditBatchConsumer : IConsumer<Batch<AuditEvent>>
    {
        public Task ConsumeAsync(ConsumeContext<Batch<AuditEvent>> context, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }

    private sealed class NotificationSingleConsumer : IConsumer<NotificationEvent>
    {
        public Task ConsumeAsync(ConsumeContext<NotificationEvent> context, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }

    private sealed class NestedBatchConsumer<T> : IConsumer<Batch<Batch<T>>>
        where T : class
    {
        public Task ConsumeAsync(ConsumeContext<Batch<Batch<T>>> context, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }

    private sealed class TelemetryBatchDefinition : ConsumerDefinition<TelemetryBatchConsumer>
    {
        public TelemetryBatchDefinition()
        {
            EndpointName = "telemetry-def";
        }

        protected override void ConfigureConsumer(IReceiveEndpointConfigurator endpointConfigurator)
        {
            endpointConfigurator.ConfigureBatchConsumer<TelemetryBatchConsumer, TelemetryEvent>(batch =>
            {
                batch.MessageLimit = 40;
                batch.TimeLimit = TimeSpan.FromSeconds(4);
                batch.ConcurrencyLimit = 2;
            });
        }
    }

    private sealed class ScriptedBatchConsumerState
    {
        public int FailAttempts { get; set; }
        public bool PublishOnBatch { get; set; }
        public int Attempts { get; set; }
    }

    private interface IOrderEvent;

    private sealed record OrderCreatedEvent(string OrderId) : IOrderEvent;

    private sealed class OrderEventBaseSingleConsumer : IConsumer<IOrderEvent>
    {
        public Task ConsumeAsync(ConsumeContext<IOrderEvent> context, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }

    private sealed class OrderCreatedBatchConsumer : IConsumer<Batch<OrderCreatedEvent>>
    {
        public Task ConsumeAsync(ConsumeContext<Batch<OrderCreatedEvent>> context, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }

    private sealed class OrderCreatedSingleConsumer : IConsumer<OrderCreatedEvent>
    {
        public Task ConsumeAsync(ConsumeContext<OrderCreatedEvent> context, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }

    private sealed class OrderEventBaseBatchConsumer : IConsumer<Batch<IOrderEvent>>
    {
        public Task ConsumeAsync(ConsumeContext<Batch<IOrderEvent>> context, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }

    private sealed class ScriptedBatchConsumer(ScriptedBatchConsumerState state) : IConsumer<Batch<TelemetryEvent>>
    {
        public async Task ConsumeAsync(ConsumeContext<Batch<TelemetryEvent>> context, CancellationToken cancellationToken)
        {
            int attempt = ++state.Attempts;
            if (state.PublishOnBatch)
            {
                await context.PublishAsync(new AuditEvent($"attempt-{attempt}"), cancellationToken).ConfigureAwait(false);
            }

            if (attempt <= state.FailAttempts)
            {
                throw new InvalidOperationException($"Simulated batch failure on attempt {attempt}.");
            }
        }
    }
}
