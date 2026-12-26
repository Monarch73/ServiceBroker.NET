extern alias ClientAsm;

using System.Diagnostics.Metrics;
using Grpc.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Testing;
using ClientProto = ClientAsm::ServiceBroker.Net.Protocol.V1;

namespace ServiceBroker.Net.Tests.Unit;

[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class TemporaryEndpointClientUnitTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public void TemporaryEndpoint_NamedAndDefaultOverloads_ApplyExpectedDefaults()
    {
        var configurator = new ServiceBrokerClientConfigurator();
        configurator.UseBrokerService(opts =>
        {
            opts.ApplicationName = "catalog-api";
            opts.ClientInstanceId = "pod-01";
        });
        configurator.TemporaryEndpoint("cache-sync", ep => ep.ConfigureConsumer<CacheSyncConsumer>());
        configurator.TemporaryEndpoint(ep => ep.ConfigureConsumer<SecondCacheSyncConsumer>());

        ClientConfigurationSnapshot snapshot = configurator.BuildSnapshot(
            new MessageTypeRegistry(),
            new KebabCaseEndpointNameFormatter());

        Assert.AreEqual(2, snapshot.Endpoints.Count);

        ClientEndpointRegistration named = snapshot.Endpoints.Single(
            e => e.ConsumerBindings.Any(b => b.ConsumerType == typeof(CacheSyncConsumer)));
        ClientEndpointRegistration defaultPrefixed = snapshot.Endpoints.Single(
            e => e.ConsumerBindings.Any(b => b.ConsumerType == typeof(SecondCacheSyncConsumer)));

        Assert.IsTrue(named.IsTemporary);
        Assert.AreEqual(TimeSpan.FromMinutes(5), named.OrphanTtl);
        Assert.IsFalse(named.EnableDeadLetterQueue);
        Assert.AreEqual(ServiceBrokerDiagnostics.TemporaryEndpointMetricLabel, named.MetricEndpointName);
        StringAssert.StartsWith(named.EndpointName, "tmp-cache-sync-", StringComparison.Ordinal);

        Assert.IsTrue(defaultPrefixed.IsTemporary);
        Assert.AreEqual(TimeSpan.FromMinutes(5), defaultPrefixed.OrphanTtl);
        Assert.IsFalse(defaultPrefixed.EnableDeadLetterQueue);
        StringAssert.StartsWith(defaultPrefixed.EndpointName, "tmp-catalog-api-", StringComparison.Ordinal);
    }

    [TestMethod]
    public void TemporaryEndpoint_DeclaredBeforeUseBrokerService_DefersSlugGenerationUntilBuildSnapshot()
    {
        var configurator = new ServiceBrokerClientConfigurator();
        configurator.TemporaryEndpoint(ep =>
        {
            ep.TtlAfterDisconnect = TimeSpan.FromMinutes(2);
            ep.EnableDeadLetterQueue = true;
            ep.ConfigureConsumer<CacheSyncConsumer>();
        });
        configurator.UseBrokerService(opts =>
        {
            opts.ApplicationName = "inventory-service";
            opts.ClientInstanceId = "node-alpha";
        });

        ClientConfigurationSnapshot snapshot = configurator.BuildSnapshot(
            new MessageTypeRegistry(),
            new KebabCaseEndpointNameFormatter());

        ClientEndpointRegistration ep = snapshot.Endpoints.Single();
        string expectedSlug = TemporaryEndpointSlugGenerator.Generate("inventory-service", "node-alpha");

        Assert.AreEqual(expectedSlug, ep.EndpointName);
        Assert.IsTrue(ep.IsTemporary);
        Assert.AreEqual(TimeSpan.FromMinutes(2), ep.OrphanTtl);
        Assert.IsTrue(ep.EnableDeadLetterQueue);
    }

    [TestMethod]
    public void SlugGenerator_SanitizesAndTruncatesLongPrefixesDeterministicallyWithoutCollisions()
    {
        const string instanceId = "replica-abc-123";

        string slugUpper = TemporaryEndpointSlugGenerator.Generate("  Cache.Sync / Live!!  ", instanceId);
        string slugRedundantTmp = TemporaryEndpointSlugGenerator.Generate("tmp-cache-sync-live", instanceId);
        string slugEmpty = TemporaryEndpointSlugGenerator.Generate("   ", instanceId);
        string slugPunctuationOnly = TemporaryEndpointSlugGenerator.Generate("!!!---___", instanceId);

        Assert.AreEqual(slugUpper, slugRedundantTmp);
        StringAssert.StartsWith(slugUpper, "tmp-cache-sync-live-", StringComparison.Ordinal);
        StringAssert.StartsWith(slugEmpty, "tmp-ep-", StringComparison.Ordinal);
        StringAssert.StartsWith(slugPunctuationOnly, "tmp-ep-", StringComparison.Ordinal);

        // Deterministic across reconnects for the same instance, distinct across instances.
        Assert.AreEqual(slugUpper, TemporaryEndpointSlugGenerator.Generate("cache-sync-live", instanceId));
        Assert.AreNotEqual(slugUpper, TemporaryEndpointSlugGenerator.Generate("cache-sync-live", "replica-xyz-999"));

        // Long prefixes sharing the first 50 chars must truncate <= 64 chars without collisions.
        string sharedPrefix = new('a', 50);
        string longA = TemporaryEndpointSlugGenerator.Generate($"{sharedPrefix}-one", instanceId);
        string longB = TemporaryEndpointSlugGenerator.Generate($"{sharedPrefix}-two", instanceId);

        Assert.AreNotEqual(longA, longB);
        Assert.IsLessThanOrEqualTo(64, longA.Length);
        Assert.IsLessThanOrEqualTo(64, longB.Length);
        Assert.IsLessThanOrEqualTo(66, $"q_{longA}".Length);
        Assert.IsLessThanOrEqualTo(70, $"q_{longA}_dlq".Length);
    }

    [TestMethod]
    public void BuildSnapshot_DuplicateTemporaryPrefixOrInvalidTtl_ThrowsConfigurationException()
    {
        var duplicateExplicit = new ServiceBrokerClientConfigurator();
        duplicateExplicit.UseBrokerService(opts => opts.ClientInstanceId = "pod-1");
        duplicateExplicit.TemporaryEndpoint("cache-sync", ep => ep.ConfigureConsumer<CacheSyncConsumer>());
        duplicateExplicit.TemporaryEndpoint("CACHE-SYNC", ep => ep.ConfigureConsumer<SecondCacheSyncConsumer>());

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => duplicateExplicit.BuildSnapshot(new MessageTypeRegistry(), new KebabCaseEndpointNameFormatter()));

        var duplicateWithDefault = new ServiceBrokerClientConfigurator();
        duplicateWithDefault.UseBrokerService(opts =>
        {
            opts.ApplicationName = "orders-api";
            opts.ClientInstanceId = "pod-1";
        });
        duplicateWithDefault.TemporaryEndpoint(ep => ep.ConfigureConsumer<CacheSyncConsumer>());
        duplicateWithDefault.TemporaryEndpoint("orders-api", ep => ep.ConfigureConsumer<SecondCacheSyncConsumer>());

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => duplicateWithDefault.BuildSnapshot(new MessageTypeRegistry(), new KebabCaseEndpointNameFormatter()));

        var ttlTooShort = new ServiceBrokerClientConfigurator();
        ttlTooShort.UseBrokerService(opts => opts.ClientInstanceId = "pod-1");
        ttlTooShort.TemporaryEndpoint("short-ttl", ep => ep.TtlAfterDisconnect = TimeSpan.FromMilliseconds(500));

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => ttlTooShort.BuildSnapshot(new MessageTypeRegistry(), new KebabCaseEndpointNameFormatter()));

        var ttlTooLong = new ServiceBrokerClientConfigurator();
        ttlTooLong.UseBrokerService(opts => opts.ClientInstanceId = "pod-1");
        ttlTooLong.TemporaryEndpoint("long-ttl", ep => ep.TtlAfterDisconnect = TimeSpan.FromHours(24).Add(TimeSpan.FromSeconds(1)));

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => ttlTooLong.BuildSnapshot(new MessageTypeRegistry(), new KebabCaseEndpointNameFormatter()));
    }

    [TestMethod]
    public void TemporaryEndpoint_WithConsumerDefinitionAndConfigureEndpoints_InheritsDefaultsWithoutClobberingSlugOrCreatingDurableDuplicate()
    {
        var configurator = new ServiceBrokerClientConfigurator();
        configurator.UseBrokerService(opts =>
        {
            opts.ApplicationName = "catalog-api";
            opts.ClientInstanceId = "pod-77";
        });
        configurator.AddConsumer<DefinedTempConsumer, DefinedTempConsumerDefinition>();
        configurator.TemporaryEndpoint("live-reload", ep =>
        {
            ep.TtlAfterDisconnect = TimeSpan.FromMinutes(3);
            ep.ConfigureConsumer<DefinedTempConsumer>();
        });
        configurator.ConfigureEndpoints();

        ClientConfigurationSnapshot snapshot = configurator.BuildSnapshot(
            new MessageTypeRegistry(),
            new KebabCaseEndpointNameFormatter());

        Assert.AreEqual(1, snapshot.Endpoints.Count);
        ClientEndpointRegistration ep = snapshot.Endpoints[0];

        Assert.IsTrue(ep.IsTemporary);
        Assert.AreEqual(TemporaryEndpointSlugGenerator.Generate("live-reload", "pod-77"), ep.EndpointName);
        Assert.AreEqual(TimeSpan.FromMinutes(3), ep.OrphanTtl);
        Assert.IsFalse(ep.EnableDeadLetterQueue);
        Assert.AreEqual(4, ep.ConcurrencyLimit);
        Assert.IsTrue(ep.PublishFaults);
    }

    [TestMethod]
    public void GrpcProtoMapper_MapsTemporaryEndpointFieldsAndUnregisterRequest()
    {
        var options = new ServiceBrokerClientOptions
        {
            ApplicationName = "web-edge",
            ClientInstanceId = "edge-9",
        };
        var endpoint = new ClientEndpointRegistration(
            EndpointName: "tmp-cache-1234567890ab",
            ConcurrencyLimit: 2,
            ReceiveBatchSize: 10,
            ReceiveWaitTimeout: TimeSpan.FromSeconds(5),
            EnableNativePoisonMessageHandling: true,
            PoisonRollbackThreshold: 3,
            UnhandledMessagePolicy: UnhandledMessagePolicy.LogAndDiscard,
            ExpiredMessagePolicy: ExpiredMessagePolicy.Discard,
            ConsumerBindings: [],
            EndpointConsumeFilterTypes: [],
            ImmediateRetryPolicy: RetryPolicyDefinition.Disabled,
            DelayedRedeliveryPolicy: RetryPolicyDefinition.Disabled,
            IsTemporary: true,
            OrphanTtl: TimeSpan.FromSeconds(90),
            EnableDeadLetterQueue: false);

        ClientProto.RegisterEndpointRequest regRequest = GrpcProtoMapper.ToRegisterEndpointRequest(options, endpoint, 5000);
        ClientProto.ConsumeClientFrame initFrame = GrpcProtoMapper.ToConsumeStreamInitFrame(options, endpoint);
        ClientProto.UnregisterEndpointRequest unregRequest = GrpcProtoMapper.ToUnregisterEndpointRequest(options.ClientInstanceId, endpoint.EndpointName);

        Assert.IsTrue(regRequest.IsTemporary);
        Assert.AreEqual(90, regRequest.OrphanTtlSeconds);
        Assert.IsFalse(regRequest.EnableDeadLetterQueue);

        Assert.IsTrue(initFrame.Init.IsTemporary);
        Assert.AreEqual("edge-9", unregRequest.ClientInstanceId);
        Assert.AreEqual("tmp-cache-1234567890ab", unregRequest.EndpointName);
    }

    [TestMethod]
    public void GrpcRpcExceptionMapper_TranslateTemporaryRegistration_MapsExpectedExceptions()
    {
        var failedPrecondition = new RpcException(new Status(StatusCode.FailedPrecondition, "AllowTemporaryEndpointDdl is false"));
        Exception? mappedPrecondition = GrpcRpcExceptionMapper.TranslateTemporaryRegistration(
            failedPrecondition,
            "tmp-cache-a",
            "Register failed");
        Assert.IsInstanceOfType<ServiceBrokerConfigurationException>(mappedPrecondition);

        var resourceExhausted = new RpcException(new Status(StatusCode.ResourceExhausted, "MaxTemporaryEndpoints reached"));
        Exception? mappedLimit = GrpcRpcExceptionMapper.TranslateTemporaryRegistration(
            resourceExhausted,
            "tmp-cache-a",
            "Register failed");
        var limitEx = Assert.IsInstanceOfType<TemporaryEndpointLimitExceededException>(mappedLimit);
        Assert.AreEqual("tmp-cache-a", limitEx.EndpointName);

        var unavailable = new RpcException(new Status(StatusCode.Unavailable, "Broker restarting"));
        Assert.IsNull(GrpcRpcExceptionMapper.TranslateTemporaryRegistration(unavailable, "tmp-cache-a", "Register failed"));
    }

    [TestMethod]
    public void ServiceBrokerDiagnostics_GetMetricDestinationName_CollapsesOnlyTemporaryEndpoints()
    {
        Assert.AreEqual(
            ServiceBrokerDiagnostics.TemporaryEndpointMetricLabel,
            ServiceBrokerDiagnostics.GetMetricDestinationName("tmp-cache-abc123def456", isTemporary: true));
        Assert.AreEqual(
            "orders",
            ServiceBrokerDiagnostics.GetMetricDestinationName("orders", isTemporary: false));
    }

    [TestMethod]
    public async Task DeliveryExecutionCoordinator_DownstreamSendToTemporaryEndpoint_EmitsBoundedTmpMetricDestination()
    {
        const string tempDownstreamSlug = "tmp-downstream-1234567890ab";
        var recordedDestinations = new List<string>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = static (instrument, meterListener) =>
        {
            if (instrument.Meter.Name == ServiceBrokerMetrics.MeterName
                && instrument.Name == "servicebroker.messages.sent")
            {
                meterListener.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((_, _, tags, _) =>
        {
            string? destination = null;
            string? component = null;
            foreach (KeyValuePair<string, object?> tag in tags)
            {
                if (tag.Key == ServiceBrokerDiagnostics.Tags.MessagingDestinationName)
                {
                    destination = tag.Value as string;
                }
                else if (tag.Key == ServiceBrokerDiagnostics.Tags.ServiceBrokerComponent)
                {
                    component = tag.Value as string;
                }
            }

            if (component == ServiceBrokerDiagnostics.Components.Client && destination is not null)
            {
                lock (recordedDestinations)
                {
                    recordedDestinations.Add(destination);
                }
            }
        });
        listener.Start();

        var services = new ServiceCollection();
        services.AddServiceBrokerTestHarness(cfg =>
        {
            cfg.UseBrokerService(opts => opts.ClientInstanceId = "metric-forward-instance");
            cfg.ReceiveEndpoint("orders-forwarder", ep => ep.ConfigureConsumer<ForwardToTempConsumer>());
        });

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        CancellationToken ct = TestContext.CancellationToken;
        await harness.StartAsync(ct);

        ISendEndpoint orders = await harness.Bus.GetSendEndpointAsync("orders-forwarder", ct);
        await orders.SendAsync(new CacheInvalidated("k-1"), ct);

        Assert.IsTrue(await harness.Consumed.AnyAsync<CacheInvalidated>(cancellationToken: ct));
        Assert.IsTrue(await harness.Sent.AnyAsync(r => r.EndpointName == tempDownstreamSlug && r.FromConsumerAck, cancellationToken: ct));

        await harness.StopAsync(ct);

        string[] snapshot;
        lock (recordedDestinations)
        {
            snapshot = [.. recordedDestinations];
        }

        CollectionAssert.Contains(snapshot, ServiceBrokerDiagnostics.TemporaryEndpointMetricLabel);
        CollectionAssert.DoesNotContain(snapshot, tempDownstreamSlug);
    }

    [TestMethod]
    public async Task TestHarness_TemporaryEndpoints_FanOutAndUnregisterOnStopAsync()
    {
        var services = new ServiceCollection();
        services.AddServiceBrokerTestHarness(cfg =>
        {
            cfg.UseBrokerService(opts => opts.ClientInstanceId = "fanout-instance");
            cfg.TemporaryEndpoint("cache-a", ep => ep.ConfigureConsumer<CacheSyncConsumer>());
            cfg.TemporaryEndpoint("cache-b", ep => ep.ConfigureConsumer<SecondCacheSyncConsumer>());
        });

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        ClientConfigurationSnapshot snapshot = provider.GetRequiredService<ClientConfigurationSnapshot>();

        string slugA = snapshot.Endpoints.Single(e => e.EndpointName.StartsWith("tmp-cache-a-", StringComparison.Ordinal)).EndpointName;
        string slugB = snapshot.Endpoints.Single(e => e.EndpointName.StartsWith("tmp-cache-b-", StringComparison.Ordinal)).EndpointName;

        await harness.StartAsync(TestContext.CancellationToken);

        Assert.IsTrue(harness.HasRegisteredEndpoint(slugA));
        Assert.IsTrue(harness.HasRegisteredEndpoint(slugB));

        await harness.Bus.PublishAsync(new CacheInvalidated("sku-42"), TestContext.CancellationToken);

        Assert.IsTrue(await harness.GetConsumerHarness<CacheSyncConsumer>().Consumed.AnyAsync<CacheInvalidated>(
            cancellationToken: TestContext.CancellationToken));
        Assert.IsTrue(await harness.GetConsumerHarness<SecondCacheSyncConsumer>().Consumed.AnyAsync<CacheInvalidated>(
            cancellationToken: TestContext.CancellationToken));

        await harness.StopAsync(TestContext.CancellationToken);

        Assert.IsFalse(harness.HasRegisteredEndpoint(slugA));
        Assert.IsFalse(harness.HasRegisteredEndpoint(slugB));
    }

    [TestMethod]
    public async Task TestHarness_OrphanedTemporaryEndpoint_ReapedAfterVirtualTtlExpires()
    {
        var timeProvider = new ManualTimeProvider();
        var services = new ServiceCollection();
        services.AddServiceBrokerTestHarness(
            cfg =>
            {
                cfg.UseBrokerService(opts => opts.ClientInstanceId = "orphan-node");
                cfg.TemporaryEndpoint("ephemeral", ep =>
                {
                    ep.TtlAfterDisconnect = TimeSpan.FromSeconds(15);
                    ep.ConfigureConsumer<CacheSyncConsumer>();
                });
            },
            h => h.TimeProvider = timeProvider);

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        IBrokerGrpcTransport transport = provider.GetRequiredService<IBrokerGrpcTransport>();
        ClientConfigurationSnapshot snapshot = provider.GetRequiredService<ClientConfigurationSnapshot>();
        ClientEndpointRegistration tempEndpoint = snapshot.Endpoints.Single();

        // Simulate abrupt client crash: register and open stream directly, then dispose stream without calling UnregisterEndpointAsync.
        await transport.RegisterEndpointAsync(tempEndpoint, TestContext.CancellationToken);
        IBrokerConsumeStream stream = await transport.OpenConsumeStreamAsync(tempEndpoint, TestContext.CancellationToken);
        Assert.IsTrue(harness.HasRegisteredEndpoint(tempEndpoint.EndpointName));

        await stream.DisposeAsync();
        await timeProvider.WaitForOneShotTimerAsync(TimeSpan.FromSeconds(15), cancellationToken: TestContext.CancellationToken);

        // Before TTL elapses, endpoint remains registered.
        timeProvider.Advance(TimeSpan.FromSeconds(14));
        Assert.IsTrue(harness.HasRegisteredEndpoint(tempEndpoint.EndpointName));

        // Once TTL expires, virtual-time reaper removes endpoint and subscriptions cleanly.
        timeProvider.Advance(TimeSpan.FromSeconds(1));
        Assert.IsFalse(harness.HasRegisteredEndpoint(tempEndpoint.EndpointName));

        await harness.Bus.PublishAsync(new CacheInvalidated("after-reap"), TestContext.CancellationToken);
        Assert.AreEqual(0, harness.GetPendingDeliveryCount(tempEndpoint.EndpointName));
    }

    [TestMethod]
    public async Task TestHarness_TemporaryEndpointWithoutDlq_SuppressesDeadLetterWhilePublishingFault()
    {
        var services = new ServiceCollection();
        services.AddServiceBrokerTestHarness(cfg =>
        {
            cfg.UseBrokerService(opts => opts.ClientInstanceId = "fault-node");
            cfg.TemporaryEndpoint("no-dlq", ep =>
            {
                ep.EnableDeadLetterQueue = false;
                ep.PublishFaults = true;
                ep.ConfigureConsumer<AlwaysFailingTempConsumer>();
            });
            cfg.ReceiveEndpoint("fault-audit", ep => ep.ConfigureConsumer<FaultObserverConsumer>());
        });

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        await harness.Bus.PublishAsync(new CacheInvalidated("boom"), TestContext.CancellationToken);

        Assert.IsTrue(await harness.GetConsumerHarness<FaultObserverConsumer>().Consumed.AnyAsync<Fault<CacheInvalidated>>(
            cancellationToken: TestContext.CancellationToken));
        Assert.AreEqual(0, harness.DeadLettered.Count);

        await harness.StopAsync(TestContext.CancellationToken);
    }

    private sealed record CacheInvalidated(string Key);

    private sealed class CacheSyncConsumer : IConsumer<CacheInvalidated>
    {
        public Task ConsumeAsync(ConsumeContext<CacheInvalidated> context, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }

    private sealed class SecondCacheSyncConsumer : IConsumer<CacheInvalidated>
    {
        public Task ConsumeAsync(ConsumeContext<CacheInvalidated> context, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }

    private sealed class AlwaysFailingTempConsumer : IConsumer<CacheInvalidated>
    {
        public Task ConsumeAsync(ConsumeContext<CacheInvalidated> context, CancellationToken cancellationToken) =>
            throw new InvalidOperationException("Simulated terminal consumer failure.");
    }

    private sealed class FaultObserverConsumer : IConsumer<Fault<CacheInvalidated>>
    {
        public Task ConsumeAsync(ConsumeContext<Fault<CacheInvalidated>> context, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }

    private sealed class DefinedTempConsumer : IConsumer<CacheInvalidated>
    {
        public Task ConsumeAsync(ConsumeContext<CacheInvalidated> context, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }

    private sealed class ForwardToTempConsumer : IConsumer<CacheInvalidated>
    {
        public async Task ConsumeAsync(ConsumeContext<CacheInvalidated> context, CancellationToken cancellationToken)
        {
            ISendEndpoint sendEndpoint = await context
                .GetSendEndpointAsync("tmp-downstream-1234567890ab", cancellationToken)
                .ConfigureAwait(false);
            await sendEndpoint.SendAsync(context.Message, cancellationToken).ConfigureAwait(false);
        }
    }

    private sealed class RecordingConsumeStream : IBrokerConsumeStream
    {
        public DeliverySettlementRequest? LastSettlement { get; private set; }

        public IAsyncEnumerable<ConsumeServerEvent> ReadEventsAsync(CancellationToken cancellationToken) =>
            AsyncEnumerable.Empty<ConsumeServerEvent>();

        public Task SendSettlementAsync(DeliverySettlementRequest settlement, CancellationToken cancellationToken)
        {
            LastSettlement = settlement;
            return Task.CompletedTask;
        }

        public Task GrantCreditsAsync(int additionalCredits, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task SendHeartbeatAsync(string deliveryId, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task SendDrainAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task CompleteRequestsAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class DefinedTempConsumerDefinition : ConsumerDefinition<DefinedTempConsumer>
    {
        public DefinedTempConsumerDefinition()
        {
            EndpointName = "should-not-override-temp-slug";
            ConcurrentMessageLimit = 4;
            PublishFaults = true;
        }
    }
}
