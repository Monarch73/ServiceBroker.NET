using System.Collections.Concurrent;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.EntityFrameworkCore;
using ServiceBroker.Net.EntityFrameworkCore.Configuration;
using ServiceBroker.Net.EntityFrameworkCore.Runtime;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Outbox;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Sagas;
using ServiceBroker.Net.Testing;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Zero-Docker <see cref="ITestHarness"/> verification for topic wildcard fan-out, header routing,
/// deduplication, alternate endpoints, loop prevention, scheduling, downstream publishes,
/// transactional Outbox, and Saga routing key propagation.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class TestHarnessRoutingAndAlternateTests
{
    private static readonly string[] ExpectedAllHeaderHits = ["M2", "M3"];
    private static readonly string[] ExpectedAnyHeaderHits = ["M1", "M2", "M3"];
    private static readonly string[] ExpectedCombinedHits = ["M2"];
    private static readonly string[] ExpectedTypeSwitchSequence = ["A:1", "B:2", "A:3"];
    private static readonly string[] ExpectedThreeHops = ["1", "2", "3"];

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task TopicWildcardFanOut_DeliversMatchingEndpointsAndExposesRoutingKeyExtensionProperty()
    {
        CancellationToken ct = TestContext.CancellationToken;
        var euHits = new ConcurrentQueue<(string OrderId, string? RoutingKey)>();
        var allHits = new ConcurrentQueue<(string OrderId, string? RoutingKey)>();
        var unfilteredHits = new ConcurrentQueue<(string OrderId, string? RoutingKey)>();

        await using ServiceProvider provider = BuildHarnessProvider(
            services =>
            {
                services.AddSingleton(new CaptureSlot("eu", euHits));
                services.AddSingleton(new CaptureSlot("all", allHits));
                services.AddSingleton(new CaptureSlot("unfiltered", unfilteredHits));
            },
            cfg =>
            {
                cfg.ReceiveEndpoint("eu-orders", ep =>
                {
                    ep.ConfigureConsumer<EuOrderConsumer>();
                    ep.BindRoutingKey<OrderEvent>("orders.eu.*");
                });
                cfg.ReceiveEndpoint("all-orders", ep =>
                {
                    ep.ConfigureConsumer<AllOrderConsumer>();
                    ep.BindRoutingKey<OrderEvent>("orders.#");
                });
                cfg.ReceiveEndpoint("unfiltered-orders", ep => ep.ConfigureConsumer<UnfilteredOrderConsumer>());
            },
            harnessOptions => harnessOptions.TestInactivityTimeout = TimeSpan.FromMilliseconds(100));

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(ct);

        await harness.Bus.PublishAsync(new OrderEvent("ORD-EU"), ctx => ctx.RoutingKey = "orders.eu.created", ct);
        await harness.Bus.PublishAsync(new OrderEvent("ORD-US"), ctx => ctx.RoutingKey = "orders.us.created", ct);

        await WaitUntilAsync(() => euHits.Count == 1 && allHits.Count == 2 && unfilteredHits.Count == 2, ct);
        await Task.Delay(100, ct);

        Assert.HasCount(1, euHits);
        Assert.IsTrue(euHits.TryDequeue(out (string OrderId, string? RoutingKey) eu));
        Assert.AreEqual("ORD-EU", eu.OrderId);
        Assert.AreEqual("orders.eu.created", eu.RoutingKey);

        Assert.HasCount(2, allHits);
        Assert.HasCount(2, unfilteredHits);
    }

    [TestMethod]
    public async Task OverlappingBindingsOnSameEndpoint_DeliversExactlyOneCopy()
    {
        CancellationToken ct = TestContext.CancellationToken;
        var hits = new ConcurrentQueue<(string OrderId, string? RoutingKey)>();

        await using ServiceProvider provider = BuildHarnessProvider(
            services => services.AddSingleton(new CaptureSlot("dedup", hits)),
            cfg => cfg.ReceiveEndpoint("dedup-orders", ep =>
            {
                ep.ConfigureConsumer<EuOrderConsumer>();
                ep.BindRoutingKey<OrderEvent>("orders.eu.*");
                ep.BindRoutingKey<OrderEvent>("orders.#");
                ep.BindHeaders<OrderEvent>([new("region", "eu")]);
            }),
            harnessOptions => harnessOptions.TestInactivityTimeout = TimeSpan.FromMilliseconds(100));

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(ct);

        await harness.Bus.PublishAsync(
            new OrderEvent("ORD-DEDUP"),
            ctx =>
            {
                ctx.RoutingKey = "orders.eu.created";
                ctx.Headers["region"] = "eu";
            },
            ct);

        Assert.IsTrue(await harness.Consumed.AnyAsync<OrderEvent>(e => e.OrderId == "ORD-DEDUP", ct));
        await Task.Delay(120, ct);

        Assert.HasCount(1, hits);
    }

    [TestMethod]
    public async Task HeaderAllAnyAndCombinedBinding_FiltersAccurately()
    {
        CancellationToken ct = TestContext.CancellationToken;
        var allHeaderHits = new ConcurrentQueue<string>();
        var anyHeaderHits = new ConcurrentQueue<string>();
        var combinedHits = new ConcurrentQueue<string>();

        await using ServiceProvider provider = BuildHarnessProvider(
            services =>
            {
                services.AddSingleton(new NamedHits("all", allHeaderHits));
                services.AddSingleton(new NamedHits("any", anyHeaderHits));
                services.AddSingleton(new NamedHits("combined", combinedHits));
            },
            cfg =>
            {
                cfg.ReceiveEndpoint("header-all", ep =>
                {
                    ep.ConfigureConsumer<AllHeaderConsumer>();
                    ep.BindHeaders<OrderEvent>([new("region", "eu"), new("tier", "gold")], HeaderMatchMode.All);
                });
                cfg.ReceiveEndpoint("header-any", ep =>
                {
                    ep.ConfigureConsumer<AnyHeaderConsumer>();
                    ep.BindHeaders<OrderEvent>([new("region", "eu"), new("tier", "gold")], HeaderMatchMode.Any);
                });
                cfg.ReceiveEndpoint("combined", ep =>
                {
                    ep.ConfigureConsumer<CombinedConsumer>();
                    ep.Bind<OrderEvent>(b => b
                        .WithRoutingKey("orders.eu.*")
                        .WithHeader("tier", "gold"));
                });
            },
            harnessOptions => harnessOptions.TestInactivityTimeout = TimeSpan.FromMilliseconds(100));

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(ct);

        // Matches: any only (region=eu, tier=silver, key=orders.us.created)
        await harness.Bus.PublishAsync(new OrderEvent("M1"), ctx =>
        {
            ctx.RoutingKey = "orders.us.created";
            ctx.Headers["region"] = "eu";
            ctx.Headers["tier"] = "silver";
        }, ct);

        // Matches: all, any, combined (region=eu, tier=gold, key=orders.eu.created)
        await harness.Bus.PublishAsync(new OrderEvent("M2"), ctx =>
        {
            ctx.RoutingKey = "orders.eu.created";
            ctx.Headers["region"] = "eu";
            ctx.Headers["tier"] = "gold";
        }, ct);

        // Matches: all, any only (wrong routing key for combined)
        await harness.Bus.PublishAsync(new OrderEvent("M3"), ctx =>
        {
            ctx.RoutingKey = "orders.us.created";
            ctx.Headers["region"] = "eu";
            ctx.Headers["tier"] = "gold";
        }, ct);

        await WaitUntilAsync(() => allHeaderHits.Count == 2 && anyHeaderHits.Count == 3 && combinedHits.Count == 1, ct);
        await Task.Delay(100, ct);

        CollectionAssert.AreEquivalent(ExpectedAllHeaderHits, allHeaderHits.ToArray());
        CollectionAssert.AreEquivalent(ExpectedAnyHeaderHits, anyHeaderHits.ToArray());
        CollectionAssert.AreEquivalent(ExpectedCombinedHits, combinedHits.ToArray());
    }

    [TestMethod]
    public async Task AlternateEndpoints_GlobalPerUrnAndLoopPrevention_WorkWithParity()
    {
        CancellationToken ct = TestContext.CancellationToken;
        string specialUrn = new DefaultMessageTypeNameFormatter().FormatMessageType(typeof(SpecialEvent));
        var globalHits = new ConcurrentQueue<(string? Reason, string? Endpoint, string? RoutingKey)>();
        var perTypeHits = new ConcurrentQueue<(string? Reason, string? Endpoint, string? RoutingKey)>();

        await using ServiceProvider provider = BuildHarnessProvider(
            services =>
            {
                services.AddSingleton(new AlternateCapture(globalHits, perTypeHits));
            },
            cfg =>
            {
                cfg.ReceiveEndpoint("orders-eu", ep =>
                {
                    ep.ConfigureConsumer<OrderEventNoOpConsumer>();
                    ep.BindRoutingKey<OrderEvent>("orders.eu.*");
                });
                cfg.ReceiveEndpoint("global-alt", ep =>
                {
                    ep.ConfigureConsumer<GlobalAlternateRepublishingConsumer>();
                    ep.BindHeaders<OrderEvent>(new Dictionary<string, string>
                    {
                        [ServiceBrokerHeaders.AlternateReason] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers,
                    });
                });
                cfg.ReceiveEndpoint("special-alt", ep =>
                {
                    ep.ConfigureConsumer<SpecialAlternateConsumer>();
                    ep.BindRoutingKey<SpecialEvent>("__alternate_only__");
                });
            },
            harnessOptions =>
            {
                harnessOptions.AlternateEndpoint = "global-alt";
                harnessOptions.AlternateEndpointsByMessageType[specialUrn] = "special-alt";
                harnessOptions.TestInactivityTimeout = TimeSpan.FromMilliseconds(100);
            });

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(ct);

        await harness.Bus.PublishAsync(new OrderEvent("UNROUTED-1"), ctx => ctx.RoutingKey = "orders.jp.created", ct);
        await harness.Bus.PublishAsync(new SpecialEvent("SPECIAL-1"), ctx => ctx.RoutingKey = "special.miss", ct);

        await WaitUntilAsync(() => globalHits.Count == AlternateRoutingHops.DefaultMaxHops && perTypeHits.Count == 1, ct);
        // Allow time for any accidental infinite loop republish from GlobalAlternateRepublishingConsumer.
        await Task.Delay(150, ct);

        Assert.HasCount(AlternateRoutingHops.DefaultMaxHops, globalHits);
        Assert.IsTrue(globalHits.TryDequeue(out (string? Reason, string? Endpoint, string? RoutingKey) globalHit));
        Assert.AreEqual(ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers, globalHit.Reason);
        Assert.AreEqual("global-alt", globalHit.Endpoint);
        Assert.AreEqual("orders.jp.created", globalHit.RoutingKey);
        while (globalHits.TryDequeue(out _))
        {
        }

        Assert.HasCount(1, perTypeHits);
        Assert.IsTrue(perTypeHits.TryDequeue(out (string? Reason, string? Endpoint, string? RoutingKey) specialHit));
        Assert.AreEqual(ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers, specialHit.Reason);
        Assert.AreEqual("special-alt", specialHit.Endpoint);
        Assert.AreEqual("special.miss", specialHit.RoutingKey);

        // Second unroutable event triggers direct unroutable republishing and must stop at default MaxAlternateRoutingHops (3).
        await harness.Bus.PublishAsync(new OrderEvent("REPAIR-1"), ctx => ctx.RoutingKey = "orders.repair", ct);
        await WaitUntilAsync(() => globalHits.Count == AlternateRoutingHops.DefaultMaxHops, ct);
        await Task.Delay(150, ct);
        Assert.HasCount(AlternateRoutingHops.DefaultMaxHops, globalHits, "Republishing from an alternate consumer must stop at MaxAlternateRoutingHops.");
        while (globalHits.TryDequeue(out _))
        {
        }

        // Verify explicit loop prevention: an unroutable publish already at MaxAlternateRoutingHops or carrying legacy sb-alternate-reason must NOT be forwarded again.
        var serializer = provider.GetRequiredService<IMessageSerializer>();
        var registry = provider.GetRequiredService<MessageTypeRegistry>();
        RegisteredMessageType orderReg = registry.Register<OrderEvent>();
        var transport = provider.GetRequiredService<IBrokerGrpcTransport>();
        foreach (Dictionary<string, string> blockedHeaders in new[]
        {
            new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                [ServiceBrokerHeaders.RoutingKey] = "orders.jp.retry",
                [ServiceBrokerHeaders.AlternateHops] = AlternateRoutingHops.DefaultMaxHops.ToString(System.Globalization.CultureInfo.InvariantCulture),
            },
            new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                [ServiceBrokerHeaders.RoutingKey] = "orders.jp.retry",
                [ServiceBrokerHeaders.AlternateReason] = "legacy-alternate-reason",
            },
        })
        {
            var loopedEnvelope = new MessageEnvelope
            {
                MessageId = Guid.CreateVersion7(),
                MessageType = orderReg.PrimaryUrn,
                MessageTypes = orderReg.MessageTypes,
                SentAt = DateTimeOffset.UtcNow,
                SourceService = "alternate-consumer",
                RoutingKey = "orders.jp.retry",
                Headers = blockedHeaders,
                Payload = serializer.SerializePayload(new OrderEvent("LOOPED"), typeof(OrderEvent)),
            };
            int matched = await transport.PublishAsync(
                new OutgoingTransportMessage(string.Empty, null, orderReg.MessageTypes, serializer.SerializeEnvelope(loopedEnvelope), "orders.jp.retry"),
                ct);
            Assert.AreEqual(0, matched);
        }

        await Task.Delay(150, ct);
        Assert.IsEmpty(globalHits, "Loop guard must prevent re-routing envelopes at MaxAlternateRoutingHops or legacy alternate-stamped envelopes.");
    }

    [TestMethod]
    public async Task AlternateConsumer_FixedRoutingKeyReachesSubscriber_AndBatchOrScopedRepublishDoesNotLoop()
    {
        CancellationToken ct = TestContext.CancellationToken;
        var euHits = new ConcurrentQueue<(string OrderId, string? RoutingKey)>();
        var altSingleHits = new ConcurrentQueue<string>();
        var altBatchHits = new ConcurrentQueue<string>();

        await using ServiceProvider provider = BuildHarnessProvider(
            services =>
            {
                services.AddSingleton(new CaptureSlot("eu", euHits));
                services.AddSingleton(new NamedHits("alt-single", altSingleHits));
                services.AddSingleton(new NamedHits("alt-batch", altBatchHits));
            },
            cfg =>
            {
                cfg.ReceiveEndpoint("eu-target", ep =>
                {
                    ep.ConfigureConsumer<EuOrderConsumer>();
                    ep.BindRoutingKey<OrderEvent>("orders.eu.fixed");
                });
                cfg.ReceiveEndpoint("alt-fix", ep =>
                {
                    ep.ConfigureConsumer<ScopedAndRepairAlternateConsumer>();
                    ep.BindHeaders<OrderEvent>(new Dictionary<string, string>
                    {
                        [ServiceBrokerHeaders.AlternateReason] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers,
                    });
                });
                cfg.ReceiveEndpoint("alt-batch", ep =>
                {
                    ep.ConfigureBatchConsumer<BatchAlternateRepublishingConsumer, SpecialEvent>(b =>
                    {
                        b.MessageLimit = 2;
                        b.TimeLimit = TimeSpan.FromMilliseconds(100);
                    });
                    ep.BindHeaders<SpecialEvent>(new Dictionary<string, string>
                    {
                        [ServiceBrokerHeaders.AlternateReason] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers,
                    });
                });
            },
            harnessOptions =>
            {
                harnessOptions.AlternateEndpoint = "alt-fix";
                harnessOptions.AlternateEndpointsByMessageType[new DefaultMessageTypeNameFormatter().FormatMessageType(typeof(SpecialEvent))] = "alt-batch";
                harnessOptions.TestInactivityTimeout = TimeSpan.FromMilliseconds(100);
            });

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(ct);

        await harness.Bus.PublishAsync(new OrderEvent("FIX-ME"), ctx => ctx.RoutingKey = "orders.miss", ct);
        await harness.Bus.PublishAsync(new SpecialEvent("BATCH-LOOP"), ctx => ctx.RoutingKey = "special.miss", ct);

        await WaitUntilAsync(() => !euHits.IsEmpty && altSingleHits.Count == AlternateRoutingHops.DefaultMaxHops && altBatchHits.Count == AlternateRoutingHops.DefaultMaxHops, ct);
        await Task.Delay(150, ct);

        Assert.HasCount(AlternateRoutingHops.DefaultMaxHops, altSingleHits, "Scoped IPublishEndpoint republish from alternate consumer must stop at MaxAlternateRoutingHops.");
        Assert.HasCount(AlternateRoutingHops.DefaultMaxHops, altBatchHits, "Batch consumer republish from alternate consumer must stop at MaxAlternateRoutingHops.");
        Assert.HasCount(AlternateRoutingHops.DefaultMaxHops, euHits, "Alternate consumer republishing with a matching routing key must reach real subscriber on each hop.");
        Assert.IsTrue(euHits.TryDequeue(out (string OrderId, string? RoutingKey) fixedHit));
        Assert.AreEqual("FIX-ME-fixed", fixedHit.OrderId);
        Assert.AreEqual("orders.eu.fixed", fixedHit.RoutingKey);
    }

    [TestMethod]
    public async Task AlternateConsumer_DownstreamMatchedConsumerPublishesUnrelatedUnroutableEvent_ReachesAlternateUntilLimit()
    {
        CancellationToken ct = TestContext.CancellationToken;
        var altOrderHits = new ConcurrentQueue<string>();
        var reportHits = new ConcurrentQueue<string>();
        var altSpecialHits = new ConcurrentQueue<string>();
        var altSpecialHops = new ConcurrentQueue<string?>();

        await using ServiceProvider provider = BuildHarnessProvider(
            services =>
            {
                services.AddSingleton(new NamedHits("alt-order", altOrderHits));
                services.AddSingleton(new NamedHits("report", reportHits));
                services.AddSingleton(new NamedHits("alt-special", altSpecialHits));
                services.AddSingleton(altSpecialHops);
            },
            static cfg =>
            {
                cfg.ReceiveEndpoint("alt-orders", static ep =>
                {
                    ep.ConfigureConsumer<AltToReportConsumer>();
                    ep.BindHeaders<OrderEvent>(new Dictionary<string, string>
                    {
                        [ServiceBrokerHeaders.AlternateReason] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers,
                    });
                });
                cfg.ReceiveEndpoint("reports", static ep =>
                {
                    ep.ConfigureConsumer<ReportToUnroutableSpecialConsumer>();
                });
                cfg.ReceiveEndpoint("alt-special", static ep =>
                {
                    ep.ConfigureConsumer<AltSpecialRecorderConsumer>();
                    ep.BindHeaders<SpecialEvent>(new Dictionary<string, string>
                    {
                        [ServiceBrokerHeaders.AlternateReason] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers,
                    });
                });
            },
            harnessOptions =>
            {
                harnessOptions.AlternateEndpoint = "alt-orders";
                harnessOptions.AlternateEndpointsByMessageType[new DefaultMessageTypeNameFormatter().FormatMessageType(typeof(SpecialEvent))] = "alt-special";
                harnessOptions.TestInactivityTimeout = TimeSpan.FromMilliseconds(100);
            });

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(ct);

        await harness.Bus.PublishAsync(new OrderEvent("ORD-HOP1"), static ctx => ctx.RoutingKey = "orders.missing", ct);

        await WaitUntilAsync(() => altOrderHits.Count == AlternateRoutingHops.DefaultMaxHops && reportHits.Count == AlternateRoutingHops.DefaultMaxHops && altSpecialHits.Count == 2, ct);
        await Task.Delay(150, ct);

        Assert.HasCount(AlternateRoutingHops.DefaultMaxHops, altOrderHits, "Direct unroutable republish from alternate consumer must stop at MaxAlternateRoutingHops.");
        Assert.HasCount(AlternateRoutingHops.DefaultMaxHops, reportHits);
        Assert.HasCount(2, altSpecialHits, "Unrelated unroutable events published by downstream normal consumer must reach alternate until MaxAlternateRoutingHops is reached.");
        Assert.IsTrue(altSpecialHops.TryDequeue(out string? firstSpecialHop));
        Assert.AreEqual("2", firstSpecialHop);
        Assert.IsTrue(altSpecialHops.TryDequeue(out string? secondSpecialHop));
        Assert.AreEqual("3", secondSpecialHop);
    }

    [TestMethod]
    public async Task AlternateRouting_BreaksTwoStepTypeSwitchingSendScheduledAndOutboxLoops()
    {
        CancellationToken ct = TestContext.CancellationToken;
        var fakeTime = new ManualTimeProvider(new DateTimeOffset(2026, 6, 1, 10, 0, 0, TimeSpan.Zero));
        var twoStepHits = new ConcurrentQueue<string>();
        var typeSwitchHits = new ConcurrentQueue<string>();
        var sendLoopHits = new ConcurrentQueue<string>();
        var scheduledLoopHits = new ConcurrentQueue<string>();
        var outboxLoopHits = new ConcurrentQueue<string>();

        using SqliteConnection sqlite = new("Data Source=:memory:");
        await sqlite.OpenAsync(ct);

        await using ServiceProvider provider = BuildHarnessProvider(
            services =>
            {
                services.AddSingleton(new NamedHits("two-step", twoStepHits));
                services.AddSingleton(new NamedHits("type-switch", typeSwitchHits));
                services.AddSingleton(new NamedHits("send-loop", sendLoopHits));
                services.AddSingleton(new NamedHits("sched-loop", scheduledLoopHits));
                services.AddSingleton(new NamedHits("outbox-loop", outboxLoopHits));
                services.AddDbContext<RoutingOutboxDbContext>(opt => opt.UseSqlite(sqlite));
            },
            cfg =>
            {
                cfg.AddEntityFrameworkOutbox<RoutingOutboxDbContext>(static outbox =>
                {
                    outbox.QueryDelay = TimeSpan.FromMilliseconds(20);
                    outbox.DisableInboxCleanupService = true;
                });
                // 1. Two-step loop: TwoStepEvent (alt) -> TwoStepReport (normal) -> TwoStepEvent (alt)
                cfg.ReceiveEndpoint("alt-two-step", static ep =>
                {
                    ep.ConfigureConsumer<TwoStepAltConsumer>();
                    ep.BindHeaders<TwoStepEvent>(new Dictionary<string, string>
                    {
                        [ServiceBrokerHeaders.AlternateReason] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers,
                    });
                });
                cfg.ReceiveEndpoint("two-step-report", static ep => ep.ConfigureConsumer<TwoStepReportConsumer>());

                // 2. Type-switching loop: SwitchA (alt) -> SwitchB (alt) -> SwitchA (alt)
                cfg.ReceiveEndpoint("alt-switch", static ep =>
                {
                    ep.ConfigureConsumer<TypeSwitchAltConsumer>();
                    ep.BindHeaders<SwitchAEvent>(new Dictionary<string, string>
                    {
                        [ServiceBrokerHeaders.AlternateReason] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers,
                    });
                    ep.BindHeaders<SwitchBEvent>(new Dictionary<string, string>
                    {
                        [ServiceBrokerHeaders.AlternateReason] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers,
                    });
                });

                // 3. Send-mediated loop: SendLoopEvent (alt) -> Send(SendLoopCmd) -> SendLoopEvent (alt)
                cfg.ReceiveEndpoint("alt-send-loop", static ep =>
                {
                    ep.ConfigureConsumer<SendLoopAltConsumer>();
                    ep.BindHeaders<SendLoopEvent>(new Dictionary<string, string>
                    {
                        [ServiceBrokerHeaders.AlternateReason] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers,
                    });
                });
                cfg.ReceiveEndpoint("send-loop-worker", static ep => ep.ConfigureConsumer<SendLoopWorkerConsumer>());

                // 4. Scheduled-mediated loop: SchedLoopEvent (alt) -> ScheduleSend(SchedLoopCmd) -> SchedLoopEvent (alt)
                cfg.ReceiveEndpoint("alt-sched-loop", static ep =>
                {
                    ep.ConfigureConsumer<SchedLoopAltConsumer>();
                    ep.BindHeaders<SchedLoopEvent>(new Dictionary<string, string>
                    {
                        [ServiceBrokerHeaders.AlternateReason] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers,
                    });
                });
                cfg.ReceiveEndpoint("sched-loop-worker", static ep => ep.ConfigureConsumer<SchedLoopWorkerConsumer>());

                // 5. Outbox-mediated loop: OutboxLoopEvent (alt) -> OutboxSend(OutboxLoopCmd) -> OutboxLoopEvent (alt)
                cfg.ReceiveEndpoint("alt-outbox-loop", static ep =>
                {
                    ep.ConfigureConsumer<OutboxLoopAltConsumer>();
                    ep.BindHeaders<OutboxLoopEvent>(new Dictionary<string, string>
                    {
                        [ServiceBrokerHeaders.AlternateReason] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers,
                    });
                });
                cfg.ReceiveEndpoint("outbox-loop-worker", static ep => ep.ConfigureConsumer<OutboxLoopWorkerConsumer>());
            },
            harnessOptions =>
            {
                harnessOptions.TimeProvider = fakeTime;
                harnessOptions.MaxAlternateRoutingHops = 3;
                var fmt = new DefaultMessageTypeNameFormatter();
                harnessOptions.AlternateEndpointsByMessageType[fmt.FormatMessageType(typeof(TwoStepEvent))] = "alt-two-step";
                harnessOptions.AlternateEndpointsByMessageType[fmt.FormatMessageType(typeof(SwitchAEvent))] = "alt-switch";
                harnessOptions.AlternateEndpointsByMessageType[fmt.FormatMessageType(typeof(SwitchBEvent))] = "alt-switch";
                harnessOptions.AlternateEndpointsByMessageType[fmt.FormatMessageType(typeof(SendLoopEvent))] = "alt-send-loop";
                harnessOptions.AlternateEndpointsByMessageType[fmt.FormatMessageType(typeof(SchedLoopEvent))] = "alt-sched-loop";
                harnessOptions.AlternateEndpointsByMessageType[fmt.FormatMessageType(typeof(OutboxLoopEvent))] = "alt-outbox-loop";
            });

        using (IServiceScope scope = provider.CreateScope())
        {
            await scope.ServiceProvider.GetRequiredService<RoutingOutboxDbContext>().Database.EnsureCreatedAsync(ct);
        }

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(ct);

        await harness.Bus.PublishAsync(new TwoStepEvent("TS-1"), static ctx => ctx.RoutingKey = "ts.miss", ct);
        await harness.Bus.PublishAsync(new SwitchAEvent("SW-1"), static ctx => ctx.RoutingKey = "sw.miss", ct);
        await harness.Bus.PublishAsync(new SendLoopEvent("SL-1"), static ctx => ctx.RoutingKey = "sl.miss", ct);
        await harness.Bus.PublishAsync(new SchedLoopEvent("SC-1"), static ctx => ctx.RoutingKey = "sc.miss", ct);
        await harness.Bus.PublishAsync(new OutboxLoopEvent("OB-1"), static ctx => ctx.RoutingKey = "ob.miss", ct);

        await WaitUntilAsync(() => twoStepHits.Count == 3 && typeSwitchHits.Count == 3 && sendLoopHits.Count == 3 && outboxLoopHits.Count == 3, ct);

        // Advance virtual clock across scheduled hops (1 -> 2 -> 3 -> blocked).
        for (int i = 0; i < 4; i++)
        {
            fakeTime.Advance(TimeSpan.FromSeconds(5));
            await Task.Delay(80, ct);
        }

        await WaitUntilAsync(() => scheduledLoopHits.Count == 3, ct);
        await Task.Delay(150, ct);

        Assert.HasCount(3, twoStepHits, "Two-step loop must stop at MaxAlternateRoutingHops=3.");
        Assert.HasCount(3, typeSwitchHits, "Type-switching loop must stop at MaxAlternateRoutingHops=3.");
        CollectionAssert.AreEqual(ExpectedTypeSwitchSequence, typeSwitchHits.ToArray());
        Assert.HasCount(3, sendLoopHits, "Send-mediated loop must stop at MaxAlternateRoutingHops=3.");
        Assert.HasCount(3, scheduledLoopHits, "Scheduled-mediated loop must stop at MaxAlternateRoutingHops=3.");
        Assert.HasCount(3, outboxLoopHits, "Outbox-mediated loop must stop at MaxAlternateRoutingHops=3.");
    }

    [TestMethod]
    public async Task AlternateConsumer_PublishFaultsLoop_StopsAtMaxAlternateRoutingHops()
    {
        CancellationToken ct = TestContext.CancellationToken;
        var altHits = new ConcurrentQueue<string>();
        var faultHops = new ConcurrentQueue<string?>();

        await using ServiceProvider provider = BuildHarnessProvider(
            services =>
            {
                services.AddSingleton(new NamedHits("fault-alt", altHits));
                services.AddSingleton(faultHops);
            },
            static cfg =>
            {
                cfg.ReceiveEndpoint("alt-fault-loop", static ep =>
                {
                    ep.PublishFaults = true;
                    ep.ConfigureConsumer<AlwaysThrowingAlternateConsumer>();
                    ep.BindHeaders<FaultLoopEvent>(new Dictionary<string, string>
                    {
                        [ServiceBrokerHeaders.AlternateReason] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers,
                    });
                });
                cfg.ReceiveEndpoint("fault-republisher", static ep =>
                {
                    ep.ConfigureConsumer<FaultRepublishingConsumer>();
                });
            },
            harnessOptions =>
            {
                harnessOptions.MaxAlternateRoutingHops = 3;
                harnessOptions.AlternateEndpointsByMessageType[new DefaultMessageTypeNameFormatter().FormatMessageType(typeof(FaultLoopEvent))] = "alt-fault-loop";
                harnessOptions.TestInactivityTimeout = TimeSpan.FromMilliseconds(100);
            });

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(ct);

        await harness.Bus.PublishAsync(new FaultLoopEvent("FL-1"), static ctx => ctx.RoutingKey = "fl.miss", ct);

        await WaitUntilAsync(() => altHits.Count == AlternateRoutingHops.DefaultMaxHops && faultHops.Count == AlternateRoutingHops.DefaultMaxHops, ct);
        await Task.Delay(150, ct);

        Assert.HasCount(AlternateRoutingHops.DefaultMaxHops, altHits, "Fault<T>-mediated alternate loop must stop at MaxAlternateRoutingHops=3.");
        CollectionAssert.AreEqual(ExpectedThreeHops, faultHops.ToArray());
    }

    [TestMethod]
    public async Task InvalidAlternateEndpointOptions_ThrowsConfigurationException()
    {
        await using ServiceProvider badGlobal = BuildHarnessProvider(
            null,
            static _ => { },
            static o => o.AlternateEndpoint = "tmp-bad");
        await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(
            () => badGlobal.GetRequiredService<ITestHarness>().StartAsync(TestContext.CancellationToken));

        await using ServiceProvider badUrn = BuildHarnessProvider(
            null,
            static _ => { },
            static o => o.AlternateEndpointsByMessageType["not-a-urn"] = "valid-alt");
        await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(
            () => badUrn.GetRequiredService<ITestHarness>().StartAsync(TestContext.CancellationToken));

        await using ServiceProvider badMaxHops = BuildHarnessProvider(
            null,
            static _ => { },
            static o => o.MaxAlternateRoutingHops = 0);
        await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(
            () => badMaxHops.GetRequiredService<ITestHarness>().StartAsync(TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task ScheduledRecurringAndDownstreamPublishes_PreserveRoutingKey()
    {
        CancellationToken ct = TestContext.CancellationToken;
        var fakeTime = new ManualTimeProvider(new DateTimeOffset(2026, 6, 1, 10, 0, 0, TimeSpan.Zero));
        var matchedRoutingKeys = new ConcurrentQueue<(string OrderId, string? RoutingKey)>();

        await using ServiceProvider provider = BuildHarnessProvider(
            services => services.AddSingleton(new CaptureSlot("rk", matchedRoutingKeys)),
            cfg =>
            {
                cfg.ReceiveEndpoint("trigger-queue", static ep => ep.ConfigureConsumer<TriggerPublishConsumer>());
                cfg.ReceiveEndpoint("eu-sink", ep =>
                {
                    ep.ConfigureConsumer<EuOrderConsumer>();
                    ep.BindRoutingKey<OrderEvent>("orders.eu.*");
                });
            },
            harnessOptions =>
            {
                harnessOptions.TimeProvider = fakeTime;
                harnessOptions.TestInactivityTimeout = TimeSpan.FromMilliseconds(100);
            });

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(ct);

        // 1. Downstream ConsumeContext.PublishAsync (DeliveryAck)
        ISendEndpoint trigger = await harness.Bus.GetSendEndpointAsync("trigger-queue", ct);
        await trigger.SendAsync(new TriggerCommand("DOWNSTREAM", "orders.eu.downstream"), ct);

        // 2. Scheduled publish (IMessageScheduler)
        await harness.Bus.SchedulePublishAsync(
            TimeSpan.FromMinutes(5),
            new OrderEvent("SCHEDULED"),
            static ctx => ctx.RoutingKey = "orders.eu.scheduled",
            ct);

        // 3. Recurring publish (IRecurringMessageScheduler)
        await harness.RecurringScheduler.UpsertRecurringPublishAsync(
            "rk-recurring",
            "0 * * * *",
            new OrderEvent("RECURRING"),
            static opt => opt.RoutingKey = "orders.eu.recurring",
            ct);

        fakeTime.Advance(TimeSpan.FromHours(1));

        await WaitUntilAsync(() => matchedRoutingKeys.Count == 3, ct);
        (string OrderId, string? RoutingKey)[] results = matchedRoutingKeys.ToArray();
        CollectionAssert.AreEquivalent(
            new[]
            {
                ("DOWNSTREAM", "orders.eu.downstream"),
                ("SCHEDULED", "orders.eu.scheduled"),
                ("RECURRING", "orders.eu.recurring"),
            },
            results);
    }

    [TestMethod]
    public async Task OutboxAndSaga_PropagateRoutingKeyToWildcardBoundConsumer()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using var connection = new SqliteConnection("Data Source=:memory:");
        await connection.OpenAsync(ct);
        var time = new ManualTimeProvider(new DateTimeOffset(2026, 7, 1, 12, 0, 0, TimeSpan.Zero));
        var captured = new ConcurrentQueue<(string OrderId, string? RoutingKey)>();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(new CaptureSlot("outbox-saga", captured));
        services.AddDbContext<RoutingOutboxDbContext>(o => o.UseSqlite(connection));
        services.AddServiceBrokerTestHarness(
            cfg =>
            {
                cfg.AddEntityFrameworkOutbox<RoutingOutboxDbContext>(o =>
                {
                    o.UseGenericPolling();
                    o.UseBusOutbox();
                    o.QueryDelay = TimeSpan.FromMinutes(10);
                });
                cfg.AddSagaStateMachine<RoutingOrderSaga, RoutingOrderSagaState>()
                    .InMemoryRepository();
                cfg.ReceiveEndpoint("eu-events", ep =>
                {
                    ep.ConfigureConsumer<EuOrderConsumer>();
                    ep.BindRoutingKey<OrderEvent>("orders.eu.*");
                });
                cfg.ConfigureEndpoints();
            },
            h =>
            {
                h.TimeProvider = time;
                h.TestInactivityTimeout = TimeSpan.FromMilliseconds(100);
            });

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        await using (AsyncServiceScope initScope = provider.CreateAsyncScope())
        {
            var db = initScope.ServiceProvider.GetRequiredService<RoutingOutboxDbContext>();
            await db.Database.EnsureCreatedAsync(ct);
        }

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(ct);

        // Publish through EF Core SQLite Outbox
        await using (AsyncServiceScope scope = provider.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<RoutingOutboxDbContext>();
            var publish = scope.ServiceProvider.GetRequiredService<IPublishEndpoint>();
            await publish.PublishAsync(new OrderEvent("OUTBOX-EU"), static ctx => ctx.RoutingKey = "orders.eu.outbox", ct);
            await db.SaveChangesAsync(ct);
        }

        provider.GetRequiredService<OutboxDeliverySignal<RoutingOutboxDbContext>>().Notify();

        // Publish via Saga transition
        await harness.Bus.PublishAsync(new StartRoutingSaga(Guid.CreateVersion7(), "SAGA-EU"), ct);

        await WaitUntilAsync(() => captured.Count == 2, ct);
        CollectionAssert.AreEquivalent(
            new[]
            {
                ("OUTBOX-EU", "orders.eu.outbox"),
                ("SAGA-EU", "orders.eu.saga"),
            },
            captured.ToArray());
    }

    private static ServiceProvider BuildHarnessProvider(
        Action<IServiceCollection>? configureServices,
        Action<IServiceBrokerClientConfigurator> configureClient,
        Action<TestHarnessOptions>? configureHarness = null)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        configureServices?.Invoke(services);
        services.AddServiceBrokerTestHarness(configureClient, configureHarness);
        return services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });
    }

    private static async Task WaitUntilAsync(Func<bool> predicate, CancellationToken ct)
    {
        DateTimeOffset deadline = DateTimeOffset.UtcNow.AddSeconds(5);
        while (!predicate())
        {
            if (DateTimeOffset.UtcNow >= deadline)
            {
                Assert.Fail("Timed out waiting for expected routing condition.");
            }

            await Task.Delay(15, ct);
        }
    }

    private sealed record OrderEvent(string OrderId);

    private sealed record SpecialEvent(string Id);

    private sealed record ReportEvent(string OrderId);

    private sealed record TwoStepEvent(string Id);

    private sealed record TwoStepReport(string Id);

    private sealed record SwitchAEvent(string Id);

    private sealed record SwitchBEvent(string Id);

    private sealed record SendLoopEvent(string Id);

    private sealed record SendLoopCmd(string Id);

    private sealed record SchedLoopEvent(string Id);

    private sealed record SchedLoopCmd(string Id);

    private sealed record OutboxLoopEvent(string Id);

    private sealed record OutboxLoopCmd(string Id);

    private sealed record FaultLoopEvent(string Id);

    private sealed record TriggerCommand(string OrderId, string RoutingKey);

    private sealed record StartRoutingSaga(Guid CorrelationId, string OrderId);

    private sealed record CaptureSlot(string Name, ConcurrentQueue<(string OrderId, string? RoutingKey)> Items);

    private sealed record NamedHits(string Name, ConcurrentQueue<string> Items);

    private sealed record AlternateCapture(
        ConcurrentQueue<(string? Reason, string? Endpoint, string? RoutingKey)> Global,
        ConcurrentQueue<(string? Reason, string? Endpoint, string? RoutingKey)> PerType);

    private sealed class EuOrderConsumer(IEnumerable<CaptureSlot> slots) : IConsumer<OrderEvent>
    {
        private readonly CaptureSlot _slot = slots.First();

        public Task ConsumeAsync(ConsumeContext<OrderEvent> context, CancellationToken cancellationToken)
        {
            _slot.Items.Enqueue((context.Message.OrderId, context.RoutingKey));
            return Task.CompletedTask;
        }
    }

    private sealed class AllOrderConsumer(IEnumerable<CaptureSlot> slots) : IConsumer<OrderEvent>
    {
        private readonly CaptureSlot _slot = slots.Single(static s => s.Name == "all");

        public Task ConsumeAsync(ConsumeContext<OrderEvent> context, CancellationToken cancellationToken)
        {
            _slot.Items.Enqueue((context.Message.OrderId, context.RoutingKey));
            return Task.CompletedTask;
        }
    }

    private sealed class UnfilteredOrderConsumer(IEnumerable<CaptureSlot> slots) : IConsumer<OrderEvent>
    {
        private readonly CaptureSlot _slot = slots.Single(static s => s.Name == "unfiltered");

        public Task ConsumeAsync(ConsumeContext<OrderEvent> context, CancellationToken cancellationToken)
        {
            _slot.Items.Enqueue((context.Message.OrderId, context.RoutingKey));
            return Task.CompletedTask;
        }
    }

    private sealed class AllHeaderConsumer(IEnumerable<NamedHits> hits) : IConsumer<OrderEvent>
    {
        private readonly NamedHits _slot = hits.Single(static h => h.Name == "all");

        public Task ConsumeAsync(ConsumeContext<OrderEvent> context, CancellationToken cancellationToken)
        {
            _slot.Items.Enqueue(context.Message.OrderId);
            return Task.CompletedTask;
        }
    }

    private sealed class AnyHeaderConsumer(IEnumerable<NamedHits> hits) : IConsumer<OrderEvent>
    {
        private readonly NamedHits _slot = hits.Single(static h => h.Name == "any");

        public Task ConsumeAsync(ConsumeContext<OrderEvent> context, CancellationToken cancellationToken)
        {
            _slot.Items.Enqueue(context.Message.OrderId);
            return Task.CompletedTask;
        }
    }

    private sealed class CombinedConsumer(IEnumerable<NamedHits> hits) : IConsumer<OrderEvent>
    {
        private readonly NamedHits _slot = hits.Single(static h => h.Name == "combined");

        public Task ConsumeAsync(ConsumeContext<OrderEvent> context, CancellationToken cancellationToken)
        {
            _slot.Items.Enqueue(context.Message.OrderId);
            return Task.CompletedTask;
        }
    }

    private sealed class OrderEventNoOpConsumer : IConsumer<OrderEvent>
    {
        public Task ConsumeAsync(ConsumeContext<OrderEvent> context, CancellationToken cancellationToken) => Task.CompletedTask;
    }

    private sealed class GlobalAlternateRepublishingConsumer(AlternateCapture capture) : IConsumer<OrderEvent>
    {
        public async Task ConsumeAsync(ConsumeContext<OrderEvent> context, CancellationToken cancellationToken)
        {
            context.Headers.TryGetValue(ServiceBrokerHeaders.AlternateReason, out string? reason);
            context.Headers.TryGetValue(ServiceBrokerHeaders.AlternateEndpoint, out string? endpoint);
            capture.Global.Enqueue((reason, endpoint, context.RoutingKey));

            // Direct unroutable republish propagates sb-alternate-hops and stops cleanly at MaxAlternateRoutingHops (3).
            await context.PublishAsync(
                new OrderEvent(context.Message.OrderId + "-repub"),
                ctx => ctx.RoutingKey = context.RoutingKey,
                cancellationToken);
        }
    }

    private sealed class SpecialAlternateConsumer(AlternateCapture capture) : IConsumer<SpecialEvent>
    {
        public Task ConsumeAsync(ConsumeContext<SpecialEvent> context, CancellationToken cancellationToken)
        {
            context.Headers.TryGetValue(ServiceBrokerHeaders.AlternateReason, out string? reason);
            context.Headers.TryGetValue(ServiceBrokerHeaders.AlternateEndpoint, out string? endpoint);
            capture.PerType.Enqueue((reason, endpoint, context.RoutingKey));
            return Task.CompletedTask;
        }
    }

    private sealed class ScopedAndRepairAlternateConsumer(IEnumerable<NamedHits> hits, IPublishEndpoint publishEndpoint) : IConsumer<OrderEvent>
    {
        private readonly NamedHits _slot = hits.Single(static h => h.Name == "alt-single");

        public async Task ConsumeAsync(ConsumeContext<OrderEvent> context, CancellationToken cancellationToken)
        {
            _slot.Items.Enqueue(context.Message.OrderId);

            // 1. Scoped IPublishEndpoint republish while still unroutable propagates sb-alternate-hops and stops at MaxAlternateRoutingHops.
            await publishEndpoint.PublishAsync(
                new OrderEvent(context.Message.OrderId + "-scoped-unrouted"),
                static ctx => ctx.RoutingKey = "orders.still.missing",
                cancellationToken);

            // 2. Republish with a matching routing key must still reach real subscriber.
            await context.PublishAsync(
                new OrderEvent(context.Message.OrderId + "-fixed"),
                static ctx => ctx.RoutingKey = "orders.eu.fixed",
                cancellationToken);
        }
    }

    private sealed class BatchAlternateRepublishingConsumer(IEnumerable<NamedHits> hits) : IConsumer<Batch<SpecialEvent>>
    {
        private readonly NamedHits _slot = hits.Single(static h => h.Name == "alt-batch");

        public async Task ConsumeAsync(ConsumeContext<Batch<SpecialEvent>> context, CancellationToken cancellationToken)
        {
            foreach (ConsumeContext<SpecialEvent> item in context.Message)
            {
                _slot.Items.Enqueue(item.Message.Id);
            }

            await context.PublishAsync(
                new SpecialEvent("BATCH-REPUB"),
                static ctx => ctx.RoutingKey = "special.still.missing",
                cancellationToken);
        }
    }

    private sealed class AltToReportConsumer(IEnumerable<NamedHits> hits) : IConsumer<OrderEvent>
    {
        private readonly NamedHits _slot = hits.Single(static h => h.Name == "alt-order");

        public async Task ConsumeAsync(ConsumeContext<OrderEvent> context, CancellationToken cancellationToken)
        {
            _slot.Items.Enqueue(context.Message.OrderId);
            await context.PublishAsync(
                new OrderEvent(context.Message.OrderId + "-direct-unrouted"),
                static ctx => ctx.RoutingKey = "orders.still.missing",
                cancellationToken);
            await context.PublishAsync(new ReportEvent(context.Message.OrderId), cancellationToken);
        }
    }

    private sealed class ReportToUnroutableSpecialConsumer(IEnumerable<NamedHits> hits) : IConsumer<ReportEvent>
    {
        private readonly NamedHits _slot = hits.Single(static h => h.Name == "report");

        public async Task ConsumeAsync(ConsumeContext<ReportEvent> context, CancellationToken cancellationToken)
        {
            _slot.Items.Enqueue(context.Message.OrderId);
            await context.PublishAsync(
                new SpecialEvent("SPEC-FROM-" + context.Message.OrderId),
                static ctx => ctx.RoutingKey = "special.unrouted",
                cancellationToken);
        }
    }

    private sealed class AltSpecialRecorderConsumer(IEnumerable<NamedHits> hits, ConcurrentQueue<string?> hops) : IConsumer<SpecialEvent>
    {
        private readonly NamedHits _slot = hits.Single(static h => h.Name == "alt-special");

        public Task ConsumeAsync(ConsumeContext<SpecialEvent> context, CancellationToken cancellationToken)
        {
            _slot.Items.Enqueue(context.Message.Id);
            hops.Enqueue(context.Headers.TryGetValue(ServiceBrokerHeaders.AlternateHops, out string? h) ? h : null);
            return Task.CompletedTask;
        }
    }

    private sealed class TwoStepAltConsumer(IEnumerable<NamedHits> hits) : IConsumer<TwoStepEvent>
    {
        private readonly NamedHits _slot = hits.Single(static h => h.Name == "two-step");

        public Task ConsumeAsync(ConsumeContext<TwoStepEvent> context, CancellationToken cancellationToken)
        {
            _slot.Items.Enqueue(context.Message.Id);
            return context.PublishAsync(new TwoStepReport(context.Message.Id), cancellationToken);
        }
    }

    private sealed class TwoStepReportConsumer : IConsumer<TwoStepReport>
    {
        public Task ConsumeAsync(ConsumeContext<TwoStepReport> context, CancellationToken cancellationToken) =>
            context.PublishAsync(new TwoStepEvent(context.Message.Id), static ctx => ctx.RoutingKey = "ts.miss", cancellationToken);
    }

    private sealed class TypeSwitchAltConsumer(IEnumerable<NamedHits> hits) : IConsumer<SwitchAEvent>, IConsumer<SwitchBEvent>
    {
        private readonly NamedHits _slot = hits.Single(static h => h.Name == "type-switch");

        public Task ConsumeAsync(ConsumeContext<SwitchAEvent> context, CancellationToken cancellationToken)
        {
            string hop = context.Headers[ServiceBrokerHeaders.AlternateHops];
            _slot.Items.Enqueue($"A:{hop}");
            return context.PublishAsync(new SwitchBEvent(context.Message.Id), static ctx => ctx.RoutingKey = "sw.miss", cancellationToken);
        }

        public Task ConsumeAsync(ConsumeContext<SwitchBEvent> context, CancellationToken cancellationToken)
        {
            string hop = context.Headers[ServiceBrokerHeaders.AlternateHops];
            _slot.Items.Enqueue($"B:{hop}");
            return context.PublishAsync(new SwitchAEvent(context.Message.Id), static ctx => ctx.RoutingKey = "sw.miss", cancellationToken);
        }
    }

    private sealed class SendLoopAltConsumer(IEnumerable<NamedHits> hits) : IConsumer<SendLoopEvent>
    {
        private readonly NamedHits _slot = hits.Single(static h => h.Name == "send-loop");

        public async Task ConsumeAsync(ConsumeContext<SendLoopEvent> context, CancellationToken cancellationToken)
        {
            _slot.Items.Enqueue(context.Message.Id);
            ISendEndpoint worker = await context.GetSendEndpointAsync("send-loop-worker", cancellationToken);
            await worker.SendAsync(new SendLoopCmd(context.Message.Id), cancellationToken);
        }
    }

    private sealed class SendLoopWorkerConsumer : IConsumer<SendLoopCmd>
    {
        public Task ConsumeAsync(ConsumeContext<SendLoopCmd> context, CancellationToken cancellationToken) =>
            context.PublishAsync(new SendLoopEvent(context.Message.Id), static ctx => ctx.RoutingKey = "sl.miss", cancellationToken);
    }

    private sealed class SchedLoopAltConsumer(IEnumerable<NamedHits> hits) : IConsumer<SchedLoopEvent>
    {
        private readonly NamedHits _slot = hits.Single(static h => h.Name == "sched-loop");

        public Task ConsumeAsync(ConsumeContext<SchedLoopEvent> context, CancellationToken cancellationToken)
        {
            _slot.Items.Enqueue(context.Message.Id);
            return context.ScheduleSendAsync("sched-loop-worker", TimeSpan.FromSeconds(5), new SchedLoopCmd(context.Message.Id), cancellationToken: cancellationToken);
        }
    }

    private sealed class SchedLoopWorkerConsumer : IConsumer<SchedLoopCmd>
    {
        public Task ConsumeAsync(ConsumeContext<SchedLoopCmd> context, CancellationToken cancellationToken) =>
            context.PublishAsync(new SchedLoopEvent(context.Message.Id), static ctx => ctx.RoutingKey = "sc.miss", cancellationToken);
    }

    private sealed class OutboxLoopAltConsumer(
        IEnumerable<NamedHits> hits,
        ISendEndpointProvider sendEndpoints,
        RoutingOutboxDbContext dbContext) : IConsumer<OutboxLoopEvent>
    {
        private readonly NamedHits _slot = hits.Single(static h => h.Name == "outbox-loop");

        public async Task ConsumeAsync(ConsumeContext<OutboxLoopEvent> context, CancellationToken cancellationToken)
        {
            _slot.Items.Enqueue(context.Message.Id);
            ISendEndpoint worker = await sendEndpoints.GetSendEndpointAsync("outbox-loop-worker", cancellationToken);
            await worker.SendAsync(new OutboxLoopCmd(context.Message.Id), cancellationToken);
            await dbContext.SaveChangesAsync(cancellationToken);
        }
    }

    private sealed class OutboxLoopWorkerConsumer(
        IPublishEndpoint publishEndpoint,
        RoutingOutboxDbContext dbContext) : IConsumer<OutboxLoopCmd>
    {
        public async Task ConsumeAsync(ConsumeContext<OutboxLoopCmd> context, CancellationToken cancellationToken)
        {
            await publishEndpoint.PublishAsync(new OutboxLoopEvent(context.Message.Id), static ctx => ctx.RoutingKey = "ob.miss", cancellationToken);
            await dbContext.SaveChangesAsync(cancellationToken);
        }
    }

    private sealed class AlwaysThrowingAlternateConsumer(IEnumerable<NamedHits> hits) : IConsumer<FaultLoopEvent>
    {
        private readonly NamedHits _slot = hits.Single(static h => h.Name == "fault-alt");

        public Task ConsumeAsync(ConsumeContext<FaultLoopEvent> context, CancellationToken cancellationToken)
        {
            _slot.Items.Enqueue(context.Message.Id);
            throw new InvalidOperationException("Simulated permanent failure on alternate consumer.");
        }
    }

    private sealed class FaultRepublishingConsumer(ConcurrentQueue<string?> faultHops) : IConsumer<Fault<FaultLoopEvent>>
    {
        public Task ConsumeAsync(ConsumeContext<Fault<FaultLoopEvent>> context, CancellationToken cancellationToken)
        {
            faultHops.Enqueue(context.Headers.TryGetValue(ServiceBrokerHeaders.AlternateHops, out string? h) ? h : null);
            return context.PublishAsync(
                new FaultLoopEvent(context.Message.Message.Id),
                static ctx => ctx.RoutingKey = "fl.miss",
                cancellationToken);
        }
    }

    private sealed class TriggerPublishConsumer : IConsumer<TriggerCommand>
    {
        public Task ConsumeAsync(ConsumeContext<TriggerCommand> context, CancellationToken cancellationToken) =>
            context.PublishAsync(
                new OrderEvent(context.Message.OrderId),
                ctx => ctx.RoutingKey = context.Message.RoutingKey,
                cancellationToken);
    }

    private sealed class RoutingOrderSagaState : ISagaState
    {
        public Guid CorrelationId { get; set; }
        public string CurrentState { get; set; } = string.Empty;
        public int Version { get; set; }
        public string OrderId { get; set; } = string.Empty;
    }

    private sealed class RoutingOrderSaga : ServiceBrokerStateMachine<RoutingOrderSagaState>
    {
        public RoutingOrderSaga()
        {
            InstanceState(static s => s.CurrentState);
            Event(() => Started, static e => e.CorrelateById(static c => c.Message.CorrelationId));

            Initially(
                When(Started)
                    .Then(static ctx => ctx.Saga.OrderId = ctx.Message.OrderId)
                    .Publish(
                        static ctx => new OrderEvent(ctx.Saga.OrderId),
                        static (_, publishCtx) => publishCtx.RoutingKey = "orders.eu.saga")
                    .TransitionTo(Active));
        }

        public SagaState Active { get; private set; } = null!;
        public SagaEvent<StartRoutingSaga> Started { get; private set; } = null!;
    }

    private sealed class RoutingOutboxDbContext(DbContextOptions<RoutingOutboxDbContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.AddServiceBrokerOutboxInboxEntities(static o => o.EnableFilteredIndexes = false);
        }
    }
}
