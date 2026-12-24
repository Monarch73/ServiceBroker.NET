using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Testing;

namespace ServiceBroker.Net.Tests.Unit;

[TestClass]
[TestCategory(TestCategories.Unit)]
[DoNotParallelize]
public sealed class ClientExtensibilitySeamTests
{
    private static readonly string[] ExpectedCallbackOrder = ["first", "second"];
    private static readonly string[] ExpectedFilterLog = ["send:PolymorphicOrderPlaced", "publish:PolymorphicOrderPlaced", "publish:PolymorphicOrderPlaced", "send:PolymorphicOrderPlaced"];
    private static readonly string[] ExpectedStartOrder = ["start:worker-1", "start:worker-2"];
    private static readonly string[] ExpectedStartStopOrder = ["start:worker-1", "start:worker-2", "stop:worker-2", "stop:worker-1"];

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public void ConfigurePostRegistration_ExecutesInFifoOrderAfterCoreRegistrations()
    {
        var order = new List<string>();
        bool sawCorePublishEndpoint = false;
        bool sawCoreSendEndpointProvider = false;
        bool sawHostedService = false;

        var services = new ServiceCollection();
        services.AddServiceBrokerClient(cfg =>
        {
            var svcCfg = (IServiceBrokerClientServiceConfigurator)cfg;
            Assert.AreSame(services, svcCfg.Services);

            svcCfg.ConfigurePostRegistration(sc =>
            {
                sawCorePublishEndpoint = sc.Any(static d => d.ServiceType == typeof(IPublishEndpoint));
                sawCoreSendEndpointProvider = sc.Any(static d => d.ServiceType == typeof(ISendEndpointProvider));
                sawHostedService = sc.Any(static d => d.ServiceType == typeof(Microsoft.Extensions.Hosting.IHostedService));
                order.Add("first");
            });

            svcCfg.ConfigurePostRegistration(_ => order.Add("second"));
        });

        Assert.IsTrue(sawCorePublishEndpoint);
        Assert.IsTrue(sawCoreSendEndpointProvider);
        Assert.IsTrue(sawHostedService);
        CollectionAssert.AreEqual(ExpectedCallbackOrder, order);
    }

    [TestMethod]
    public async Task PushSink_DivertsSendsAndPublishesWhileKeepingRespondOnAtomicBuffer()
    {
        var captured = new ConcurrentQueue<PreparedOutgoingEnvelope>();
        var sink = new RecordingSink(captured);
        var scopeTracker = new ScopeTracker();

        var services = new ServiceCollection();
        services.AddSingleton(sink);
        services.AddSingleton(scopeTracker);
        services.AddServiceBrokerTestHarness(
            cfg =>
            {
                cfg.AddConsumeFilter<SinkConsumeFilter>();
                cfg.ReceiveEndpoint("orders", ep => ep.ConfigureConsumer<SeamRequestConsumer>());
            },
            h => h.TestInactivityTimeout = TimeSpan.FromMilliseconds(150));

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        IRequestClient<SeamRequest> client = harness.CreateRequestClient<SeamRequest>("orders", TimeSpan.FromSeconds(5));
        Response<SeamReply> reply = await client.GetResponseAsync<SeamReply>(new SeamRequest("order-42"), TestContext.CancellationToken);

        Assert.AreEqual("ok:order-42", reply.Message.Status);
        Assert.AreEqual("orders", scopeTracker.EndpointNameInsideConsume);
        Assert.IsTrue(scopeTracker.SinkClearedAfterDispose);
        Assert.IsTrue(scopeTracker.NestedSinkRestoredOuter);

        using (IServiceScope verifyScope = provider.CreateScope())
        {
            IBrokerConsumeOutgoingScope outsideScope = verifyScope.ServiceProvider.GetRequiredService<IBrokerConsumeOutgoingScope>();
            Assert.IsNull(outsideScope.CurrentEndpointName);
            Assert.IsNull(outsideScope.CurrentSink);
            Assert.IsNull(outsideScope.CurrentConsumeContext);
        }

        PreparedOutgoingEnvelope[] envelopes = [.. captured];
        Assert.HasCount(4, envelopes);
        Assert.AreEqual(2, envelopes.Count(static e => e.OperationKind == BrokerOutgoingOperationKind.Publish));
        Assert.AreEqual(2, envelopes.Count(static e => e.OperationKind == BrokerOutgoingOperationKind.Send));
        Assert.IsTrue(envelopes.Where(static e => e.OperationKind == BrokerOutgoingOperationKind.Publish)
            .All(static e => e.EndpointName.Length == 0));
        Assert.IsTrue(envelopes.Where(static e => e.OperationKind == BrokerOutgoingOperationKind.Send)
            .All(static e => e.EndpointName == "audit"));

        // Downstream sends/publishes were diverted to sink, so zero broker deliveries occurred.
        IReadOnlyList<PublishedMessageRecord> published = await harness.Published.SelectAsync(cancellationToken: TestContext.CancellationToken);
        IReadOnlyList<SentMessageRecord> sent = await harness.Sent.SelectAsync(cancellationToken: TestContext.CancellationToken);
        Assert.HasCount(0, published);
        Assert.HasCount(1, sent.Where(static s => s.EndpointName == "orders"));
        Assert.HasCount(0, sent.Where(static s => s.EndpointName == "audit"));
    }

    [TestMethod]
    public async Task EnvelopePreparer_RunsFiltersShortCircuitsRejectsReservedHeadersAndPreservesMetadata()
    {
        var captured = new ConcurrentQueue<PreparedOutgoingEnvelope>();
        var sink = new RecordingSink(captured);
        var filterLog = new List<string>();

        var services = new ServiceCollection();
        services.AddSingleton(filterLog);
        services.AddServiceBrokerTestHarness(cfg =>
        {
            cfg.AddMessageType<PolymorphicOrderPlaced>();
            cfg.AddSendFilter<RecordingSendFilter>();
            cfg.AddPublishFilter<RecordingPublishFilter>();
            cfg.AddPublishFilter<ShortCircuitPublishFilter>();
        });

        await using ServiceProvider provider = services.BuildServiceProvider();
        IBrokerEnvelopePreparer preparer = provider.GetRequiredService<IBrokerEnvelopePreparer>();
        IMessageSerializer serializer = provider.GetRequiredService<IMessageSerializer>();

        using ActivitySource testSource = new("ServiceBroker.Net.Tests.Seam");
        using ActivityListener listener = new()
        {
            ShouldListenTo = source => source.Name == testSource.Name,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
        };
        ActivitySource.AddActivityListener(listener);

        using Activity? parentActivity = testSource.StartActivity("producer-op", ActivityKind.Producer);
        parentActivity?.TraceStateString = "vendor=abc";

        // 1. Send preserves filters, headers, partition key, message types, and W3C traceparent/tracestate.
        await preparer.PrepareSendAsync(
            "orders",
            new PolymorphicOrderPlaced("ord-1"),
            ctx =>
            {
                ctx.PartitionKey = "p-1";
                ctx.Headers["x-custom"] = "val-1";
            },
            activeScopeProvider: null,
            sink,
            TestContext.CancellationToken);

        // 2. Publish short-circuit prevents capture.
        await preparer.PreparePublishAsync(
            new PolymorphicOrderPlaced("drop-me"),
            configure: null,
            activeScopeProvider: null,
            sink,
            TestContext.CancellationToken);

        // 3. Surviving publish passes both filters.
        await preparer.PreparePublishAsync(
            new PolymorphicOrderPlaced("keep-me"),
            configure: null,
            activeScopeProvider: null,
            sink,
            TestContext.CancellationToken);

        // 4. Reserved sb-* header is rejected.
        await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(async () =>
            await preparer.PrepareSendAsync(
                "orders",
                new PolymorphicOrderPlaced("bad-header"),
                ctx => ctx.Headers["sb-evil"] = "nope",
                activeScopeProvider: null,
                sink,
                TestContext.CancellationToken));

        parentActivity?.Stop();

        PreparedOutgoingEnvelope[] envelopes = [.. captured];
        Assert.HasCount(2, envelopes);
        CollectionAssert.AreEqual(ExpectedFilterLog, filterLog);

        PreparedOutgoingEnvelope sendEnv = envelopes[0];
        Assert.AreEqual(BrokerOutgoingOperationKind.Send, sendEnv.OperationKind);
        Assert.AreEqual("orders", sendEnv.EndpointName);
        Assert.AreEqual("p-1", sendEnv.PartitionKey);
        Assert.IsTrue(sendEnv.MessageTypes.Count >= 2, "Polymorphic interface URN must be preserved in MessageTypes.");
        Assert.AreEqual(parentActivity?.Id, sendEnv.TraceParent);
        Assert.AreEqual("vendor=abc", sendEnv.TraceState);

        MessageEnvelope roundTripped = serializer.DeserializeEnvelope(sendEnv.EnvelopeJsonUtf8);
        Assert.AreEqual("val-1", roundTripped.Headers["x-custom"]);

        PreparedOutgoingEnvelope publishEnv = envelopes[1];
        Assert.AreEqual(BrokerOutgoingOperationKind.Publish, publishEnv.OperationKind);
        Assert.AreEqual(string.Empty, publishEnv.EndpointName);
    }

    [TestMethod]
    public async Task RawBrokerTransportDispatcher_DispatchesWithoutReRunningFiltersLinksActivitiesAndRecordsMetrics()
    {
        var filterLog = new List<string>();
        var captured = new ConcurrentQueue<PreparedOutgoingEnvelope>();
        var sink = new RecordingSink(captured);
        var startedActivities = new ConcurrentQueue<Activity>();
        long sentMetricCount = 0;
        long publishedMetricCount = 0;

        using ActivityListener activityListener = new()
        {
            ShouldListenTo = static source => source.Name == ServiceBrokerDiagnostics.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity => startedActivities.Enqueue(activity),
        };
        ActivitySource.AddActivityListener(activityListener);

        using MeterListener meterListener = new();
        meterListener.InstrumentPublished = (instrument, listener) =>
        {
            if (instrument.Meter.Name == ServiceBrokerMetrics.MeterName
                && (instrument.Name == "servicebroker.messages.sent" || instrument.Name == "servicebroker.messages.published"))
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        meterListener.SetMeasurementEventCallback<long>((instrument, measurement, _, _) =>
        {
            if (instrument.Name == "servicebroker.messages.sent")
            {
                Interlocked.Add(ref sentMetricCount, measurement);
            }
            else if (instrument.Name == "servicebroker.messages.published")
            {
                Interlocked.Add(ref publishedMetricCount, measurement);
            }
        });
        meterListener.Start();

        var services = new ServiceCollection();
        services.AddSingleton(filterLog);
        services.AddServiceBrokerTestHarness(cfg =>
        {
            cfg.AddSendFilter<RecordingSendFilter>();
            cfg.AddPublishFilter<RecordingPublishFilter>();
            cfg.ReceiveEndpoint("orders", ep => ep.ConfigureConsumer<SeamEventConsumer>());
        });

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        IBrokerEnvelopePreparer preparer = provider.GetRequiredService<IBrokerEnvelopePreparer>();
        IRawBrokerTransportDispatcher dispatcher = provider.GetRequiredService<IRawBrokerTransportDispatcher>();

        using ActivitySource originSource = new("ServiceBroker.Net.Tests.Origin");
        using ActivityListener originListener = new()
        {
            ShouldListenTo = source => source.Name == originSource.Name,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
        };
        ActivitySource.AddActivityListener(originListener);

        string expectedTraceId;
        using (Activity? origin = originSource.StartActivity("origin-span", ActivityKind.Internal))
        {
            expectedTraceId = origin!.TraceId.ToString();
            await preparer.PrepareSendAsync("orders", new SeamEvent("s1"), null, null, sink, TestContext.CancellationToken);
            await preparer.PreparePublishAsync(new SeamEvent("p1"), null, null, sink, TestContext.CancellationToken);
        }

        Assert.HasCount(2, filterLog);
        filterLog.Clear();

        PreparedOutgoingEnvelope[] envelopes = [.. captured];
        await dispatcher.SendRawBatchAsync([envelopes[0]], TestContext.CancellationToken);
        await dispatcher.PublishRawBatchAsync([envelopes[1]], TestContext.CancellationToken);

        Assert.HasCount(0, filterLog, "Raw dispatcher must never re-run send/publish filters.");
        Assert.IsGreaterThanOrEqualTo(1, Interlocked.Read(ref sentMetricCount));
        Assert.IsGreaterThanOrEqualTo(1, Interlocked.Read(ref publishedMetricCount));

        Activity[] dispatchActivities = startedActivities
            .Where(static a => a.Kind == ActivityKind.Producer && (a.OperationName == "send orders" || a.OperationName.StartsWith("publish ", StringComparison.Ordinal)))
            .ToArray();

        Assert.IsTrue(
            dispatchActivities.Any(a => a.Links.Any(l => l.Context.TraceId.ToString() == expectedTraceId)),
            "Expected Producer dispatch activity linked to the captured W3C traceparent.");

        Assert.IsGreaterThan(0, dispatcher.MaxBatchPayloadBytes);
        Assert.HasCount(1, await harness.Sent.SelectAsync(cancellationToken: TestContext.CancellationToken));
        Assert.HasCount(1, await harness.Published.SelectAsync(cancellationToken: TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task TestHarness_ManagesServiceBrokerHostedServicesInReverseStopOrder()
    {
        var events = new List<string>();
        var services = new ServiceCollection();
        services.AddServiceBrokerTestHarness(cfg =>
        {
            cfg.ReceiveEndpoint("orders", ep => ep.ConfigureConsumer<SeamEventConsumer>());
        });
        services.AddSingleton<Microsoft.Extensions.Hosting.IHostedService>(new TrackingHostedService("worker-1", events));
        services.AddSingleton<Microsoft.Extensions.Hosting.IHostedService>(new TrackingHostedService("worker-2", events));

        await using ServiceProvider provider = services.BuildServiceProvider();
        ITestHarness harness = provider.GetRequiredService<ITestHarness>();

        await harness.StartAsync(TestContext.CancellationToken);
        CollectionAssert.AreEqual(ExpectedStartOrder, events);

        await harness.StopAsync(TestContext.CancellationToken);
        CollectionAssert.AreEqual(ExpectedStartStopOrder, events);
    }

    [MessageType("urn:message:tests.seam:order-event:v1")]
    public interface IOrderEvent;

    public sealed record PolymorphicOrderPlaced(string OrderId) : IOrderEvent;

    public sealed record SeamRequest(string OrderId);

    public sealed record SeamReply(string Status);

    public sealed record SeamEvent(string Id);

    private sealed class ScopeTracker
    {
        public string? EndpointNameInsideConsume { get; set; }
        public bool SinkClearedAfterDispose { get; set; }
        public bool NestedSinkRestoredOuter { get; set; }
    }

    private sealed class RecordingSink(ConcurrentQueue<PreparedOutgoingEnvelope> captured) : IBrokerOutgoingSink
    {
        public ValueTask CaptureAsync(PreparedOutgoingEnvelope envelope, CancellationToken cancellationToken = default)
        {
            captured.Enqueue(envelope);
            return ValueTask.CompletedTask;
        }

        public bool TryRemoveScheduled(Guid tokenId) => false;
    }

    private sealed class SinkConsumeFilter(
        IBrokerConsumeOutgoingScope scope,
        RecordingSink sink,
        ScopeTracker tracker) : IConsumeFilter
    {
        public async Task InvokeAsync(
            ConsumeContext context,
            Func<ConsumeContext, CancellationToken, Task> next,
            CancellationToken cancellationToken = default)
        {
            tracker.EndpointNameInsideConsume = scope.CurrentEndpointName;
            using (scope.PushSink(sink))
            {
                var nestedSink = new RecordingSink(new ConcurrentQueue<PreparedOutgoingEnvelope>());
                using (scope.PushSink(nestedSink))
                {
                    Assert.AreSame(nestedSink, scope.CurrentSink);
                }

                tracker.NestedSinkRestoredOuter = ReferenceEquals(sink, scope.CurrentSink);
                await next(context, cancellationToken).ConfigureAwait(false);
            }

            tracker.SinkClearedAfterDispose = scope.CurrentSink is null;
        }
    }

    private sealed class SeamRequestConsumer(
        IPublishEndpoint diPublish,
        ISendEndpointProvider diSend) : IConsumer<SeamRequest>
    {
        public async Task ConsumeAsync(ConsumeContext<SeamRequest> context, CancellationToken cancellationToken)
        {
            await context.PublishAsync(new SeamEvent("ctx-pub"), cancellationToken).ConfigureAwait(false);
            await diPublish.PublishAsync(new SeamEvent("di-pub"), cancellationToken).ConfigureAwait(false);

            ISendEndpoint ctxEp = await context.GetSendEndpointAsync("audit", cancellationToken).ConfigureAwait(false);
            await ctxEp.SendAsync(new SeamEvent("ctx-send"), cancellationToken).ConfigureAwait(false);

            ISendEndpoint diEp = await diSend.GetSendEndpointAsync("audit", cancellationToken).ConfigureAwait(false);
            await diEp.SendAsync(new SeamEvent("di-send"), cancellationToken).ConfigureAwait(false);

            await context.RespondAsync(new SeamReply($"ok:{context.Message.OrderId}"), cancellationToken).ConfigureAwait(false);
        }
    }

    private sealed class SeamEventConsumer : IConsumer<SeamEvent>
    {
        public Task ConsumeAsync(ConsumeContext<SeamEvent> context, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }

    private sealed class RecordingSendFilter(List<string> log) : ISendFilter
    {
        public Task InvokeAsync(
            SendContext context,
            Func<SendContext, CancellationToken, Task> next,
            CancellationToken cancellationToken = default)
        {
            string messageName = context switch
            {
                SendContext<PolymorphicOrderPlaced> => nameof(PolymorphicOrderPlaced),
                SendContext<SeamEvent> => nameof(SeamEvent),
                _ => context.GetType().Name,
            };
            log.Add($"send:{messageName}");
            return next(context, cancellationToken);
        }
    }

    private sealed class RecordingPublishFilter(List<string> log) : IPublishFilter
    {
        public Task InvokeAsync(
            SendContext context,
            Func<SendContext, CancellationToken, Task> next,
            CancellationToken cancellationToken = default)
        {
            string messageName = context switch
            {
                PublishContext<PolymorphicOrderPlaced> => nameof(PolymorphicOrderPlaced),
                PublishContext<SeamEvent> => nameof(SeamEvent),
                _ => context.GetType().Name,
            };
            log.Add($"publish:{messageName}");
            return next(context, cancellationToken);
        }
    }

    private sealed class ShortCircuitPublishFilter : IPublishFilter
    {
        public Task InvokeAsync(
            SendContext context,
            Func<SendContext, CancellationToken, Task> next,
            CancellationToken cancellationToken = default) =>
            context is PublishContext<PolymorphicOrderPlaced> { Message.OrderId: "drop-me" }
                ? Task.CompletedTask
                : next(context, cancellationToken);
    }

    private sealed class TrackingHostedService(string name, List<string> events) : IServiceBrokerHostedService
    {
        public Task StartAsync(CancellationToken cancellationToken)
        {
            events.Add($"start:{name}");
            return Task.CompletedTask;
        }

        public Task StopAsync(CancellationToken cancellationToken)
        {
            events.Add($"stop:{name}");
            return Task.CompletedTask;
        }
    }
}
