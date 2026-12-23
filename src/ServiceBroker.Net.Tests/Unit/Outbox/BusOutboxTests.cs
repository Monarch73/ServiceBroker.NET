using System.Diagnostics;
using System.Text.Json;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.EntityFrameworkCore;
using ServiceBroker.Net.EntityFrameworkCore.Configuration;
using ServiceBroker.Net.EntityFrameworkCore.Entities;
using ServiceBroker.Net.EntityFrameworkCore.Runtime;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Outbox;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Testing;

namespace ServiceBroker.Net.Tests.Unit.Outbox;

[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class BusOutboxTests
{
    private static readonly string[] ExpectedFilterOrder = ["send:1", "send:2", "publish:1", "publish:2", "publish:1", "publish:2"];
    private static readonly long[] ExpectedInterleavedOrder = [1, 2, 3, 4, 5];

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task BusOutbox_StandaloneHarness_CommitsAtomicallyAndDeliversViaDeliveryService()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var time = new ManualTimeProvider();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbContext<OutboxTestDbContext>(o => o.UseSqlite(connection));
        services.AddServiceBrokerTestHarness(
            cfg =>
            {
                cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>(o =>
                {
                    o.UseGenericPolling();
                    o.UseBusOutbox();
                    o.QueryDelay = TimeSpan.FromMinutes(10);
                });
                cfg.ReceiveEndpoint("orders-queue", ep => ep.ConfigureConsumer<OrderCommandConsumer>());
                cfg.ReceiveEndpoint("audit-events", ep => ep.ConfigureConsumer<OrderEventConsumer>());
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

        await EnsureDatabaseCreatedAsync(provider, TestContext.CancellationToken);

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        await using (AsyncServiceScope scope = provider.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            var publish = scope.ServiceProvider.GetRequiredService<IPublishEndpoint>();
            var sendProvider = scope.ServiceProvider.GetRequiredService<ISendEndpointProvider>();

            db.Orders.Add(new TestOrderEntity { OrderNumber = "ORD-100", TotalAmount = 42.50m });
            await publish.PublishAsync(new Wave3TestEvent("order-created"), TestContext.CancellationToken);
            ISendEndpoint sendEndpoint = await sendProvider.GetSendEndpointAsync("orders-queue", TestContext.CancellationToken);
            await sendEndpoint.SendAsync(new Wave3TestCommand("fulfill-100"), TestContext.CancellationToken);
            await db.SaveChangesAsync(TestContext.CancellationToken);
        }

        provider.GetRequiredService<OutboxDeliverySignal<OutboxTestDbContext>>().Notify();

        Assert.IsTrue(await harness.Published.AnyAsync<Wave3TestEvent>(e => e.Name == "order-created", TestContext.CancellationToken));
        Assert.IsTrue(await harness.Sent.AnyAsync<Wave3TestCommand>(c => c.Payload == "fulfill-100", TestContext.CancellationToken));
        Assert.IsTrue(await harness.GetConsumerHarness<OrderEventConsumer>().Consumed.AnyAsync<Wave3TestEvent>(e => e.Name == "order-created", TestContext.CancellationToken));
        Assert.IsTrue(await harness.GetConsumerHarness<OrderCommandConsumer>().Consumed.AnyAsync<Wave3TestCommand>(c => c.Payload == "fulfill-100", TestContext.CancellationToken));

        IReadOnlyList<PublishedMessageRecord> published = await harness.Published.SelectAsync(cancellationToken: TestContext.CancellationToken);
        IReadOnlyList<SentMessageRecord> sent = await harness.Sent.SelectAsync(cancellationToken: TestContext.CancellationToken);

        Assert.HasCount(1, published);
        Assert.IsFalse(published[0].FromConsumerAck);
        Assert.HasCount(1, sent);
        Assert.IsFalse(sent[0].FromConsumerAck);

        await using AsyncServiceScope verifyScope = provider.CreateAsyncScope();
        var verifyDb = verifyScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
        Assert.AreEqual(1, await verifyDb.Orders.CountAsync(TestContext.CancellationToken));
        List<OutboxMessage> rows = await verifyDb.Set<OutboxMessage>().OrderBy(m => m.SequenceNumber).ToListAsync(TestContext.CancellationToken);
        Assert.HasCount(2, rows);
        Assert.IsNotNull(rows[0].OutboxId);
        Assert.AreEqual(rows[0].OutboxId, rows[1].OutboxId);
        Assert.IsTrue(rows.All(static m => m.DeliveredAtUtc is not null && m.LockId is null));
    }

    [TestMethod]
    public async Task BusOutbox_OverrideHarnessMode_AutomaticallyStartsHostedServicesAndDelivers()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var time = new ManualTimeProvider();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbContext<OutboxTestDbContext>(o => o.UseSqlite(connection));
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ServiceAddress = new Uri("https://localhost:5001"));
            cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>(o =>
            {
                o.UseGenericPolling();
                o.UseBusOutbox();
                o.QueryDelay = TimeSpan.FromMinutes(10);
            });
            cfg.ReceiveEndpoint("override-events", ep => ep.ConfigureConsumer<OrderEventConsumer>());
        });
        services.AddServiceBrokerTestHarness(configureHarness: h =>
        {
            h.TimeProvider = time;
            h.TestInactivityTimeout = TimeSpan.FromMilliseconds(100);
        });

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        await EnsureDatabaseCreatedAsync(provider, TestContext.CancellationToken);

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        await using (AsyncServiceScope scope = provider.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            var publish = scope.ServiceProvider.GetRequiredService<IPublishEndpoint>();
            await publish.PublishAsync(new Wave3TestEvent("override-event"), TestContext.CancellationToken);
            await db.SaveChangesAsync(TestContext.CancellationToken);
        }

        provider.GetRequiredService<OutboxDeliverySignal<OutboxTestDbContext>>().Notify();

        Assert.IsTrue(await harness.Published.AnyAsync<Wave3TestEvent>(e => e.Name == "override-event", TestContext.CancellationToken));
        Assert.IsTrue(await harness.GetConsumerHarness<OrderEventConsumer>().Consumed.AnyAsync<Wave3TestEvent>(e => e.Name == "override-event", TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task BusOutbox_UncommittedOrFailedSaveChanges_PersistsZeroRowsAndDeliversNothing()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var time = new ManualTimeProvider();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbContext<OutboxTestDbContext>(o => o.UseSqlite(connection));
        services.AddServiceBrokerTestHarness(
            cfg => cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>(o =>
            {
                o.UseGenericPolling();
                o.UseBusOutbox();
                o.DisableDeliveryService = true;
            }),
            h =>
            {
                h.TimeProvider = time;
                h.TestInactivityTimeout = TimeSpan.FromMilliseconds(50);
            });

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        await EnsureDatabaseCreatedAsync(provider, TestContext.CancellationToken);

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        // 1. Uncommitted scope (SaveChangesAsync never called).
        await using (AsyncServiceScope uncommittedScope = provider.CreateAsyncScope())
        {
            var db = uncommittedScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            var publish = uncommittedScope.ServiceProvider.GetRequiredService<IPublishEndpoint>();
            var sendProvider = uncommittedScope.ServiceProvider.GetRequiredService<ISendEndpointProvider>();

            db.Orders.Add(new TestOrderEntity { OrderNumber = "UNCOMMITTED" });
            await publish.PublishAsync(new Wave3TestEvent("never-saved"), TestContext.CancellationToken);
            ISendEndpoint send = await sendProvider.GetSendEndpointAsync("orders-queue", TestContext.CancellationToken);
            await send.SendAsync(new Wave3TestCommand("never-saved"), TestContext.CancellationToken);
        }

        // 2. Failing SaveChangesAsync (NOT NULL constraint violation via null OrderNumber).
        await using (AsyncServiceScope failedScope = provider.CreateAsyncScope())
        {
            var db = failedScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            var publish = failedScope.ServiceProvider.GetRequiredService<IPublishEndpoint>();

            db.Orders.Add(new TestOrderEntity { OrderNumber = null! });
            await publish.PublishAsync(new Wave3TestEvent("save-failed"), TestContext.CancellationToken);

            await Assert.ThrowsAsync<DbUpdateException>(async () =>
                await db.SaveChangesAsync(TestContext.CancellationToken));
        }

        var delivery = provider.GetRequiredService<OutboxDeliveryService<OutboxTestDbContext>>();
        Assert.AreEqual(0, await delivery.DeliverNextBatchAsync(TestContext.CancellationToken));

        await using (AsyncServiceScope verifyScope = provider.CreateAsyncScope())
        {
            var db = verifyScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            Assert.AreEqual(0, await db.Orders.CountAsync(TestContext.CancellationToken));
            Assert.AreEqual(0, await db.Set<OutboxMessage>().CountAsync(TestContext.CancellationToken));
        }

        Assert.HasCount(0, await harness.Published.SelectAsync(cancellationToken: TestContext.CancellationToken));
        Assert.HasCount(0, await harness.Sent.SelectAsync(cancellationToken: TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task IBus_WithBusOutboxEnabled_BypassesOutboxAndDeliversDirectly()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var time = new ManualTimeProvider();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddDbContext<OutboxTestDbContext>(o => o.UseSqlite(connection));
        services.AddServiceBrokerTestHarness(
            cfg =>
            {
                cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>(o =>
                {
                    o.UseGenericPolling();
                    o.UseBusOutbox();
                    o.DisableDeliveryService = true;
                });
                cfg.ReceiveEndpoint("direct-queue", ep => ep.ConfigureConsumer<OrderCommandConsumer>());
            },
            h =>
            {
                h.TimeProvider = time;
                h.TestInactivityTimeout = TimeSpan.FromMilliseconds(50);
            });

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        await EnsureDatabaseCreatedAsync(provider, TestContext.CancellationToken);

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        IBus bus = provider.GetRequiredService<IBus>();
        await bus.PublishAsync(new Wave3TestEvent("direct-pub"), TestContext.CancellationToken);
        ISendEndpoint endpoint = await bus.GetSendEndpointAsync("direct-queue", TestContext.CancellationToken);
        await endpoint.SendAsync(new Wave3TestCommand("direct-cmd"), TestContext.CancellationToken);

        Assert.IsTrue(await harness.Published.AnyAsync<Wave3TestEvent>(e => e.Name == "direct-pub", TestContext.CancellationToken));
        Assert.IsTrue(await harness.Sent.AnyAsync<Wave3TestCommand>(c => c.Payload == "direct-cmd", TestContext.CancellationToken));

        await using AsyncServiceScope verifyScope = provider.CreateAsyncScope();
        var db = verifyScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
        Assert.AreEqual(0, await db.Set<OutboxMessage>().CountAsync(TestContext.CancellationToken));
    }

    [TestMethod]
    [DoNotParallelize]
    public async Task BusOutbox_PipelineParity_RunsFiltersEnforcesLimitsAndPersistsEnvelopeMetadataAndTraceContext()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var time = new ManualTimeProvider(new DateTimeOffset(2026, 7, 1, 10, 0, 0, TimeSpan.Zero));
        var filterLog = new List<string>();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(filterLog);
        services.AddDbContext<OutboxTestDbContext>(o => o.UseSqlite(connection));
        services.AddServiceBrokerTestHarness(
            cfg =>
            {
                cfg.UseBrokerService(o => o.MaxMessageSizeBytes = 2_048);
                cfg.AddMessageType<PolymorphicOutboxEvent>();
                cfg.AddSendFilter<OrderedSendFilter1>();
                cfg.AddSendFilter<OrderedSendFilter2>();
                cfg.AddPublishFilter<OrderedPublishFilter1>();
                cfg.AddPublishFilter<OrderedPublishFilter2>();
                cfg.AddPublishFilter<DropPublishFilter>();
                cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>(o =>
                {
                    o.UseGenericPolling();
                    o.UseBusOutbox();
                    o.DisableDeliveryService = true;
                });
            },
            h => h.TimeProvider = time);

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        await EnsureDatabaseCreatedAsync(provider, TestContext.CancellationToken);

        using var testSource = new ActivitySource("ServiceBroker.Net.Tests.BusOutbox.Parity");
        using var listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name == testSource.Name,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
        };
        ActivitySource.AddActivityListener(listener);

        var correlationId = Guid.CreateVersion7();
        var causationId = Guid.CreateVersion7();
        string? capturedTraceParent;

        await using (AsyncServiceScope scope = provider.CreateAsyncScope())
        {
            var db = scope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            var sendProvider = scope.ServiceProvider.GetRequiredService<ISendEndpointProvider>();
            var publish = scope.ServiceProvider.GetRequiredService<IPublishEndpoint>();
            ISendEndpoint sendEndpoint = await sendProvider.GetSendEndpointAsync("parity-queue", TestContext.CancellationToken);

            using (Activity? activity = testSource.StartActivity("capture-op", ActivityKind.Internal))
            {
                activity?.TraceStateString = "tenant=acme";
                capturedTraceParent = activity?.Id;

                await sendEndpoint.SendAsync(
                    new PolymorphicOutboxEvent("keep-send"),
                    ctx =>
                    {
                        ctx.PartitionKey = "pk-42";
                        ctx.CorrelationId = correlationId;
                        ctx.CausationId = causationId;
                        ctx.TimeToLive = TimeSpan.FromMinutes(15);
                        ctx.Headers["x-tenant"] = "acme";
                    },
                    TestContext.CancellationToken);
            }

            // Short-circuited publish must NOT persist any row.
            await publish.PublishAsync(new PolymorphicOutboxEvent("drop-me"), TestContext.CancellationToken);

            // Surviving publish passes FIFO publish filters.
            await publish.PublishAsync(new PolymorphicOutboxEvent("keep-pub"), TestContext.CancellationToken);

            CollectionAssert.AreEqual(ExpectedFilterOrder, filterLog);

            // Reserved sb-* header rejected.
            await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(async () =>
                await sendEndpoint.SendAsync(
                    new PolymorphicOutboxEvent("bad-header"),
                    ctx => ctx.Headers["sb-reserved"] = "forbidden",
                    TestContext.CancellationToken));

            // MaxMessageSizeBytes enforced.
            await Assert.ThrowsAsync<ServiceBrokerException>(async () =>
                await sendEndpoint.SendAsync(
                    new PolymorphicOutboxEvent(new string('A', 4_000)),
                    TestContext.CancellationToken));

            await db.SaveChangesAsync(TestContext.CancellationToken);
        }

        await using AsyncServiceScope verifyScope = provider.CreateAsyncScope();
        var verifyDb = verifyScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
        var serializer = verifyScope.ServiceProvider.GetRequiredService<IMessageSerializer>();

        List<OutboxMessage> rows = await verifyDb.Set<OutboxMessage>()
            .OrderBy(m => m.SequenceNumber)
            .ToListAsync(TestContext.CancellationToken);

        Assert.HasCount(2, rows);

        OutboxMessage sendRow = rows[0];
        Assert.AreEqual(OutboxOperationKind.Send, sendRow.OperationKind);
        Assert.AreEqual("parity-queue", sendRow.EndpointName);
        Assert.AreEqual("pk-42", sendRow.PartitionKey);
        Assert.AreEqual(capturedTraceParent, sendRow.TraceParent);
        Assert.AreEqual("tenant=acme", sendRow.TraceState);

        string[]? messageTypes = JsonSerializer.Deserialize<string[]>(sendRow.MessageTypesJson);
        Assert.IsNotNull(messageTypes);
        Assert.IsGreaterThanOrEqualTo(2, messageTypes.Length);
        Assert.IsTrue(messageTypes.Contains("urn:message:tests.bus-outbox:order-event:v1", StringComparer.Ordinal));

        MessageEnvelope envelope = serializer.DeserializeEnvelope(sendRow.EnvelopeJsonUtf8);
        Assert.AreEqual(correlationId, envelope.CorrelationId);
        Assert.AreEqual(causationId, envelope.CausationId);
        Assert.AreEqual("acme", envelope.Headers["x-tenant"]);
        Assert.AreEqual(capturedTraceParent, envelope.Headers["traceparent"]);
        Assert.AreEqual("tenant=acme", envelope.Headers["tracestate"]);
        Assert.IsNotNull(envelope.ExpiresAt);
        Assert.AreEqual(time.GetUtcNow().AddMinutes(15), envelope.ExpiresAt.Value);

        OutboxMessage pubRow = rows[1];
        Assert.AreEqual(OutboxOperationKind.Publish, pubRow.OperationKind);
        Assert.AreEqual(string.Empty, pubRow.EndpointName);
    }

    [TestMethod]
    public async Task OutboxDeliveryService_InterleavedSendAndPublish_PreservesSequenceOrderAndChunksByMaxBatchPayloadBytes()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var time = new ManualTimeProvider();
        var recordedBatches = new List<(BrokerOutgoingOperationKind Kind, long[] Sequences)>();
        var seqByMessageId = new Dictionary<Guid, long>();

        var dispatcher = new RecordingRawTransportDispatcher
        {
            MaxBatchPayloadBytes = 100,
            OnSendBatchAsync = (batch, _) =>
            {
                recordedBatches.Add((BrokerOutgoingOperationKind.Send, batch.Select(e => seqByMessageId[e.MessageId]).ToArray()));
                return Task.CompletedTask;
            },
            OnPublishBatchAsync = (batch, _) =>
            {
                recordedBatches.Add((BrokerOutgoingOperationKind.Publish, batch.Select(e => seqByMessageId[e.MessageId]).ToArray()));
                return Task.CompletedTask;
            },
        };

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<TimeProvider>(time);
        services.AddSingleton<IRawBrokerTransportDispatcher>(dispatcher);
        services.AddDbContext<OutboxTestDbContext>(o => o.UseSqlite(connection));
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ServiceAddress = new Uri("https://localhost:5001"));
            cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>(o =>
            {
                o.UseGenericPolling();
                o.DisableDeliveryService = true;
            });
        });

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        await EnsureDatabaseCreatedAsync(provider, TestContext.CancellationToken);

        await using (AsyncServiceScope seedScope = provider.CreateAsyncScope())
        {
            var db = seedScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            DateTime now = time.GetUtcNow().UtcDateTime;

            // Interleaved: Send(60), Send(60), Publish(40), Publish(40), Send(40)
            // Expected chunks: [Send: 1], [Send: 2], [Publish: 3, 4], [Send: 5]
            (OutboxOperationKind Kind, int Bytes)[] spec =
            [
                (OutboxOperationKind.Send, 60),
                (OutboxOperationKind.Send, 60),
                (OutboxOperationKind.Publish, 40),
                (OutboxOperationKind.Publish, 40),
                (OutboxOperationKind.Send, 40),
            ];

            for (int i = 0; i < spec.Length; i++)
            {
                var entity = new OutboxMessage
                {
                    MessageId = Guid.CreateVersion7(),
                    OperationKind = spec[i].Kind,
                    EndpointName = spec[i].Kind == OutboxOperationKind.Send ? "orders-queue" : string.Empty,
                    PrimaryMessageType = "urn:message:test:item",
                    MessageTypesJson = "[\"urn:message:test:item\"]",
                    EnvelopeJsonUtf8 = new byte[spec[i].Bytes],
                    CreatedAtUtc = now,
                };
                db.Set<OutboxMessage>().Add(entity);
            }

            await db.SaveChangesAsync(TestContext.CancellationToken);

            foreach (OutboxMessage row in await db.Set<OutboxMessage>().OrderBy(m => m.SequenceNumber).ToListAsync(TestContext.CancellationToken))
            {
                seqByMessageId[row.MessageId] = row.SequenceNumber;
            }
        }

        var delivery = provider.GetRequiredService<OutboxDeliveryService<OutboxTestDbContext>>();
        int delivered = await delivery.DeliverNextBatchAsync(TestContext.CancellationToken);

        Assert.AreEqual(5, delivered);
        Assert.HasCount(4, recordedBatches);
        Assert.AreEqual(BrokerOutgoingOperationKind.Send, recordedBatches[0].Kind);
        Assert.HasCount(1, recordedBatches[0].Sequences);
        Assert.AreEqual(BrokerOutgoingOperationKind.Send, recordedBatches[1].Kind);
        Assert.HasCount(1, recordedBatches[1].Sequences);
        Assert.AreEqual(BrokerOutgoingOperationKind.Publish, recordedBatches[2].Kind);
        Assert.HasCount(2, recordedBatches[2].Sequences);
        Assert.AreEqual(BrokerOutgoingOperationKind.Send, recordedBatches[3].Kind);
        Assert.HasCount(1, recordedBatches[3].Sequences);

        long[] flattenedOrder = recordedBatches.SelectMany(static b => b.Sequences).ToArray();
        CollectionAssert.AreEqual(ExpectedInterleavedOrder, flattenedOrder);
    }

    private static SqliteConnection CreateOpenSqliteConnection()
    {
        var connection = new SqliteConnection("Data Source=:memory:");
        connection.Open();
        return connection;
    }

    private static async Task EnsureDatabaseCreatedAsync(ServiceProvider provider, CancellationToken cancellationToken)
    {
        await using AsyncServiceScope scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
        await db.Database.EnsureCreatedAsync(cancellationToken);
    }

    [MessageType("urn:message:tests.bus-outbox:order-event:v1")]
    private interface IOutboxOrderEvent;

    private sealed record PolymorphicOutboxEvent(string Value) : IOutboxOrderEvent;

    private sealed class OrderCommandConsumer : IConsumer<Wave3TestCommand>
    {
        public Task ConsumeAsync(ConsumeContext<Wave3TestCommand> context, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }

    private sealed class OrderEventConsumer : IConsumer<Wave3TestEvent>
    {
        public Task ConsumeAsync(ConsumeContext<Wave3TestEvent> context, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }

    private sealed class OrderedSendFilter1(List<string> log) : ISendFilter
    {
        public Task InvokeAsync(SendContext context, Func<SendContext, CancellationToken, Task> next, CancellationToken cancellationToken = default)
        {
            log.Add("send:1");
            return next(context, cancellationToken);
        }
    }

    private sealed class OrderedSendFilter2(List<string> log) : ISendFilter
    {
        public Task InvokeAsync(SendContext context, Func<SendContext, CancellationToken, Task> next, CancellationToken cancellationToken = default)
        {
            log.Add("send:2");
            return next(context, cancellationToken);
        }
    }

    private sealed class OrderedPublishFilter1(List<string> log) : IPublishFilter
    {
        public Task InvokeAsync(SendContext context, Func<SendContext, CancellationToken, Task> next, CancellationToken cancellationToken = default)
        {
            log.Add("publish:1");
            return next(context, cancellationToken);
        }
    }

    private sealed class OrderedPublishFilter2(List<string> log) : IPublishFilter
    {
        public Task InvokeAsync(SendContext context, Func<SendContext, CancellationToken, Task> next, CancellationToken cancellationToken = default)
        {
            log.Add("publish:2");
            return next(context, cancellationToken);
        }
    }

    private sealed class DropPublishFilter : IPublishFilter
    {
        public Task InvokeAsync(SendContext context, Func<SendContext, CancellationToken, Task> next, CancellationToken cancellationToken = default) =>
            context is PublishContext<PolymorphicOutboxEvent> { Message.Value: "drop-me" }
                ? Task.CompletedTask
                : next(context, cancellationToken);
    }
}
