using System.Data.Common;
using System.Diagnostics.Metrics;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.EntityFrameworkCore;
using ServiceBroker.Net.EntityFrameworkCore.Entities;
using ServiceBroker.Net.EntityFrameworkCore.Runtime;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Outbox;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Testing;

namespace ServiceBroker.Net.Tests.Unit.Outbox;

[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ConsumerInboxTests
{
    private static readonly string[] ExpectedDistinctEndpoints = ["ep-alpha", "ep-beta"];

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    [DoNotParallelize]
    public async Task ConsumerInbox_DuplicateMessageIdOnSameEndpoint_SkipsReexecutionAcksAndIncrementsMetric()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var time = new ManualTimeProvider();
        var state = new ExecutionTracker();
        long duplicateMetricCount = 0;

        using var meterListener = new MeterListener();
        meterListener.InstrumentPublished = (instrument, listener) =>
        {
            if (instrument.Meter == ServiceBrokerMetrics.Meter
                && instrument.Name == ServiceBrokerOutboxMetrics.InboxDuplicatesSkippedName)
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        meterListener.SetMeasurementEventCallback<long>((_, measurement, tags, _) =>
        {
            foreach (KeyValuePair<string, object?> tag in tags)
            {
                if (string.Equals(tag.Key, ServiceBrokerDiagnostics.Tags.MessagingDestinationName, StringComparison.Ordinal)
                    && Equals(tag.Value, "dup-ep"))
                {
                    Interlocked.Add(ref duplicateMetricCount, measurement);
                }
            }
        });
        meterListener.Start();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(state);
        services.AddDbContext<OutboxTestDbContext>(o => o.UseSqlite(connection));
        services.AddServiceBrokerTestHarness(
            cfg =>
            {
                cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>(o =>
                {
                    o.UseGenericPolling();
                    o.DisableDeliveryService = true;
                });
                cfg.ReceiveEndpoint("dup-ep", ep =>
                {
                    ep.UseEntityFrameworkInbox<OutboxTestDbContext>();
                    ep.ConfigureConsumer<CountingInboxConsumer>();
                });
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

        var serializer = provider.GetRequiredService<IMessageSerializer>();
        var registry = provider.GetRequiredService<MessageTypeRegistry>();
        Guid messageId = Guid.CreateVersion7();
        ReadOnlyMemory<byte> rawEnvelope = CreateRawEnvelope(serializer, registry, messageId, "dup-ep", new Wave3TestEvent("once"));

        await harness.InjectRawEnvelopeAsync("dup-ep", rawEnvelope, expectsResponse: false, TestContext.CancellationToken);
        IReadOnlyList<ConsumedMessageRecord> first = await harness.Consumed.SelectAsync(
            r => r.MessageId == messageId,
            TestContext.CancellationToken);
        Assert.HasCount(1, first);

        // Redeliver exact same MessageId to the same endpoint.
        await harness.InjectRawEnvelopeAsync("dup-ep", rawEnvelope, expectsResponse: false, TestContext.CancellationToken);
        IReadOnlyList<ConsumedMessageRecord> both = await harness.Consumed.SelectAsync(
            r => r.MessageId == messageId,
            TestContext.CancellationToken);

        // Both deliveries complete/ACK cleanly with zero faults or dead-letters.
        Assert.HasCount(2, both);
        Assert.HasCount(0, await harness.Faulted.SelectAsync(cancellationToken: TestContext.CancellationToken));
        Assert.HasCount(0, await harness.DeadLettered.SelectAsync(cancellationToken: TestContext.CancellationToken));
        Assert.AreEqual(1, state.Count);
        Assert.AreEqual(1, Interlocked.Read(ref duplicateMetricCount));

        await using AsyncServiceScope verifyScope = provider.CreateAsyncScope();
        var db = verifyScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
        Assert.AreEqual(1, await db.Orders.CountAsync(TestContext.CancellationToken));
        Assert.AreEqual(1, await db.Set<InboxState>().CountAsync(TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task ConsumerInbox_SameMessageIdOnTwoDistinctEndpoints_ExecutesOncePerEndpoint()
    {
        string dbPath = Path.Combine(Path.GetTempPath(), $"sb-inbox-distinct-{Guid.NewGuid():N}.db");
        string connectionString = new SqliteConnectionStringBuilder
        {
            DataSource = dbPath,
            Pooling = false,
            DefaultTimeout = 30,
        }.ToString();

        var time = new ManualTimeProvider();
        var state = new ExecutionTracker();

        try
        {
            var services = new ServiceCollection();
            services.AddLogging();
            services.AddSingleton(state);
            services.AddDbContext<OutboxTestDbContext>(o => o.UseSqlite(connectionString));
            services.AddServiceBrokerTestHarness(
                cfg =>
                {
                    cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>(o =>
                    {
                        o.UseGenericPolling();
                        o.DisableDeliveryService = true;
                    });
                    cfg.ReceiveEndpoint("ep-alpha", ep =>
                    {
                        ep.UseEntityFrameworkInbox<OutboxTestDbContext>();
                        ep.ConfigureConsumer<CountingInboxConsumer>();
                    });
                    cfg.ReceiveEndpoint("ep-beta", ep =>
                    {
                        ep.UseEntityFrameworkInbox<OutboxTestDbContext>();
                        ep.ConfigureConsumer<CountingInboxConsumer>();
                    });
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
            await using (AsyncServiceScope walScope = provider.CreateAsyncScope())
            {
                var walDb = walScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
                await walDb.Database.ExecuteSqlRawAsync("PRAGMA journal_mode=WAL;", TestContext.CancellationToken);
            }

            ITestHarness harness = provider.GetRequiredService<ITestHarness>();
            await harness.StartAsync(TestContext.CancellationToken);

            var serializer = provider.GetRequiredService<IMessageSerializer>();
            var registry = provider.GetRequiredService<MessageTypeRegistry>();
            Guid messageId = Guid.CreateVersion7();

            ReadOnlyMemory<byte> alphaEnvelope = CreateRawEnvelope(serializer, registry, messageId, "ep-alpha", new Wave3TestEvent("shared"));
            ReadOnlyMemory<byte> betaEnvelope = CreateRawEnvelope(serializer, registry, messageId, "ep-beta", new Wave3TestEvent("shared"));

            await harness.InjectRawEnvelopeAsync("ep-alpha", alphaEnvelope, expectsResponse: false, TestContext.CancellationToken);
            await harness.InjectRawEnvelopeAsync("ep-beta", betaEnvelope, expectsResponse: false, TestContext.CancellationToken);

            Assert.IsTrue(await harness.Consumed.AnyAsync(
                r => r.MessageId == messageId && r.EndpointName == "ep-alpha",
                TestContext.CancellationToken));
            Assert.IsTrue(await harness.Consumed.AnyAsync(
                r => r.MessageId == messageId && r.EndpointName == "ep-beta",
                TestContext.CancellationToken));

            Assert.AreEqual(2, state.Count);

            await using AsyncServiceScope verifyScope = provider.CreateAsyncScope();
            var db = verifyScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            Assert.AreEqual(2, await db.Orders.CountAsync(TestContext.CancellationToken));
            string[] endpoints = await db.Set<InboxState>()
                .OrderBy(s => s.EndpointName)
                .Select(s => s.EndpointName)
                .ToArrayAsync(TestContext.CancellationToken);
            CollectionAssert.AreEqual(ExpectedDistinctEndpoints, endpoints);
        }
        finally
        {
            TryDeleteTempSqliteFiles(dbPath);
        }
    }

    [TestMethod]
    public async Task ConsumerInbox_DownstreamContextAndDiEmits_ZeroDoubleSendAndPreserveCorrelation()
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
                cfg.ReceiveEndpoint("fanout-ep", ep =>
                {
                    ep.UseEntityFrameworkInbox<OutboxTestDbContext>();
                    ep.ConfigureConsumer<FanoutInboxConsumer>();
                });
                cfg.ReceiveEndpoint("target-a", ep => ep.ConfigureConsumer<SinkCommandConsumer>());
                cfg.ReceiveEndpoint("target-b", ep => ep.ConfigureConsumer<SinkCommandConsumer>());
            },
            h =>
            {
                h.TimeProvider = time;
                h.TestInactivityTimeout = TimeSpan.FromMilliseconds(150);
            });

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        await EnsureDatabaseCreatedAsync(provider, TestContext.CancellationToken);

        ITestHarness harness = provider.GetRequiredService<ITestHarness>();
        await harness.StartAsync(TestContext.CancellationToken);

        var correlationId = Guid.CreateVersion7();
        Guid triggerMessageId = Guid.CreateVersion7();
        var serializer = provider.GetRequiredService<IMessageSerializer>();
        var registry = provider.GetRequiredService<MessageTypeRegistry>();
        ReadOnlyMemory<byte> rawTrigger = CreateRawEnvelope(
            serializer,
            registry,
            triggerMessageId,
            "fanout-ep",
            new TriggerFanoutCommand("run"),
            correlationId: correlationId);

        await harness.InjectRawEnvelopeAsync("fanout-ep", rawTrigger, expectsResponse: false, TestContext.CancellationToken);

        Assert.IsTrue(await harness.GetConsumerHarness<FanoutInboxConsumer>().Consumed.AnyAsync<TriggerFanoutCommand>(
            c => c.Tag == "run",
            TestContext.CancellationToken));

        // OutboxDeliveryService delivers all 6 staged downstream messages (4 publishes + 2 sends).
        // Verify 0 piggybacked sends/publishes on DeliveryAck (FromConsumerAck == false).
        Assert.IsTrue(await harness.Published.AnyAsync<Wave3TestEvent>(e => e.Name == "di-pub", TestContext.CancellationToken));
        Assert.IsTrue(await harness.Sent.AnyAsync<Wave3TestCommand>(c => c.Payload == "ctx-send", TestContext.CancellationToken));
        Assert.IsTrue(await harness.Sent.AnyAsync<Wave3TestCommand>(c => c.Payload == "di-send", TestContext.CancellationToken));

        IReadOnlyList<PublishedMessageRecord> published = await harness.Published.SelectAsync(cancellationToken: TestContext.CancellationToken);
        IReadOnlyList<SentMessageRecord> sent = await harness.Sent.SelectAsync(cancellationToken: TestContext.CancellationToken);

        Assert.HasCount(4, published);
        Assert.IsTrue(published.All(static p => !p.FromConsumerAck));

        SentMessageRecord[] downstreamSent = sent.Where(static s => s.EndpointName is "target-a" or "target-b").ToArray();
        Assert.HasCount(2, downstreamSent);
        Assert.IsTrue(downstreamSent.All(static s => !s.FromConsumerAck));

        await using AsyncServiceScope verifyScope = provider.CreateAsyncScope();
        var db = verifyScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
        List<OutboxMessage> outboxRows = await db.Set<OutboxMessage>()
            .OrderBy(m => m.SequenceNumber)
            .ToListAsync(TestContext.CancellationToken);

        Assert.HasCount(6, outboxRows);
        Assert.IsTrue(outboxRows.All(m => m.InboxMessageId == triggerMessageId && m.InboxEndpointName == "fanout-ep"));
        Assert.IsTrue(outboxRows.All(static m => m.DeliveredAtUtc is not null));

        foreach (OutboxMessage row in outboxRows)
        {
            MessageEnvelope envelope = serializer.DeserializeEnvelope(row.EnvelopeJsonUtf8);
            Assert.AreEqual(correlationId, envelope.CorrelationId);
            Assert.AreEqual(triggerMessageId, envelope.CausationId);
        }
    }

    [TestMethod]
    public async Task ConsumerInbox_RespondAsync_RemainsOnDeliveryAckWhilePublishedEventUsesOutbox()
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
                    o.DisableDeliveryService = true;
                });
                cfg.ReceiveEndpoint("rpc-ep", ep =>
                {
                    ep.UseEntityFrameworkInbox<OutboxTestDbContext>();
                    ep.ConfigureConsumer<InboxRequestConsumer>();
                });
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

        IRequestClient<InboxRequest> client = harness.CreateRequestClient<InboxRequest>("rpc-ep", TimeSpan.FromSeconds(5));
        Response<InboxReply> reply = await client.GetResponseAsync<InboxReply>(new InboxRequest("ORD-RPC"), TestContext.CancellationToken);

        Assert.AreEqual("accepted:ORD-RPC", reply.Message.Status);

        // Reply arrived via DeliveryAck even though OutboxDeliveryService is disabled.
        Assert.HasCount(0, await harness.Published.SelectAsync(cancellationToken: TestContext.CancellationToken));

        await using (AsyncServiceScope verifyScope = provider.CreateAsyncScope())
        {
            var db = verifyScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            Assert.AreEqual(1, await db.Orders.CountAsync(TestContext.CancellationToken));
            Assert.AreEqual(1, await db.Set<InboxState>().CountAsync(TestContext.CancellationToken));
            OutboxMessage outbox = await db.Set<OutboxMessage>().SingleAsync(TestContext.CancellationToken);
            Assert.IsNull(outbox.DeliveredAtUtc);
        }

        // Now deliver the staged outbox event manually and confirm it reaches harness.Published with FromConsumerAck == false.
        var delivery = provider.GetRequiredService<OutboxDeliveryService<OutboxTestDbContext>>();
        Assert.AreEqual(1, await delivery.DeliverNextBatchAsync(TestContext.CancellationToken));

        IReadOnlyList<PublishedMessageRecord> published = await harness.Published.SelectAsync(cancellationToken: TestContext.CancellationToken);
        Assert.HasCount(1, published);
        Assert.IsFalse(published[0].FromConsumerAck);
    }

    [TestMethod]
    [DataRow(false, true)]
    [DataRow(true, true)]
    [DataRow(true, false)]
    public async Task ConsumerInbox_AtomicRollbackAndRetry_RollsBackAllWritesAndCommitsOnRetry(
        bool callSaveChangesBeforeThrow,
        bool useImmediateRetry)
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var time = new ManualTimeProvider();
        var tracker = new FlakyConsumerTracker { CallSaveChangesBeforeThrow = callSaveChangesBeforeThrow };

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(tracker);
        services.AddDbContext<OutboxTestDbContext>(o => o.UseSqlite(connection));
        services.AddServiceBrokerTestHarness(
            cfg =>
            {
                cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>(o =>
                {
                    o.UseGenericPolling();
                    o.DisableDeliveryService = true;
                });
                cfg.ReceiveEndpoint("retry-ep", ep =>
                {
                    if (useImmediateRetry)
                    {
                        ep.UseImmediateRetry(r => r.Immediate(1));
                    }
                    else
                    {
                        ep.UseDelayedRedelivery(r => r.Intervals(TimeSpan.FromSeconds(5)));
                    }

                    ep.UseEntityFrameworkInbox<OutboxTestDbContext>();
                    ep.ConfigureConsumer<FlakyInboxConsumer>();
                });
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

        ISendEndpoint ep = await harness.Bus.GetSendEndpointAsync("retry-ep", TestContext.CancellationToken);
        await ep.SendAsync(new Wave3TestCommand("flaky-op"), TestContext.CancellationToken);

        if (!useImmediateRetry)
        {
            // Wait until attempt 1 failed and rolled back cleanly before advancing virtual time for Tier 2 redelivery.
            await tracker.FirstFailureObserved.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);

            await using (AsyncServiceScope verifyRollbackScope = provider.CreateAsyncScope())
            {
                var db = verifyRollbackScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
                Assert.AreEqual(0, await db.Orders.CountAsync(TestContext.CancellationToken));
                Assert.AreEqual(0, await db.Set<InboxState>().CountAsync(TestContext.CancellationToken));
                Assert.AreEqual(0, await db.Set<OutboxMessage>().CountAsync(TestContext.CancellationToken));
            }

            time.Advance(TimeSpan.FromSeconds(5));
        }

        Assert.IsTrue(await harness.GetConsumerHarness<FlakyInboxConsumer>().Consumed.AnyAsync<Wave3TestCommand>(
            c => c.Payload == "flaky-op",
            TestContext.CancellationToken));

        Assert.AreEqual(2, tracker.Attempts);

        await using AsyncServiceScope verifyScope = provider.CreateAsyncScope();
        var verifyDb = verifyScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
        Assert.AreEqual(1, await verifyDb.Orders.CountAsync(TestContext.CancellationToken));
        Assert.AreEqual(1, await verifyDb.Set<InboxState>().CountAsync(TestContext.CancellationToken));
        Assert.AreEqual(1, await verifyDb.Set<OutboxMessage>().CountAsync(TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task ConsumerInbox_CallerOwnedOuterTransaction_PreservesTrackedEntitiesOnSavepointConflictFailureAndSuppressesSignal()
    {
        await using SqliteConnection connection = CreateOpenSqliteConnection();
        var interceptor = new InjectDuplicateBeforeSavepointInterceptor();
        var time = new ManualTimeProvider();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<TimeProvider>(time);
        services.AddSingleton<IRawBrokerTransportDispatcher>(new RecordingRawTransportDispatcher());
        services.AddDbContext<OutboxTestDbContext>(o =>
            o.UseSqlite(connection).AddInterceptors(interceptor));
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ServiceAddress = new Uri("https://localhost:5001"));
            cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>(o =>
            {
                o.UseGenericPolling();
                o.DisableDeliveryService = true;
                o.DisableInboxCleanupService = true;
            });
        });

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });
        await EnsureDatabaseCreatedAsync(provider, TestContext.CancellationToken);

        // 1. Unique-constraint conflict inside a savepoint-capable outer transaction:
        //    savepoint rollback + detach only failed InboxState + caller entity stays intact + duplicate ACK.
        Guid conflictMessageId = Guid.CreateVersion7();
        interceptor.Arm(conflictMessageId, "outer-tx-ep", time.GetUtcNow().UtcDateTime);

        await using (AsyncServiceScope conflictScope = provider.CreateAsyncScope())
        {
            var db = conflictScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            var filter = conflictScope.ServiceProvider.GetRequiredService<InboxConsumeFilter<OutboxTestDbContext>>();

            await using IDbContextTransaction outerTx = await db.Database.BeginTransactionAsync(TestContext.CancellationToken);
            Assert.IsTrue(outerTx.SupportsSavepoints);

            var callerOrder = new TestOrderEntity { OrderNumber = "CALLER-CONFLICT-SURVIVES" };
            db.Orders.Add(callerOrder);

            int consumerCalls = 0;
            await filter.InvokeAsync(
                new StubConsumeContext(conflictMessageId, "outer-tx-ep"),
                (_, _) =>
                {
                    consumerCalls++;
                    return Task.CompletedTask;
                },
                TestContext.CancellationToken);

            Assert.IsTrue(interceptor.Injected);
            Assert.AreEqual(0, consumerCalls);
            Assert.AreEqual(EntityState.Added, db.Entry(callerOrder).State);
            Assert.IsEmpty(db.ChangeTracker.Entries<InboxState>().ToArray());

            await db.SaveChangesAsync(TestContext.CancellationToken);
            await outerTx.CommitAsync(TestContext.CancellationToken);

            Assert.AreEqual(1, await db.Orders.CountAsync(o => o.OrderNumber == "CALLER-CONFLICT-SURVIVES", TestContext.CancellationToken));
        }

        // 2. Consumer failure inside a caller-owned outer transaction:
        //    caller-tracked entity stays intact (ChangeTracker.Clear() is NOT called).
        await using (AsyncServiceScope failureScope = provider.CreateAsyncScope())
        {
            var db = failureScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            var filter = failureScope.ServiceProvider.GetRequiredService<InboxConsumeFilter<OutboxTestDbContext>>();

            await using IDbContextTransaction outerTx = await db.Database.BeginTransactionAsync(TestContext.CancellationToken);
            var callerOrder = new TestOrderEntity { OrderNumber = "CALLER-FAILURE-SURVIVES" };
            db.Orders.Add(callerOrder);

            await Assert.ThrowsExactlyAsync<InvalidOperationException>(async () =>
                await filter.InvokeAsync(
                    new StubConsumeContext(Guid.CreateVersion7(), "outer-tx-ep"),
                    (_, _) => throw new InvalidOperationException("consumer boom inside outer tx"),
                    TestContext.CancellationToken));

            Assert.AreNotEqual(EntityState.Detached, db.Entry(callerOrder).State);
            await outerTx.RollbackAsync(TestContext.CancellationToken);
        }

        // 3. Successful consume with captured outbox message inside a caller-owned outer transaction:
        //    OutboxDeliverySignal must NOT be pulsed before caller commits.
        await using (AsyncServiceScope signalScope = provider.CreateAsyncScope())
        {
            var db = signalScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            var filter = signalScope.ServiceProvider.GetRequiredService<InboxConsumeFilter<OutboxTestDbContext>>();
            var outgoingScope = signalScope.ServiceProvider.GetRequiredService<IBrokerConsumeOutgoingScope>();
            var signal = signalScope.ServiceProvider.GetRequiredService<OutboxDeliverySignal<OutboxTestDbContext>>();

            Task waiter = signal.WaitAsync(TimeSpan.FromSeconds(5), time, TestContext.CancellationToken);

            await using IDbContextTransaction outerTx = await db.Database.BeginTransactionAsync(TestContext.CancellationToken);
            await filter.InvokeAsync(
                new StubConsumeContext(Guid.CreateVersion7(), "outer-tx-ep"),
                async (_, ct) =>
                {
                    await outgoingScope.CurrentSink!.CaptureAsync(
                        new PreparedOutgoingEnvelope(
                            MessageId: Guid.CreateVersion7(),
                            OperationKind: BrokerOutgoingOperationKind.Publish,
                            EndpointName: string.Empty,
                            PartitionKey: null,
                            PrimaryMessageType: "urn:message:test:event",
                            MessageTypes: ["urn:message:test:event"],
                            EnvelopeJsonUtf8: "{}"u8.ToArray(),
                            CreatedAtUtc: time.GetUtcNow()),
                        ct);
                },
                TestContext.CancellationToken);

            Assert.IsFalse(waiter.IsCompleted, "OutboxDeliverySignal must not be pulsed while outer transaction is uncommitted.");

            // Unblock waiter cleanly by advancing manual time provider.
            time.Advance(TimeSpan.FromSeconds(5));
            await waiter;
            await outerTx.RollbackAsync(TestContext.CancellationToken);
        }
    }

    private static SqliteConnection CreateOpenSqliteConnection()
    {
        var connection = new SqliteConnection("Data Source=:memory:");
        connection.Open();
        return connection;
    }

    private static void TryDeleteTempSqliteFiles(string dbPath)
    {
        foreach (string candidate in new[] { dbPath, $"{dbPath}-wal", $"{dbPath}-shm" })
        {
            try
            {
                if (File.Exists(candidate))
                {
                    File.Delete(candidate);
                }
            }
            catch (IOException)
            {
                // Best-effort cleanup for transient OS file handle release.
            }
        }
    }

    private static async Task EnsureDatabaseCreatedAsync(ServiceProvider provider, CancellationToken cancellationToken)
    {
        await using AsyncServiceScope scope = provider.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
        await db.Database.EnsureCreatedAsync(cancellationToken);
    }

    private static ReadOnlyMemory<byte> CreateRawEnvelope<TMessage>(
        IMessageSerializer serializer,
        MessageTypeRegistry registry,
        Guid messageId,
        string destinationEndpoint,
        TMessage payload,
        Guid? correlationId = null)
        where TMessage : class
    {
        RegisteredMessageType registration = registry.Register<TMessage>();
        var envelope = new MessageEnvelope
        {
            MessageId = messageId,
            MessageType = registration.PrimaryUrn,
            MessageTypes = registration.MessageTypes,
            SchemaVersion = registration.SchemaVersion,
            CorrelationId = correlationId,
            CausationId = null,
            ConversationId = null,
            SentAt = DateTimeOffset.UtcNow,
            ExpiresAt = null,
            SourceService = "test-sender",
            DestinationService = destinationEndpoint,
            ResponseService = null,
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
            Payload = serializer.SerializePayload(payload, typeof(TMessage)),
        };

        return serializer.SerializeEnvelope(envelope);
    }

    private sealed record TriggerFanoutCommand(string Tag);

    private sealed record InboxRequest(string OrderNumber);

    private sealed record InboxReply(string Status);

    private sealed class ExecutionTracker
    {
        private int _count;

        public int Count => Volatile.Read(ref _count);

        public void Increment() => Interlocked.Increment(ref _count);
    }

    private sealed class FlakyConsumerTracker
    {
        private int _attempts;

        public bool CallSaveChangesBeforeThrow { get; init; }

        public int Attempts => Volatile.Read(ref _attempts);

        public TaskCompletionSource FirstFailureObserved { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int NextAttempt() => Interlocked.Increment(ref _attempts);
    }

    private sealed class CountingInboxConsumer(
        OutboxTestDbContext dbContext,
        ExecutionTracker tracker) : IConsumer<Wave3TestEvent>
    {
        public Task ConsumeAsync(ConsumeContext<Wave3TestEvent> context, CancellationToken cancellationToken)
        {
            tracker.Increment();
            dbContext.Orders.Add(new TestOrderEntity { OrderNumber = $"ORD-{context.Message.Name}" });
            return Task.CompletedTask;
        }
    }

    private sealed class FanoutInboxConsumer(
        IPublishEndpoint diPublish,
        ISendEndpointProvider diSend) : IConsumer<TriggerFanoutCommand>
    {
        public async Task ConsumeAsync(ConsumeContext<TriggerFanoutCommand> context, CancellationToken cancellationToken)
        {
            await context.PublishAsync(new Wave3TestEvent("ctx-pub"), cancellationToken);
            await context.PublishBatchAsync(
                [new Wave3TestEvent("ctx-batch-1"), new Wave3TestEvent("ctx-batch-2")],
                cancellationToken: cancellationToken);
            await diPublish.PublishAsync(new Wave3TestEvent("di-pub"), cancellationToken);

            ISendEndpoint ctxSendEp = await context.GetSendEndpointAsync("target-a", cancellationToken);
            await ctxSendEp.SendAsync(new Wave3TestCommand("ctx-send"), cancellationToken);

            ISendEndpoint diSendEp = await diSend.GetSendEndpointAsync("target-b", cancellationToken);
            await diSendEp.SendAsync(new Wave3TestCommand("di-send"), cancellationToken);
        }
    }

    private sealed class SinkCommandConsumer : IConsumer<Wave3TestCommand>
    {
        public Task ConsumeAsync(ConsumeContext<Wave3TestCommand> context, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }

    private sealed class InboxRequestConsumer(OutboxTestDbContext dbContext) : IConsumer<InboxRequest>
    {
        public async Task ConsumeAsync(ConsumeContext<InboxRequest> context, CancellationToken cancellationToken)
        {
            dbContext.Orders.Add(new TestOrderEntity { OrderNumber = context.Message.OrderNumber });
            await context.PublishAsync(new Wave3TestEvent("rpc-accepted"), cancellationToken);
            await context.RespondAsync(new InboxReply($"accepted:{context.Message.OrderNumber}"), cancellationToken);
        }
    }

    private sealed class FlakyInboxConsumer(
        OutboxTestDbContext dbContext,
        FlakyConsumerTracker tracker) : IConsumer<Wave3TestCommand>
    {
        public async Task ConsumeAsync(ConsumeContext<Wave3TestCommand> context, CancellationToken cancellationToken)
        {
            int attempt = tracker.NextAttempt();
            dbContext.Orders.Add(new TestOrderEntity { OrderNumber = $"{context.Message.Payload}-attempt-{attempt}" });

            if (attempt == 1 && tracker.CallSaveChangesBeforeThrow)
            {
                await dbContext.SaveChangesAsync(cancellationToken);
            }

            await context.PublishAsync(new Wave3TestEvent($"after-{context.Message.Payload}"), cancellationToken);

            if (attempt == 1)
            {
                tracker.FirstFailureObserved.TrySetResult();
                throw new InvalidOperationException("transient consumer boom");
            }
        }
    }

    private sealed class InjectDuplicateBeforeSavepointInterceptor : DbTransactionInterceptor
    {
        private Guid _messageId;
        private string _endpointName = string.Empty;
        private DateTime _timestampUtc;
        private int _armed;

        public bool Injected { get; private set; }

        public void Arm(Guid messageId, string endpointName, DateTime timestampUtc)
        {
            _messageId = messageId;
            _endpointName = endpointName;
            _timestampUtc = timestampUtc;
            Injected = false;
            Volatile.Write(ref _armed, 1);
        }

        public override async ValueTask<InterceptionResult> CreatingSavepointAsync(
            DbTransaction transaction,
            TransactionEventData eventData,
            InterceptionResult result,
            CancellationToken cancellationToken = default)
        {
            if (Interlocked.CompareExchange(ref _armed, 0, 1) == 1
                && transaction.Connection is not null)
            {
                await using DbCommand insert = transaction.Connection.CreateCommand();
                insert.Transaction = transaction;
                insert.CommandText =
                    "INSERT INTO InboxStates (MessageId, EndpointName, ReceivedAtUtc, ProcessedAtUtc, LockId, ConcurrencyToken) " +
                    "VALUES ($messageId, $endpointName, $receivedAtUtc, $processedAtUtc, NULL, $concurrencyToken);";

                AddParam(insert, "$messageId", _messageId);
                AddParam(insert, "$endpointName", _endpointName);
                AddParam(insert, "$receivedAtUtc", _timestampUtc);
                AddParam(insert, "$processedAtUtc", _timestampUtc);
                AddParam(insert, "$concurrencyToken", Guid.CreateVersion7());

                _ = await insert.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                Injected = true;
            }

            return result;
        }

        private static void AddParam(DbCommand command, string name, object value)
        {
            DbParameter parameter = command.CreateParameter();
            parameter.ParameterName = name;
            parameter.Value = value;
            command.Parameters.Add(parameter);
        }
    }
}
