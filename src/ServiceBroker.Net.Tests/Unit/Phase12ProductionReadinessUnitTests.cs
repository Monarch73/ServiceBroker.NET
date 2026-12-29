using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Phase 12 unit tests covering <c>FR-044</c>: per-message TTL expiration policies (<see cref="ExpiredMessagePolicy.Discard"/>
/// and <see cref="ExpiredMessagePolicy.MoveToDeadLetter"/>) and per-destination <see cref="EndpointRoutingOptions"/>
/// (<c>EnableDialogEncryption</c>, <c>RemoteBrokerInstanceGuid</c>, <c>DialogPoolSizeOverride</c>, <c>RelatedConversationGroupId</c>).
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class Phase12ProductionReadinessUnitTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task ExpiredMessageIsDiscardedWithoutInvokingConsumerWhenPolicyIsDiscard()
    {
        // FR-044: ExpiredMessagePolicy.Discard (default)
        var fakeTime = new ControllableTimeProvider(new DateTimeOffset(2026, 11, 28, 12, 0, 0, TimeSpan.Zero));
        var counter = new InvocationCounter();

        (ServiceProvider sp, ClientEndpointRegistration ep) = BuildDispatcherHost(ExpiredMessagePolicy.Discard, fakeTime, counter);
        await using (sp)
        {
            MessageDispatcher dispatcher = sp.GetRequiredService<MessageDispatcher>();
            IMessageSerializer serializer = sp.GetRequiredService<IMessageSerializer>();
            MessageTypeRegistry registry = sp.GetRequiredService<MessageTypeRegistry>();

            MessageEnvelope envelope = CreateEnvelopeWithExpiry(
                new TtlWorkItem("EXPIRED-DISCARD"),
                registry,
                serializer,
                expiresAt: fakeTime.GetUtcNow().AddSeconds(-5));

            DeliverySettlementRequest result = await dispatcher.DispatchAsync(
                ep,
                CreateDelivery(serializer.SerializeEnvelope(envelope)),
                TestContext.CancellationToken);

            Assert.IsFalse(result.IsAck);
            Assert.AreEqual(ClientNackAction.Discard, result.NackAction);
            Assert.AreEqual(0, counter.Count, "Consumer must NOT be invoked for expired messages (FR-044).");
        }
    }

    [TestMethod]
    public async Task ExpiredMessageRoutesToDeadLetterWithMessageExpiredReasonWhenPolicyIsMoveToDeadLetter()
    {
        // FR-044: ExpiredMessagePolicy.MoveToDeadLetter
        var fakeTime = new ControllableTimeProvider(new DateTimeOffset(2026, 11, 28, 12, 0, 0, TimeSpan.Zero));
        var counter = new InvocationCounter();

        (ServiceProvider sp, ClientEndpointRegistration ep) = BuildDispatcherHost(ExpiredMessagePolicy.MoveToDeadLetter, fakeTime, counter);
        await using (sp)
        {
            MessageDispatcher dispatcher = sp.GetRequiredService<MessageDispatcher>();
            IMessageSerializer serializer = sp.GetRequiredService<IMessageSerializer>();
            MessageTypeRegistry registry = sp.GetRequiredService<MessageTypeRegistry>();

            MessageEnvelope envelope = CreateEnvelopeWithExpiry(
                new TtlWorkItem("EXPIRED-DLQ"),
                registry,
                serializer,
                expiresAt: fakeTime.GetUtcNow().AddSeconds(-1));

            DeliverySettlementRequest result = await dispatcher.DispatchAsync(
                ep,
                CreateDelivery(serializer.SerializeEnvelope(envelope)),
                TestContext.CancellationToken);

            Assert.IsFalse(result.IsAck);
            Assert.AreEqual(ClientNackAction.DeadLetter, result.NackAction);
            Assert.AreEqual(DeadLetterReason.MessageExpired, result.DeadLetterReason);
            Assert.AreEqual(0, counter.Count, "Consumer must NOT be invoked for expired messages (FR-044).");
        }
    }

    [TestMethod]
    public async Task UnexpiredMessageInvokesConsumerNormally()
    {
        // FR-044: ExpiresAt in the future -> processed normally
        var fakeTime = new ControllableTimeProvider(new DateTimeOffset(2026, 11, 28, 12, 0, 0, TimeSpan.Zero));
        var counter = new InvocationCounter();

        (ServiceProvider sp, ClientEndpointRegistration ep) = BuildDispatcherHost(ExpiredMessagePolicy.MoveToDeadLetter, fakeTime, counter);
        await using (sp)
        {
            MessageDispatcher dispatcher = sp.GetRequiredService<MessageDispatcher>();
            IMessageSerializer serializer = sp.GetRequiredService<IMessageSerializer>();
            MessageTypeRegistry registry = sp.GetRequiredService<MessageTypeRegistry>();

            MessageEnvelope envelope = CreateEnvelopeWithExpiry(
                new TtlWorkItem("FRESH-OK"),
                registry,
                serializer,
                expiresAt: fakeTime.GetUtcNow().AddSeconds(60));

            DeliverySettlementRequest result = await dispatcher.DispatchAsync(
                ep,
                CreateDelivery(serializer.SerializeEnvelope(envelope)),
                TestContext.CancellationToken);

            Assert.IsTrue(result.IsAck);
            Assert.AreEqual(1, counter.Count);
        }
    }

    [TestMethod]
    public void DialogPoolManagerResolvesEndpointRoutingOptionsAndPoolSizeOverride()
    {
        // FR-044: EndpointRoutingOptions resolution by slug & full URI + DialogPoolSizeOverride
        Guid remoteGuid = Guid.NewGuid();
        Guid groupGuid = Guid.NewGuid();

        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_test_ut12;",
            DialogPoolSize = 16,
        });
        options.Value.EndpointRoutes["partner-orders"] = new EndpointRoutingOptions
        {
            EnableDialogEncryption = true,
            RemoteBrokerInstanceGuid = remoteGuid,
            DialogPoolSizeOverride = 4,
            RelatedConversationGroupId = groupGuid,
        };

        var txFactory = new SqlBrokerTransactionFactory(new DummySqlFactory());
        var resolver = new EndpointRoutingResolver(options);
        using var pool = new DialogPoolManager(new SqlDialogPoolStore(txFactory), txFactory, new DummySqlTransport(), options, resolver);

        EndpointRoutingOptions? bySlug = resolver.Resolve("partner-orders");
        EndpointRoutingOptions? byUri = resolver.Resolve("//servicebroker.net/services/partner-orders");
        EndpointRoutingOptions? unconfigured = resolver.Resolve("//servicebroker.net/services/other");

        Assert.IsNotNull(bySlug);
        Assert.IsNotNull(byUri);
        Assert.AreSame(bySlug, byUri);
        Assert.IsNull(unconfigured);
        Assert.IsTrue(byUri.EnableDialogEncryption);
        Assert.AreEqual(remoteGuid, byUri.RemoteBrokerInstanceGuid);
        Assert.AreEqual(groupGuid, byUri.RelatedConversationGroupId);

        // Verify DialogPoolSizeOverride = 4 bounds all slot selections into [0..3]
        for (int i = 0; i < 100; i++)
        {
            int slot = pool.SelectSlot($"key-{i}", "//servicebroker.net/services/partner-orders");
            Assert.IsGreaterThanOrEqualTo(0, slot);
            Assert.IsLessThan(4, slot);
        }
    }

    private static (ServiceProvider Provider, ClientEndpointRegistration Endpoint) BuildDispatcherHost(
        ExpiredMessagePolicy policy,
        TimeProvider timeProvider,
        InvocationCounter counter)
    {
        var servicesWithFake = new ServiceCollection();
        servicesWithFake.AddLogging();
        servicesWithFake.AddSingleton(counter);
        servicesWithFake.AddSingleton(timeProvider);
        servicesWithFake.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt => opt.ApplicationName = "ut12-ttl");
            cfg.ReceiveEndpoint("ttl-orders", ep =>
            {
                ep.ExpiredMessagePolicy = policy;
                ep.ConfigureConsumer<TtlTestConsumer>();
            });
        });
        servicesWithFake.AddSingleton(sp2 => new MessageDispatcher(
            sp2.GetRequiredService<IServiceScopeFactory>(),
            sp2.GetRequiredService<ClientConfigurationSnapshot>(),
            sp2.GetRequiredService<MessageTypeRegistry>(),
            sp2.GetRequiredService<IMessageSerializer>(),
            sp2.GetRequiredService<MessageUpcasterPipeline>(),
            NullLogger<MessageDispatcher>.Instance,
            timeProvider));

        ServiceProvider finalSp = servicesWithFake.BuildServiceProvider();
        ClientEndpointRegistration epReg = finalSp.GetRequiredService<ClientConfigurationSnapshot>().Endpoints[0];
        return (finalSp, epReg);
    }

    private static MessageEnvelope CreateEnvelopeWithExpiry(
        TtlWorkItem item,
        MessageTypeRegistry registry,
        IMessageSerializer serializer,
        DateTimeOffset expiresAt)
    {
        RegisteredMessageType reg = registry.Register<TtlWorkItem>();
        return new MessageEnvelope
        {
            MessageId = Guid.CreateVersion7(),
            MessageType = reg.PrimaryUrn,
            MessageTypes = reg.MessageTypes,
            SentAt = expiresAt.AddMinutes(-1),
            ExpiresAt = expiresAt,
            SourceService = "ut12-sender",
            Payload = serializer.SerializePayload(item, typeof(TtlWorkItem)),
        };
    }

    private static ReceivedClientDelivery CreateDelivery(ReadOnlyMemory<byte> bytes) =>
        new(
            "del-ttl-1",
            bytes,
            new ServiceBrokerReceiveInfo(
                "del-ttl-1",
                Guid.NewGuid(),
                Guid.NewGuid(),
                1,
                "//servicebroker.net/services/ttl-orders",
                "//servicebroker.net/v1/contracts/messaging",
                0,
                0,
                DateTimeOffset.UtcNow.AddSeconds(30)),
            ExpectsResponse: false);

    [MessageType("urn:message:ut12:ttl-work-item:v1")]
    private sealed record TtlWorkItem(string Name);

    private sealed class InvocationCounter
    {
        private int _count;
        public int Count => Volatile.Read(ref _count);
        public void Increment() => Interlocked.Increment(ref _count);
    }

    private sealed class TtlTestConsumer(InvocationCounter counter) : IConsumer<TtlWorkItem>
    {
        public Task ConsumeAsync(ConsumeContext<TtlWorkItem> context, CancellationToken cancellationToken = default)
        {
            counter.Increment();
            return Task.CompletedTask;
        }
    }

    private sealed class ControllableTimeProvider(DateTimeOffset utcNow) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => utcNow;
    }

    private sealed class DummySqlFactory : ISqlConnectionFactory
    {
        public ValueTask<Microsoft.Data.SqlClient.SqlConnection> CreateOpenConnectionAsync(CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException();
        public string DescribeTarget() => "localhost/sb_test_ut12";
    }

    private sealed class DummySqlTransport : IServiceBrokerTransport
    {
        public Task<Guid> BeginDialogAsync(IBrokerTransactionContext transaction, string initiatorServiceUri, string targetServiceUri, string contractUri, bool encryption = false, int? lifetimeSeconds = null, string? targetBrokerInstance = null, Guid? relatedConversationGroupId = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(Guid.NewGuid());
        public Task SendAsync(IBrokerTransactionContext transaction, Guid conversationHandle, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task SendMulticastAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(IBrokerTransactionContext transaction, string schemaName, string queueName, int batchSize = 1, int waitTimeoutMs = 5_000, CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlyList<ReceivedBrokerMessage>>([]);
        public Task EndConversationAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int? errorCode = null, string? errorDescription = null, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task BeginConversationTimerAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int timeoutSeconds, CancellationToken cancellationToken = default) => Task.CompletedTask;
    }
}
