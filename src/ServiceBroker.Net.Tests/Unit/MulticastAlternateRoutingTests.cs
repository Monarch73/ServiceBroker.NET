using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Verifies filtered fan-out and alternate endpoint routing of <see cref="MulticastPublishEndpoint"/> without SQL Server.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class MulticastAlternateRoutingTests
{
    private const string Urn = "urn:message:orders:created:v1";
    private const string BaseUrn = "urn:message:orders:event:v1";
    private static readonly SystemTextJsonMessageSerializer Serializer = new();

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task Publish_UnfilteredOrWithoutAlternate_DoesNotReadEnvelope()
    {
        byte[] notAnEnvelope = "{}"u8.ToArray();
        using var harness = new Harness(new SqlServerTransportOptions(), SubscriptionBinding.CreateUnfiltered(Urn));

        PublishDispatchResult delivered = await harness.PublishAsync([Urn], notAnEnvelope, TestContext.CancellationToken);
        PublishDispatchResult unsubscribed = await harness.PublishAsync([BaseUrn], notAnEnvelope, TestContext.CancellationToken);

        Assert.AreEqual(new PublishDispatchResult(1, RoutedToAlternate: false), delivered);
        Assert.AreEqual(new PublishDispatchResult(0, RoutedToAlternate: false), unsubscribed);
        Assert.AreEqual(1, harness.Transport.MulticastCount);
        Assert.IsEmpty(harness.DialogPool.Sent);
        Assert.AreEqual(1, harness.Endpoint.UnsubscribedPublishCount);
    }

    [TestMethod]
    public async Task Publish_FilteredBinding_UsesRoutingKeyOfEnvelope()
    {
        using var harness = new Harness(new SqlServerTransportOptions(), SubscriptionBinding.Create(Urn, "orders.*"));

        Assert.AreEqual(1, (await PublishAsync("orders.eu")).SubscriberCount);
        Assert.AreEqual(0, (await PublishAsync("other")).SubscriberCount);

        Task<PublishDispatchResult> PublishAsync(string routingKey) =>
            harness.PublishAsync([Urn], Serializer.SerializeEnvelope(CreateEnvelope(routingKey)), TestContext.CancellationToken);
    }

    [TestMethod]
    public async Task Publish_NoMatch_SendsEnrichedEnvelopeToGlobalAlternate()
    {
        const string alternate = "unroutable-metric-test";
        long measured = 0;
        using var listener = new MeterListener
        {
            InstrumentPublished = static (instrument, l) =>
            {
                if (instrument.Name == "servicebroker.publish.alternate_routed")
                {
                    l.EnableMeasurementEvents(instrument);
                }
            },
        };
        listener.SetMeasurementEventCallback<long>((_, value, tags, _) =>
        {
            foreach (KeyValuePair<string, object?> tag in tags)
            {
                if (tag.Key == ServiceBrokerDiagnostics.Tags.MessagingDestinationName && tag.Value is alternate)
                {
                    Interlocked.Add(ref measured, value);
                }
            }
        });
        listener.Start();
        using var harness = new Harness(new SqlServerTransportOptions { AlternateEndpoint = alternate }, SubscriptionBinding.Create(Urn, "orders.us"));
        MessageEnvelope envelope = EnvelopeRoutingKeyReconciler.ApplyRoutingKey(CreateEnvelope(null), "orders.apac");

        PublishDispatchResult result = await harness.PublishAsync([Urn], Serializer.SerializeEnvelope(envelope), TestContext.CancellationToken);

        Assert.AreEqual(new PublishDispatchResult(0, RoutedToAlternate: true, alternate), result);
        (string target, ReadOnlyMemory<byte> body) = harness.DialogPool.Sent.Single();
        Assert.AreEqual($"//servicebroker.net/services/{alternate}", target);
        MessageEnvelope sent = Serializer.DeserializeEnvelope(body);
        Assert.AreEqual(target, sent.DestinationService);
        Assert.AreEqual(ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers, sent.Headers[ServiceBrokerHeaders.AlternateReason]);
        Assert.AreEqual(alternate, sent.Headers[ServiceBrokerHeaders.AlternateEndpoint]);
        Assert.AreEqual("1", sent.Headers[ServiceBrokerHeaders.AlternateHops]);
        Assert.AreEqual("orders.apac", sent.RoutingKey);
        Assert.AreEqual("orders.apac", sent.Headers[ServiceBrokerHeaders.RoutingKey]);
        Assert.AreEqual(envelope.MessageId, sent.MessageId);
        Assert.AreEqual(1, Interlocked.Read(ref measured));
        Assert.AreEqual(0, harness.Endpoint.UnsubscribedPublishCount);
        Assert.AreEqual((ServiceBrokerLogEventIds.PublishRoutedToAlternate, LogLevel.Information), harness.Logger.Entries.Single());
    }

    [TestMethod]
    public async Task Publish_NoMatch_PrefersPerTypeAlternateInMessageTypeOrder()
    {
        var options = new SqlServerTransportOptions { AlternateEndpoint = "global" };
        options.AlternateEndpointsByMessageType[BaseUrn] = "base-alternate";
        options.AlternateEndpointsByMessageType[Urn] = "concrete-alternate";
        using var harness = new Harness(options);
        ReadOnlyMemory<byte> bytes = Serializer.SerializeEnvelope(CreateEnvelope(null));

        Assert.AreEqual("concrete-alternate", (await harness.PublishAsync([Urn, BaseUrn], bytes, TestContext.CancellationToken)).AlternateEndpoint);
        Assert.AreEqual("base-alternate", (await harness.PublishAsync(["urn:message:orders:other:v1", BaseUrn], bytes, TestContext.CancellationToken)).AlternateEndpoint);
        Assert.AreEqual("global", (await harness.PublishAsync(["urn:message:orders:other:v1"], bytes, TestContext.CancellationToken)).AlternateEndpoint);
        Assert.IsNull(Serializer.DeserializeEnvelope(harness.DialogPool.Sent[0].Body).RoutingKey);
    }

    [TestMethod]
    public async Task Publish_AlreadyAlternateRouted_IsNotRoutedAgain()
    {
        using var harness = new Harness(new SqlServerTransportOptions { AlternateEndpoint = "unroutable" });
        MessageEnvelope envelope = CreateEnvelope(null) with
        {
            Headers = new Dictionary<string, string> { ["SB-Alternate-Reason"] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers },
        };

        PublishDispatchResult result = await harness.PublishAsync([Urn], Serializer.SerializeEnvelope(envelope), TestContext.CancellationToken);

        Assert.AreEqual(new PublishDispatchResult(0, RoutedToAlternate: false), result);
        Assert.IsEmpty(harness.DialogPool.Sent);
        Assert.AreEqual(1, harness.Endpoint.UnsubscribedPublishCount);
        Assert.Contains((ServiceBrokerLogEventIds.AlternateRoutingLoopPrevented, LogLevel.Warning), harness.Logger.Entries);
    }

    [TestMethod]
    public async Task Publish_AlternateHopCounter_AdvancesUpToLimitThenStopsAndFailsClosedOnCorrupt()
    {
        using var harness = new Harness(new SqlServerTransportOptions { AlternateEndpoint = "unroutable", MaxAlternateRoutingHops = 3 });

        // Hop 0 -> 1, Hop 1 -> 2, Hop 2 -> 3 allowed; Hop 3 blocked.
        for (int expected = 1; expected <= 3; expected++)
        {
            var headers = expected == 1
                ? new Dictionary<string, string>()
                : new Dictionary<string, string>
                {
                    [ServiceBrokerHeaders.AlternateReason] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers,
                    [ServiceBrokerHeaders.AlternateHops] = (expected - 1).ToString(System.Globalization.CultureInfo.InvariantCulture),
                };

            PublishDispatchResult ok = await harness.PublishAsync([Urn], Serializer.SerializeEnvelope(CreateEnvelope(null) with { Headers = headers }), TestContext.CancellationToken);
            Assert.IsTrue(ok.RoutedToAlternate);
            MessageEnvelope sent = Serializer.DeserializeEnvelope(harness.DialogPool.Sent[^1].Body);
            Assert.AreEqual(expected.ToString(System.Globalization.CultureInfo.InvariantCulture), sent.Headers[ServiceBrokerHeaders.AlternateHops]);
            Assert.AreEqual(ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers, sent.Headers[ServiceBrokerHeaders.AlternateReason]);
        }

        // Hop 3 -> blocked
        PublishDispatchResult blocked = await harness.PublishAsync(
            [Urn],
            Serializer.SerializeEnvelope(CreateEnvelope(null) with
            {
                Headers = new Dictionary<string, string> { [ServiceBrokerHeaders.AlternateHops] = "3" },
            }),
            TestContext.CancellationToken);
        Assert.IsFalse(blocked.RoutedToAlternate);
        Assert.HasCount(3, harness.DialogPool.Sent);
        Assert.Contains((ServiceBrokerLogEventIds.AlternateRoutingLoopPrevented, LogLevel.Warning), harness.Logger.Entries);

        // Corrupt / negative hop value fails closed.
        foreach (string badHop in new[] { "not-a-number", "-1" })
        {
            PublishDispatchResult corrupt = await harness.PublishAsync(
                [Urn],
                Serializer.SerializeEnvelope(CreateEnvelope(null) with
                {
                    Headers = new Dictionary<string, string> { [ServiceBrokerHeaders.AlternateHops] = badHop },
                }),
                TestContext.CancellationToken);
            Assert.IsFalse(corrupt.RoutedToAlternate);
        }

        Assert.HasCount(3, harness.DialogPool.Sent);
    }

    [TestMethod]
    public async Task Publish_AlternateThreeHeaders_Enforces64HeaderBoundary()
    {
        var headers61 = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        for (int i = 1; i <= 61; i++)
        {
            headers61[$"x-h{i}"] = "v";
        }

        using var harness = new Harness(new SqlServerTransportOptions { AlternateEndpoint = "unroutable" });
        PublishDispatchResult ok = await harness.PublishAsync(
            [Urn],
            Serializer.SerializeEnvelope(CreateEnvelope(null) with { Headers = headers61 }),
            TestContext.CancellationToken);
        Assert.IsTrue(ok.RoutedToAlternate);
        Assert.HasCount(64, Serializer.DeserializeEnvelope(harness.DialogPool.Sent.Single().Body).Headers);

        var headers62 = new Dictionary<string, string>(headers61, StringComparer.OrdinalIgnoreCase) { ["x-h62"] = "v" };
        await Assert.ThrowsExactlyAsync<MessageSerializationException>(() =>
            harness.PublishAsync(
                [Urn],
                Serializer.SerializeEnvelope(CreateEnvelope(null) with { Headers = headers62 }),
                TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task Publish_AlternateEnvelopeExceedsLimit_Throws()
    {
        ReadOnlyMemory<byte> bytes = Serializer.SerializeEnvelope(CreateEnvelope(null));
        using var harness = new Harness(
            new SqlServerTransportOptions { AlternateEndpoint = "unroutable" }, new SystemTextJsonMessageSerializer(maxMessageSizeBytes: bytes.Length), []);

        await Assert.ThrowsExactlyAsync<MessageTooLargeException>(() => harness.PublishAsync([Urn], bytes, TestContext.CancellationToken));
        Assert.IsEmpty(harness.DialogPool.Sent);
    }

    [TestMethod]
    [DataRow(true, DisplayName = "Too large")]
    [DataRow(false, DisplayName = "Too many headers")]
    public async Task Publish_AlternateFaultExceedsLimit_IsCountedAsUnsubscribedWithoutThrowing(bool sizeLimit)
    {
        MessageEnvelope fault = CreateFaultEnvelope();
        ReadOnlyMemory<byte> bytes = Serializer.SerializeEnvelope(fault);
        SystemTextJsonMessageSerializer limited = sizeLimit
            ? new SystemTextJsonMessageSerializer(maxMessageSizeBytes: bytes.Length)
            : new SystemTextJsonMessageSerializer(maxHeaderCount: fault.Headers.Count);
        using var harness = new Harness(new SqlServerTransportOptions { AlternateEndpoint = "unroutable" }, limited, []);

        PublishDispatchResult result = await harness.PublishAsync([.. fault.MessageTypes], bytes, TestContext.CancellationToken);

        Assert.AreEqual(new PublishDispatchResult(0, RoutedToAlternate: false), result);
        Assert.IsEmpty(harness.DialogPool.Sent);
        Assert.AreEqual(1, harness.Endpoint.UnsubscribedPublishCount);
        Assert.Contains((ServiceBrokerLogEventIds.FaultNotRoutedToAlternate, LogLevel.Warning), harness.Logger.Entries);
    }

    [TestMethod]
    public async Task Publish_AlternateSendOfFaultFails_IsNotSwallowed()
    {
        MessageEnvelope fault = CreateFaultEnvelope();
        using var harness = new Harness(new SqlServerTransportOptions { AlternateEndpoint = "unroutable" });
        harness.DialogPool.SendFailure = new InvalidOperationException("send failed");

        await Assert.ThrowsExactlyAsync<InvalidOperationException>(
            () => harness.PublishAsync([.. fault.MessageTypes], Serializer.SerializeEnvelope(fault), TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task Publish_AlternateEndpointMissingForFault_IsSkippedAndLogsEvent1016Once()
    {
        MessageEnvelope fault = CreateFaultEnvelope();
        using var harness = new Harness(new SqlServerTransportOptions { AlternateEndpoint = "unroutable" });
        harness.DialogPool.SendFailure = new EndpointNotFoundException("unroutable");

        PublishDispatchResult result = await harness.PublishAsync(
            [.. fault.MessageTypes],
            Serializer.SerializeEnvelope(fault),
            TestContext.CancellationToken);

        Assert.AreEqual(new PublishDispatchResult(0, RoutedToAlternate: false), result);
        Assert.AreEqual(1, harness.Endpoint.UnsubscribedPublishCount);
        Assert.AreEqual(1, harness.Logger.Entries.Count(static e => e.EventId == ServiceBrokerLogEventIds.FaultNotRoutedToAlternate));
        Assert.AreEqual(0, harness.Logger.Entries.Count(static e => e.EventId == ServiceBrokerLogEventIds.PublishRoutedToAlternate));
    }

    private static MessageEnvelope CreateFaultEnvelope()
    {
        string faultUrn = DefaultMessageTypeNameFormatter.FormatFaultUrn(Urn);
        return CreateEnvelope(null) with
        {
            MessageType = faultUrn,
            MessageTypes = [faultUrn, Fault.MessageTypeUrn],
            Headers = new Dictionary<string, string> { [ServiceBrokerHeaders.MessageKind] = ServiceBrokerHeaders.MessageKinds.Fault },
        };
    }

    private static MessageEnvelope CreateEnvelope(string? routingKey) => new()
    {
        MessageId = Guid.CreateVersion7(),
        MessageType = Urn,
        MessageTypes = [Urn, BaseUrn],
        SentAt = DateTimeOffset.UnixEpoch,
        SourceService = "unit",
        RoutingKey = routingKey,
        Headers = new Dictionary<string, string>(),
        Payload = JsonSerializer.SerializeToElement(new { id = 1 }),
    };

    private sealed class Harness : IDisposable
    {
        private readonly TopologyModel _model;
        private readonly SubscriptionRegistry _registry;

        public Harness(SqlServerTransportOptions options, params SubscriptionBinding[] bindings)
            : this(options, serializer: null, bindings)
        {
        }

        public Harness(SqlServerTransportOptions options, IMessageSerializer? serializer, SubscriptionBinding[] bindings)
        {
            IOptions<SqlServerTransportOptions> wrapped = Options.Create(options);
            _model = TopologyModel.Build(options.ToTopologyOptions());
            _registry = new SubscriptionRegistry(new FixedSubscriptionStore(bindings), wrapped);
            Endpoint = new MulticastPublishEndpoint(new HealthyDialogPoolStore(), Transport, _registry, DialogPool, wrapped, serializer ?? Serializer, Logger);
        }

        public MulticastPublishEndpoint Endpoint { get; }

        public RecordingTransport Transport { get; } = new();

        public RecordingDialogPool DialogPool { get; } = new();

        public RecordingLogger Logger { get; } = new();

        public Task<PublishDispatchResult> PublishAsync(
            string[] messageTypes, ReadOnlyMemory<byte> bytes, CancellationToken cancellationToken) =>
            Endpoint.PublishOnTransactionAsync(
                _model, new NoOpTransaction(), messageTypes, bytes, cancellationToken: cancellationToken);

        public void Dispose() => _registry.Dispose();
    }

    private sealed class FixedSubscriptionStore(SubscriptionBinding[] bindings) : ISubscriptionStore
    {
        public Task<IReadOnlyList<ReplacedBindingCount>> UpsertSubscriptionBindingsAsync(string schemaName, string endpointName, string subscriberService, IReadOnlyList<SubscriptionBinding> bindings, DateTime nowUtc, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<IReadOnlyList<SubscriptionDto>> ListSubscriptionsAsync(string schemaName, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<bool> DeleteSubscriptionAsync(string schemaName, string messageType, string subscriberService, string? bindingKey = null, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<int> DeleteSubscriptionsForServiceAsync(string schemaName, string subscriberService, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<IReadOnlyList<SubscriptionIndexEntry>> LoadSubscriptionIndexAsync(string schemaName, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<SubscriptionIndexEntry>>(
            [
                .. bindings.Select(static b => new SubscriptionIndexEntry(
                    b.MessageTypeUrn, "//servicebroker.net/services/subscriber", b.BindingKey, b.RoutingKeyPattern, b.HeaderFilters, b.HeaderMatchMode)),
            ]);
        public Task<IReadOnlyList<SubscriptionIndexEntry>> LoadSubscriptionIndexOnTransactionAsync(IBrokerTransactionContext transaction, string schemaName, CancellationToken cancellationToken = default) =>
            LoadSubscriptionIndexAsync(schemaName, cancellationToken);
    }

    private sealed class RecordingDialogPool : IDialogPool
    {
        public List<(string Target, ReadOnlyMemory<byte> Body)> Sent { get; } = [];
        public Exception? SendFailure { get; set; }
        public long RotationCount => 0;
        public long NewBrokerRecoveryCount => 0;
        public Task CaptureServiceBrokerGuidAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public int SelectSlot(string? partitionKey, string? targetServiceOrEndpoint = null) => 0;
        public Task<CachedDialogSlot> AcquireSlotAsync(ITopologyModel model, string targetServiceUri, int slotIndex, string? contractUri = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(new CachedDialogSlot(Guid.CreateVersion7(), DateTimeOffset.UnixEpoch, DateTimeOffset.MaxValue, 0));
        public Task<CachedDialogSlot> RecoverBrokenSlotAsync(ITopologyModel model, string targetServiceUri, int slotIndex, Guid failedHandle, string? contractUri = null, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task SendWithRecoveryAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, string messageTypeUri, ReadOnlyMemory<byte> messageBody, string? contractUri = null, CancellationToken cancellationToken = default)
        {
            if (SendFailure is not null)
            {
                throw SendFailure;
            }

            Sent.Add((targetServiceUri, messageBody));
            return Task.CompletedTask;
        }
        public Task InvalidateHandleAsync(string schemaName, Guid conversationHandle, IBrokerTransactionContext? transaction = null, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<int> RetireTargetServiceAsync(string schemaName, string targetServiceUri, CancellationToken cancellationToken = default) => Task.FromResult(0);
        public Task<int> PurgeCrossDatabaseDialogsAsync(ITopologyModel model, CancellationToken cancellationToken = default) => Task.FromResult(0);
        public Task<CachedDialogSlot> AcquireSlotForTransactionAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, string? contractUri = null, CancellationToken cancellationToken = default) => AcquireSlotAsync(model, targetServiceUri, slotIndex, contractUri, cancellationToken);
        public Task<CachedDialogSlot> RecoverBrokenSlotForTransactionAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, Guid failedHandle, string? contractUri = null, CancellationToken cancellationToken = default) => RecoverBrokenSlotAsync(model, targetServiceUri, slotIndex, failedHandle, contractUri, cancellationToken);
    }

    private sealed class RecordingTransport : IServiceBrokerTransport
    {
        public int MulticastCount { get; private set; }
        public Task<Guid> BeginDialogAsync(IBrokerTransactionContext transaction, string fromServiceUri, string toServiceUri, string contractUri, bool enableEncryption = false, int? lifetimeSeconds = null, string? brokerInstanceSpecifier = null, Guid? relatedConversationGroupId = null, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task BeginConversationTimerAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int timeoutSeconds, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task SendAsync(IBrokerTransactionContext transaction, Guid conversationHandle, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task SendMulticastAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default)
        {
            MulticastCount++;
            return Task.CompletedTask;
        }
        public Task EndConversationAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int? errorCode = null, string? errorDescription = null, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(IBrokerTransactionContext transaction, string schemaName, string queueName, int batchSize, int waitTimeoutMs, CancellationToken cancellationToken = default) => throw new NotSupportedException();
    }

    private sealed class NoOpTransaction : IBrokerTransactionContext
    {
        public Task CommitAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task RollbackAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task SafeRollbackAsync() => Task.CompletedTask;
        public Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.FromResult(true);
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class RecordingLogger : ILogger<MulticastPublishEndpoint>
    {
        public ConcurrentQueue<(int EventId, LogLevel Level)> Entries { get; } = new();
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            Entries.Enqueue((eventId.Id, logLevel));
    }

    private sealed class HealthyDialogPoolStore : IDialogPoolStore
    {
        public Task DeleteByConversationHandleAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<PersistedDialogSlot?> TryReadActiveSlotForUpdateAsync(IBrokerTransactionContext transaction, string schemaName, string initiatorService, string targetService, int slotIndex, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<bool> TryInsertSlotAsync(IBrokerTransactionContext transaction, string schemaName, string initiatorService, string targetService, int slotIndex, Guid conversationHandle, DateTime createdAtUtc, DateTime expiresAtUtc, int messageCount, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task UpsertSlotAsync(IBrokerTransactionContext transaction, string schemaName, string initiatorService, string targetService, int slotIndex, Guid conversationHandle, DateTime createdAtUtc, DateTime expiresAtUtc, int messageCount, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task DeleteByInitiatorAsync(string schemaName, string initiatorService, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task DeleteSlotIfHandleMatchesAsync(string schemaName, string initiatorService, string targetService, int slotIndex, Guid conversationHandle, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<IReadOnlyList<Guid>> DeleteByTargetAndReturnHandlesAsync(string schemaName, string targetService, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<Guid> GetServiceBrokerGuidAsync(CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public Task<IReadOnlySet<Guid>> GetHealthyConversationHandlesAsync(IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlySet<Guid>>(conversationHandles.ToHashSet());
        public Task<IReadOnlyList<Guid>> DeleteCrossDatabaseDialogsAndReturnHandlesAsync(IBrokerTransactionContext transaction, string schemaName, IReadOnlySet<string> excludedRemoteTargetServices, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<Guid>>([]);
        public Task<IReadOnlySet<string>> GetExistingServiceUrisAsync(IBrokerTransactionContext transaction, IReadOnlyList<string> serviceUris, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlySet<string>>(new HashSet<string>(serviceUris, StringComparer.OrdinalIgnoreCase));
    }
}
