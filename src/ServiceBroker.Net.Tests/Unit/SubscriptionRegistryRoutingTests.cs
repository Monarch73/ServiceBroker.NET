using System.Text.Json;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Grpc;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Verifies topic and header routing, deduplication, and lazy envelope access of <see cref="SubscriptionRegistry"/>,
/// plus the containment of unusable stored rows.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class SubscriptionRegistryRoutingTests
{
    private const string Schema = "sb";
    private const string Urn = "urn:message:orders:created:v1";
    private const string BaseUrn = "urn:message:orders:event:v1";
    private const string ServiceA = "//servicebroker.net/services/a";
    private const string ServiceB = "//servicebroker.net/services/b";

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task ResolveSubscriberServicesAsync_OverlappingBindings_ReturnsEachMatchingServiceOnce()
    {
        using SubscriptionRegistry registry = CreateRegistry(out _);
        await registry.UpsertSubscriptionBindingsAsync(
            Schema,
            ServiceB,
            "b",
            [SubscriptionBinding.Create(Urn, "orders.eu.*"), SubscriptionBinding.Create(Urn, "orders.#"), SubscriptionBinding.Create(BaseUrn, "#")],
            TestContext.CancellationToken);
        await registry.UpsertSubscriptionBindingsAsync(
            Schema,
            ServiceA,
            "a",
            [SubscriptionBinding.Create(BaseUrn, headerFilters: [KeyValuePair.Create("region", "EU")])],
            TestContext.CancellationToken);
        string[] both = [ServiceA, ServiceB];
        string[] onlyB = [ServiceB];

        Assert.IsEmpty(await ResolveAsync(registry, [Urn], "Orders.eu.x", null));
        CollectionAssert.AreEqual(onlyB, (await ResolveAsync(registry, [Urn], "orders.eu.x", null)).ToArray());
        CollectionAssert.AreEqual(onlyB, (await ResolveAsync(registry, [Urn, BaseUrn], "orders.eu.x", null)).ToArray());
        CollectionAssert.AreEqual(
            both, (await ResolveAsync(registry, [Urn, BaseUrn], null, new Dictionary<string, string> { ["Region"] = "EU" })).ToArray());
    }

    [TestMethod]
    public async Task ResolveSubscriberServicesAsync_ReadsEnvelopeOnlyWhenFilteredBindingDecides()
    {
        using SubscriptionRegistry registry = CreateRegistry(out _);
        await registry.UpsertSubscriptionBindingsAsync(
            Schema, ServiceA, "a", [SubscriptionBinding.CreateUnfiltered(Urn)], TestContext.CancellationToken);
        await registry.UpsertSubscriptionBindingsAsync(
            Schema, ServiceA, "a", [SubscriptionBinding.Create(BaseUrn, "x")], TestContext.CancellationToken);
        int envelopeReads = 0;

        // Service A already matches through its unfiltered binding.
        Assert.HasCount(1, await ResolveCountingAsync([Urn, BaseUrn], "from.envelope"));
        Assert.AreEqual(0, envelopeReads);

        await registry.UpsertSubscriptionBindingsAsync(
            Schema,
            ServiceB,
            "b",
            [SubscriptionBinding.Create(Urn, "from.envelope"), SubscriptionBinding.Create(Urn, "other")],
            TestContext.CancellationToken);
        Assert.HasCount(2, await ResolveCountingAsync([Urn, BaseUrn], "from.envelope"));
        Assert.AreEqual(1, envelopeReads);
        Assert.HasCount(1, await ResolveCountingAsync([Urn], null));

        Task<IReadOnlyList<string>> ResolveCountingAsync(string[] messageTypes, string? routingKey) =>
            registry.ResolveSubscriberServicesAsync(
                Schema,
                messageTypes,
                () =>
                {
                    envelopeReads++;
                    return new MessageRoutingContext(routingKey, new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase));
                },
                TestContext.CancellationToken);
    }

    [TestMethod]
    public async Task UpsertSubscriptionBindingsAsync_EquivalentBindings_AreStoredOnceAndInvalidateCache()
    {
        using SubscriptionRegistry registry = CreateRegistry(out RecordingSubscriptionStore store);
        Assert.IsEmpty(await ResolveAsync(registry, [Urn]));

        await registry.UpsertSubscriptionBindingsAsync(
            Schema,
            ServiceA,
            "a",
            [SubscriptionBinding.Create(Urn, "#"), SubscriptionBinding.Create(Urn, "#.#", headerMatchMode: HeaderMatchMode.Any)],
            TestContext.CancellationToken);
        await registry.UpsertSubscriptionBindingsAsync(Schema, ServiceA, "a", [], TestContext.CancellationToken);

        Assert.AreEqual(1, store.UpsertCount);
        Assert.HasCount(1, store.Entries);
        Assert.HasCount(1, await ResolveAsync(registry, [Urn]));

        Assert.IsTrue(await registry.DeleteSubscriptionAsync(Schema, Urn, ServiceA, store.Entries[0].BindingKey, TestContext.CancellationToken));
        Assert.IsEmpty(await ResolveAsync(registry, [Urn]));
    }

    [TestMethod]
    public async Task SqlSubscriptionStore_OversizedKey_FailsBeforeOpeningTransaction()
    {
        var store = new SqlSubscriptionStore(new UnusedTransactionFactory());
        string urn = $"urn:message:{new string('u', 230)}";
        string service = $"//servicebroker.net/services/{new string('s', 180)}";

        ServiceBrokerConfigurationException exception = await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(
            () => store.UpsertSubscriptionBindingsAsync(
                Schema, "a", service, [SubscriptionBinding.Create(urn, "x")], DateTime.UnixEpoch, TestContext.CancellationToken));

        Assert.Contains("900 bytes", exception.Message);
        await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(
            () => store.DeleteSubscriptionAsync(Schema, Urn, ServiceA, new string('0', 65), TestContext.CancellationToken));
    }

    [TestMethod]
    [DataRow("abc", null, false, false, DisplayName = "Filter columns lost")]
    [DataRow("abc", null, true, false, DisplayName = "Corrupt filter JSON")]
    [DataRow("abc", "a..b", false, false, DisplayName = "Invalid pattern")]
    [DataRow("", "orders.*", false, false, DisplayName = "Binding key lost")]
    [DataRow("abc", null, false, true, DisplayName = "Empty header filter dictionary")]
    public async Task ResolveSubscriberServicesAsync_CorruptRow_FailsOnlyItsMessageType(
        string bindingKey,
        string? pattern,
        bool hasCorruptionException,
        bool emptyFilters)
    {
        using SubscriptionRegistry registry = CreateRegistry(out RecordingSubscriptionStore store);
        IReadOnlyDictionary<string, string>? headerFilters = emptyFilters ? new Dictionary<string, string>() : null;
        Exception? corruptionException = hasCorruptionException ? new JsonException("Corrupt header JSON") : null;
        store.Entries.Add(new SubscriptionIndexEntry(Urn, ServiceB, SubscriptionBindingKey.Unfiltered, null, null, HeaderMatchMode.All));
        store.Entries.Add(new SubscriptionIndexEntry(Urn, ServiceA, bindingKey, pattern, headerFilters, HeaderMatchMode.All, corruptionException));
        store.Entries.Add(new SubscriptionIndexEntry(BaseUrn, ServiceB, SubscriptionBindingKey.Unfiltered, null, null, HeaderMatchMode.All));

        Assert.HasCount(1, await ResolveAsync(registry, [BaseUrn]));
        CorruptSubscriptionException exception = await Assert.ThrowsExactlyAsync<CorruptSubscriptionException>(() => ResolveAsync(registry, [BaseUrn, Urn]));

        Assert.Contains(ServiceA, exception.Message);
        Assert.Contains("not the cause", exception.Message);
        Assert.AreEqual(Grpc.Core.StatusCode.FailedPrecondition, BrokerGrpcService.MapToRpcException(exception)!.StatusCode);
        Assert.AreEqual(
            Grpc.Core.StatusCode.Unavailable,
            BrokerGrpcService.MapToRpcException(new BrokerUnavailableException("lock"))!.StatusCode);

        // Registering again replaces the damaged row and invalidates the cache.
        await registry.UpsertSubscriptionBindingsAsync(
            Schema, ServiceA, "a", [SubscriptionBinding.CreateUnfiltered(Urn)], TestContext.CancellationToken);
        Assert.HasCount(2, await ResolveAsync(registry, [Urn]));
    }

    [TestMethod]
    public void Build_CorruptRow_ReportsRowOnce()
    {
        var corruption = new JsonException("Malformed header filters");
        var corrupt = new SubscriptionIndexEntry(Urn, ServiceA, "abc", null, null, HeaderMatchMode.All, corruption);
        List<SubscriptionIndexEntry> reported = [];

        SubscriptionIndex.Build([corrupt], (entry, _) => reported.Add(entry));

        Assert.AreSame(corrupt, reported.Single());
    }

    private Task<IReadOnlyList<string>> ResolveAsync(
        SubscriptionRegistry registry,
        string[] messageTypes,
        string? routingKey = null,
        Dictionary<string, string>? headers = null) =>
        registry.ResolveSubscriberServicesAsync(
            Schema,
            messageTypes,
            () => new MessageRoutingContext(
                routingKey,
                new Dictionary<string, string>(headers ?? [], StringComparer.OrdinalIgnoreCase)),
            TestContext.CancellationToken);

    private static SubscriptionRegistry CreateRegistry(out RecordingSubscriptionStore store)
    {
        store = new RecordingSubscriptionStore();
        return new SubscriptionRegistry(store, Options.Create(new SqlServerTransportOptions()));
    }

    private sealed class RecordingSubscriptionStore : ISubscriptionStore
    {
        public List<SubscriptionIndexEntry> Entries { get; } = [];

        public int UpsertCount { get; private set; }

        public Task<IReadOnlyList<ReplacedBindingCount>> UpsertSubscriptionBindingsAsync(string schemaName, string endpointName, string subscriberService, IReadOnlyList<SubscriptionBinding> bindings, DateTime nowUtc, CancellationToken cancellationToken = default)
        {
            UpsertCount++;
            Entries.RemoveAll(e => e.SubscriberService == subscriberService && bindings.Any(b => b.MessageTypeUrn == e.MessageType));
            Entries.AddRange(bindings.Select(b => new SubscriptionIndexEntry(
                b.MessageTypeUrn, subscriberService, b.BindingKey, b.RoutingKeyPattern, b.HeaderFilters, b.HeaderMatchMode)));
            return Task.FromResult<IReadOnlyList<ReplacedBindingCount>>([]);
        }

        public Task<IReadOnlyList<SubscriptionDto>> ListSubscriptionsAsync(string schemaName, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<bool> DeleteSubscriptionAsync(string schemaName, string messageType, string subscriberService, string? bindingKey = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(Entries.RemoveAll(e => e.MessageType == messageType && e.SubscriberService == subscriberService && (bindingKey ?? e.BindingKey) == e.BindingKey) > 0);

        public Task<int> DeleteSubscriptionsForServiceAsync(string schemaName, string subscriberService, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<IReadOnlyList<SubscriptionIndexEntry>> LoadSubscriptionIndexAsync(string schemaName, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<SubscriptionIndexEntry>>([.. Entries]);

        public Task<IReadOnlyList<SubscriptionIndexEntry>> LoadSubscriptionIndexOnTransactionAsync(ServiceBroker.Net.Service.Transport.IBrokerTransactionContext transaction, string schemaName, CancellationToken cancellationToken = default) =>
            LoadSubscriptionIndexAsync(schemaName, cancellationToken);
    }

    private sealed class UnusedTransactionFactory : IBrokerTransactionFactory
    {
        public ValueTask<IBrokerConnectionSession> OpenSessionAsync(bool ensureXactAbortOff = false, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public ValueTask<IBrokerTransactionContext> BeginAutonomousTransactionAsync(CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task ExecuteAutonomousAsync(Func<IBrokerTransactionContext, CancellationToken, Task> action, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<TResult> ExecuteAutonomousAsync<TResult>(Func<IBrokerTransactionContext, CancellationToken, Task<TResult>> action, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
    }
}
