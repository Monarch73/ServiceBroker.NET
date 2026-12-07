using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Verifies <c>UT-02</c>, <c>FR-001</c>, and <c>FR-002</c>: CLR-independent URN logical message types,
/// <see cref="MessageTypeAttribute"/> overrides, duplicate detection, and polymorphic hierarchies.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class MessageTypeRegistryTests
{
    [TestMethod]
    public void PlainRecordResolvesToDeterministicKebabCaseUrnWithZeroClrNames()
    {
        var registry = new MessageTypeRegistry();

        RegisteredMessageType reg = registry.Register<PlainOrderSubmitted>();

        Assert.AreEqual("urn:message:servicebroker.net.tests.unit:plain-order-submitted:v1", reg.PrimaryUrn);
        Assert.AreEqual(1, reg.SchemaVersion);
        Assert.AreEqual(1, reg.MessageTypes.Count);
        Assert.IsFalse(reg.PrimaryUrn.Contains("Version=", StringComparison.OrdinalIgnoreCase));
        Assert.IsFalse(reg.PrimaryUrn.Contains("ServiceBroker.Net.Tests,", StringComparison.OrdinalIgnoreCase));
        Assert.IsTrue(registry.TryGetClrType(reg.PrimaryUrn, out Type? resolved));
        Assert.AreEqual(typeof(PlainOrderSubmitted), resolved);
    }

    [TestMethod]
    public void ExplicitMessageTypeAttributeOverridesDefaultConventionAndVersion()
    {
        var registry = new MessageTypeRegistry();

        RegisteredMessageType direct = registry.Register<ExplicitUrnMessage>();
        RegisteredMessageType segmented = registry.Register<SegmentedUrnMessageV2>();

        Assert.AreEqual("urn:message:orders:order-created:v1", direct.PrimaryUrn);
        Assert.AreEqual(1, direct.SchemaVersion);

        Assert.AreEqual("urn:message:billing:invoice-issued:v2", segmented.PrimaryUrn);
        Assert.AreEqual(2, segmented.SchemaVersion);
        Assert.AreEqual("urn:message:billing:invoice-issued:v2", registry.GetMessageTypeUrn<SegmentedUrnMessageV2>());
    }

    [TestMethod]
    public void DuplicateUrnMappingThrowsDuplicateMessageTypeException()
    {
        var registry = new MessageTypeRegistry();
        registry.Register<DuplicateContractA>();

        DuplicateMessageTypeException ex = Assert.ThrowsExactly<DuplicateMessageTypeException>(
            () => registry.Register<DuplicateContractB>());

        Assert.AreEqual("urn:message:dup:same:v1", ex.MessageTypeUrn);
        Assert.AreEqual(typeof(DuplicateContractA), ex.FirstType);
        Assert.AreEqual(typeof(DuplicateContractB), ex.SecondType);
    }

    [TestMethod]
    public void UnannotatedGenericTypeIsRejectedWhileAnnotatedClosedGenericSubclassSucceeds()
    {
        var registry = new MessageTypeRegistry();

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => registry.Register<UnannotatedGenericEnvelope<string>>());

        RegisteredMessageType annotated = registry.Register<AnnotatedClosedGenericMessage>();
        Assert.AreEqual("urn:message:custom:string-box:v1", annotated.PrimaryUrn);
    }

    [TestMethod]
    public void PolymorphicHierarchyIncludesOptedInBaseAndInterfaceUrnsOnly()
    {
        var registry = new MessageTypeRegistry();

        RegisteredMessageType reg = registry.Register<GoldOrderPlaced>();

        Assert.AreEqual("urn:message:orders:gold-order-placed:v1", reg.PrimaryUrn);
        Assert.AreEqual(3, reg.MessageTypes.Count);
        Assert.AreEqual("urn:message:orders:gold-order-placed:v1", reg.MessageTypes[0]);
        Assert.IsTrue(reg.MessageTypes.Contains("urn:message:orders:order-event-base:v1"));
        Assert.IsTrue(reg.MessageTypes.Contains("urn:message:orders:order-event:v1"));
        Assert.IsFalse(reg.MessageTypes.Any(static t => t.Contains("equatable", StringComparison.OrdinalIgnoreCase)));
    }

    [TestMethod]
    [DataRow(null)]
    [DataRow("")]
    [DataRow("MyApp.Orders.OrderSubmitted, MyApp.Contracts, Version=1.0.0.0, Culture=neutral, PublicKeyToken=null")]
    [DataRow("urn:message:orders:bad`1:v1")]
    [DataRow("not-a-urn")]
    [DataRow("urn:message:Orders:UpperCase:v1")]
    public void ValidateUrnRejectsClrNamesAndMalformedUrns(string? candidate)
    {
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => DefaultMessageTypeNameFormatter.ValidateUrn(candidate, requireCanonicalMessageFormat: true));
    }

    [TestMethod]
    public void KebabCaseEndpointNameFormatterStripsConsumerSuffixAndFormatsKebabCase()
    {
        var formatter = new KebabCaseEndpointNameFormatter();

        Assert.AreEqual("order-submitted", formatter.FormatEndpointName(typeof(OrderSubmittedConsumer)));
        Assert.AreEqual("http-api-handler", formatter.FormatEndpointName(typeof(HttpApiHandler)));
    }

    private sealed record PlainOrderSubmitted(string OrderId, decimal TotalAmount);

    [MessageType("urn:message:orders:order-created:v1")]
    private sealed record ExplicitUrnMessage(string OrderId);

    [MessageType("billing", "invoice-issued", Version = 2)]
    private sealed record SegmentedUrnMessageV2(string InvoiceId);

    [MessageType("urn:message:dup:same:v1")]
    private sealed record DuplicateContractA(string Id);

    [MessageType("urn:message:dup:same:v1")]
    private sealed record DuplicateContractB(string Id);

    private class UnannotatedGenericEnvelope<T>(T value)
    {
        public T Value { get; } = value;
    }

    [MessageType("urn:message:custom:string-box:v1")]
    private sealed class AnnotatedClosedGenericMessage(string value) : UnannotatedGenericEnvelope<string>(value);

    [MessageType("urn:message:orders:order-event:v1")]
    private interface IOrderEvent
    {
        string OrderId { get; }
    }

    [MessageType("urn:message:orders:order-event-base:v1")]
    private abstract record OrderEventBase(string OrderId) : IOrderEvent;

    [MessageType("urn:message:orders:gold-order-placed:v1")]
    private sealed record GoldOrderPlaced(string OrderId, string Tier) : OrderEventBase(OrderId);

    private sealed class OrderSubmittedConsumer;

    private sealed class HttpApiHandler;
}
