extern alias ServiceAsm;

using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Grpc;
using ServiceProto = ServiceAsm::ServiceBroker.Net.Protocol.V1;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Verifies mapping of endpoint registration subscription bindings and legacy message types.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class SubscriptionBindingProtoMapperTests
{
    private const string Urn = "urn:message:orders:created:v1";

    [TestMethod]
    public void MapBindings_SubscriptionBindingsPresent_TakesPrecedenceOverLegacyList()
    {
        var request = new ServiceProto.RegisterEndpointRequest { EndpointName = "orders" };
        request.SubscribedMessageTypes.Add("urn:message:orders:legacy:v1");
        request.SubscriptionBindings.Add(new ServiceProto.SubscriptionBindingProto
        {
            MessageType = Urn,
            RoutingKeyPattern = "orders.eu.*",
            HeaderFilters = { ["region"] = "EU" },
            HeaderMatchMode = ServiceProto.HeaderMatchModeProto.Any,
        });

        IReadOnlyList<SubscriptionBinding> result = SubscriptionBindingProtoMapper.MapBindings(request);

        Assert.HasCount(1, result);
        Assert.AreEqual(Urn, result[0].MessageTypeUrn);
        Assert.AreEqual("orders.eu.*", result[0].RoutingKeyPattern);
        Assert.AreEqual("EU", result[0].HeaderFilters!["region"]);
        Assert.AreEqual(HeaderMatchMode.Any, result[0].HeaderMatchMode);
    }

    [TestMethod]
    public void MapBindings_OnlyLegacySubscribedMessageTypes_CreatesUnfilteredBindings()
    {
        var request = new ServiceProto.RegisterEndpointRequest { EndpointName = "orders" };
        request.SubscribedMessageTypes.Add(Urn);

        IReadOnlyList<SubscriptionBinding> result = SubscriptionBindingProtoMapper.MapBindings(request);

        Assert.HasCount(1, result);
        Assert.AreEqual(Urn, result[0].MessageTypeUrn);
        Assert.AreEqual(SubscriptionBindingKey.Unfiltered, result[0].BindingKey);
        Assert.IsFalse(result[0].IsFiltered);
    }

    [TestMethod]
    public void MapBindings_UnspecifiedHeaderMatchMode_DefaultsToAll()
    {
        var request = new ServiceProto.RegisterEndpointRequest { EndpointName = "orders" };
        request.SubscriptionBindings.Add(new ServiceProto.SubscriptionBindingProto
        {
            MessageType = Urn,
            HeaderFilters = { ["region"] = "EU" },
            HeaderMatchMode = ServiceProto.HeaderMatchModeProto.Unspecified,
        });

        IReadOnlyList<SubscriptionBinding> result = SubscriptionBindingProtoMapper.MapBindings(request);

        Assert.HasCount(1, result);
        Assert.AreEqual(HeaderMatchMode.All, result[0].HeaderMatchMode);
    }

    [TestMethod]
    public void MapBindings_InvalidHeaderMatchMode_ThrowsConfigurationException()
    {
        var request = new ServiceProto.RegisterEndpointRequest { EndpointName = "orders" };
        request.SubscriptionBindings.Add(new ServiceProto.SubscriptionBindingProto
        {
            MessageType = Urn,
            HeaderMatchMode = (ServiceProto.HeaderMatchModeProto)99,
        });

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => SubscriptionBindingProtoMapper.MapBindings(request));
    }

    [TestMethod]
    public void MapBindings_WhitespaceRoutingKeyPattern_ThrowsConfigurationException()
    {
        var request = new ServiceProto.RegisterEndpointRequest { EndpointName = "orders" };
        request.SubscriptionBindings.Add(new ServiceProto.SubscriptionBindingProto
        {
            MessageType = Urn,
            RoutingKeyPattern = "   ",
        });

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => SubscriptionBindingProtoMapper.MapBindings(request));
    }
}
