extern alias ClientAsm;
extern alias ServiceAsm;

using System.Diagnostics.Metrics;
using System.Text.Json;
using Google.Protobuf;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Tests.Unit.Outbox;
using ClientProto = ClientAsm::ServiceBroker.Net.Protocol.V1;
using ServiceProto = ServiceAsm::ServiceBroker.Net.Protocol.V1;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Verifies the additive routing contracts: headers, trace tags, metric, management DTOs, the
/// <see cref="ConsumeContext"/> extension property, and the protobuf wire format.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class RoutingContractsTests
{
    private static readonly string[] BoundedAlternateRoutedTags = ["messaging.destination.name", "servicebroker.message_type"];

    [TestMethod]
    public void HeadersAndTraceTags_ExposeCanonicalValues()
    {
        Assert.AreEqual("sb-alternate-reason", ServiceBrokerHeaders.AlternateReason);
        Assert.AreEqual("sb-alternate-endpoint", ServiceBrokerHeaders.AlternateEndpoint);
        Assert.AreEqual("no-matching-subscribers", ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers);
        Assert.AreEqual("servicebroker.routing_key", ServiceBrokerDiagnostics.Tags.ServiceBrokerRoutingKey);
        Assert.AreEqual("servicebroker.alternate_endpoint", ServiceBrokerDiagnostics.Tags.ServiceBrokerAlternateEndpoint);
    }

    [TestMethod]
    public void RecordPublishAlternateRouted_EmitsCounterWithBoundedTagsOnly()
    {
        string endpoint = $"alternate-{Guid.NewGuid():N}";
        var recorded = new List<(string? Unit, long Value, Dictionary<string, object?> Tags)>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = static (instrument, meterListener) =>
        {
            if (instrument.Meter.Name == ServiceBrokerMetrics.MeterName
                && instrument.Name == "servicebroker.publish.alternate_routed")
            {
                meterListener.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
        {
            var tagMap = new Dictionary<string, object?>(tags.ToArray());
            if (Equals(tagMap.GetValueOrDefault("messaging.destination.name"), endpoint))
            {
                recorded.Add((instrument.Unit, value, tagMap));
            }
        });
        listener.Start();

        ServiceBrokerMetrics.RecordPublishAlternateRouted(endpoint, "urn:message:orders:order-created:v1");

        Assert.HasCount(1, recorded);
        Assert.AreEqual("{message}", recorded[0].Unit);
        Assert.AreEqual(1L, recorded[0].Value);
        CollectionAssert.AreEquivalent(BoundedAlternateRoutedTags, recorded[0].Tags.Keys);
        Assert.AreEqual("urn:message:orders:order-created:v1", recorded[0].Tags["servicebroker.message_type"]);
    }

    [TestMethod]
    [DataRow(null, null)]
    [DataRow("", null)]
    [DataRow(" ", null)]
    [DataRow("orders.eu", "orders.eu")]
    public void ConsumeContextRoutingKey_ReadsHeader(string? headerValue, string? expected)
    {
        var context = new StubConsumeContext(Guid.CreateVersion7(), "orders");
        if (headerValue is not null)
        {
            ((Dictionary<string, string>)context.Headers)[ServiceBrokerHeaders.RoutingKey] = headerValue;
        }

        Assert.AreEqual(expected, context.RoutingKey);
    }

    [TestMethod]
    public void ConsumeContextRoutingKey_NullContext_ThrowsArgumentNullException()
    {
        ConsumeContext context = null!;
        Assert.ThrowsExactly<ArgumentNullException>(() => _ = context.RoutingKey);
    }

    [TestMethod]
    public void ConsumeContextRoutingKey_CaseSensitiveHeadersDictionary_MatchesCaseInsensitively()
    {
        var context = new StubConsumeContext(
            Guid.CreateVersion7(),
            "orders",
            new Dictionary<string, string>(StringComparer.Ordinal) { ["SB-Routing-Key"] = "orders.eu" });

        Assert.AreEqual("orders.eu", context.RoutingKey);
    }

    [TestMethod]
    public void ManagementDtos_LegacyJson_UsesUnfilteredDefaults()
    {
        SubscriptionDto subscription = Deserialize<SubscriptionDto>(
            """{"messageType":"urn:a","subscriberService":"svc","endpointName":"ep","registeredAtUtc":"2026-01-01T00:00:00Z","lastSeenAtUtc":"2026-01-01T00:00:00Z"}""");
        DeleteSubscriptionRequest delete = Deserialize<DeleteSubscriptionRequest>(
            """{"messageType":"urn:a","subscriberService":"svc"}""");

        Assert.AreEqual(string.Empty, subscription.BindingKey);
        Assert.IsNull(subscription.RoutingKeyPattern);
        Assert.IsNull(subscription.HeaderFilters);
        Assert.IsTrue(subscription.MatchAllHeaders);
        Assert.IsNull(delete.BindingKey);
        Assert.IsNull(new RecurringScheduleOptions().RoutingKey);
    }

    [TestMethod]
    [DataRow(typeof(PipelineOverviewDto), "AlternateEndpoint")]
    [DataRow(typeof(CreateManualRecurringScheduleRequest), "RoutingKey")]
    [DataRow(typeof(UpdateManualRecurringScheduleRequest), "RoutingKey")]
    [DataRow(typeof(RecurringScheduleDto), "RoutingKey")]
    public void ManagementDtos_AppendTrailingOptionalParameter(Type dtoType, string parameterName)
    {
        System.Reflection.ParameterInfo last = dtoType.GetConstructors().Single().GetParameters()[^1];

        Assert.AreEqual(parameterName, last.Name);
        Assert.IsTrue(last.HasDefaultValue);
        Assert.IsNull(last.DefaultValue);
    }

    [TestMethod]
    public void Proto_NewFields_UseSpecifiedNumbersAndRoundTripBetweenClientAndService()
    {
        Assert.AreEqual(5, ClientProto.OutgoingMessage.RoutingKeyFieldNumber);
        Assert.AreEqual(13, ClientProto.RegisterEndpointRequest.SubscriptionBindingsFieldNumber);
        Assert.AreEqual(3, ClientProto.PublishResponse.RoutedToAlternateFieldNumber);
        Assert.AreEqual(0, (int)ClientProto.HeaderMatchModeProto.Unspecified);
        Assert.AreEqual(1, (int)ClientProto.HeaderMatchModeProto.All);
        Assert.AreEqual(2, (int)ClientProto.HeaderMatchModeProto.Any);

        var request = new ClientProto.RegisterEndpointRequest { EndpointName = "orders", EnableDeadLetterQueue = true };
        request.SubscriptionBindings.Add(new ClientProto.SubscriptionBindingProto
        {
            MessageType = "urn:a",
            RoutingKeyPattern = "orders.#",
            HeaderFilters = { ["region"] = "EU" },
            HeaderMatchMode = ClientProto.HeaderMatchModeProto.Any,
        });

        ServiceProto.RegisterEndpointRequest received = ServiceProto.RegisterEndpointRequest.Parser.ParseFrom(request.ToByteArray());

        Assert.IsTrue(received.EnableDeadLetterQueue);
        Assert.HasCount(1, received.SubscriptionBindings);
        Assert.AreEqual("urn:a", received.SubscriptionBindings[0].MessageType);
        Assert.AreEqual("orders.#", received.SubscriptionBindings[0].RoutingKeyPattern);
        Assert.AreEqual("EU", received.SubscriptionBindings[0].HeaderFilters["region"]);
        Assert.AreEqual(ServiceProto.HeaderMatchModeProto.Any, received.SubscriptionBindings[0].HeaderMatchMode);
    }

    [TestMethod]
    public void Proto_LegacyPayloads_LeaveNewFieldsAtDefaults()
    {
        byte[] legacyRequest = new ClientProto.RegisterEndpointRequest { EndpointName = "orders" }.ToByteArray();
        byte[] legacyMessage = new ClientProto.OutgoingMessage { EndpointName = "orders" }.ToByteArray();

        Assert.IsEmpty(ServiceProto.RegisterEndpointRequest.Parser.ParseFrom(legacyRequest).SubscriptionBindings);
        Assert.AreEqual(string.Empty, ServiceProto.OutgoingMessage.Parser.ParseFrom(legacyMessage).RoutingKey);
        Assert.IsFalse(new ServiceProto.PublishResponse { SubscriberCount = 1 }.RoutedToAlternate);
    }

    private static T Deserialize<T>(string json) =>
        JsonSerializer.Deserialize<T>(json, JsonSerializerOptions.Web)
        ?? throw new InvalidOperationException("The JSON literal must not be null.");
}
