extern alias ClientAsm;

using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ClientProto = ClientAsm::ServiceBroker.Net.Protocol.V1;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests for client fluent subscription binding configuration, validation,
/// suppression of implicit catch-all bindings, and Protobuf mapping.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ClientSubscriptionBindingConfigTests
{
    private static readonly KeyValuePair<string, string>[] EuRegionHeader = [new("region", "eu")];
    private static readonly KeyValuePair<string, string>[] MultiHeaders =
    [
        new("region", "eu"),
        new("tier", "gold"),
    ];

    [TestMethod]
    public void BuildSnapshot_BindRoutingKey_SuppressesCatchAllForBoundMessageOnly()
    {
        var configurator = new ServiceBrokerClientConfigurator();
        configurator.UseBrokerService(static o => o.ServiceAddress = new Uri("https://localhost:5001"));
        configurator.ReceiveEndpoint("orders-eu", static ep =>
        {
            ep.ConfigureConsumer<MultiMessageConsumer>();
            ep.BindRoutingKey<OrderCreated>("orders.eu.*");
        });

        ClientConfigurationSnapshot snapshot = BuildSnapshot(configurator);
        ClientEndpointRegistration endpoint = snapshot.Endpoints[0];

        Assert.HasCount(2, endpoint.SubscriptionBindings);
        SubscriptionBinding orderBinding = endpoint.SubscriptionBindings.Single(static b => b.MessageTypeUrn.Contains("order-created", StringComparison.OrdinalIgnoreCase));
        SubscriptionBinding invoiceBinding = endpoint.SubscriptionBindings.Single(static b => b.MessageTypeUrn.Contains("invoice-issued", StringComparison.OrdinalIgnoreCase));

        Assert.IsTrue(orderBinding.IsFiltered);
        Assert.AreEqual("orders.eu.*", orderBinding.RoutingKeyPattern);
        Assert.IsFalse(invoiceBinding.IsFiltered);
        Assert.AreEqual(SubscriptionBindingKey.Unfiltered, invoiceBinding.BindingKey);
    }

    [TestMethod]
    public void BuildSnapshot_BindHeadersAllAndAny_AndCombinedBind_DeduplicatesIdenticalBindings()
    {
        var configurator = new ServiceBrokerClientConfigurator();
        configurator.UseBrokerService(static o => o.ServiceAddress = new Uri("https://localhost:5001"));
        configurator.ReceiveEndpoint("orders-filtered", static ep =>
        {
            ep.ConfigureConsumer<OrderCreatedConsumer>();
            ep.BindHeaders<OrderCreated>(MultiHeaders, HeaderMatchMode.All);
            ep.BindHeaders<OrderCreated>(MultiHeaders, HeaderMatchMode.Any);
            ep.Bind<OrderCreated>(static b => b
                .WithRoutingKey("orders.#.#")
                .WithHeader("region", "eu")
                .WithHeader("sb-source", ServiceBrokerHeaders.Sources.TSql)
                .WithHeaderMatchMode(HeaderMatchMode.All));
            // Duplicate of the first binding (different header casing) must deduplicate cleanly.
            ep.BindHeaders<OrderCreated>([new("TIER", "gold"), new("REGION", "eu")], HeaderMatchMode.All);
        });

        ClientConfigurationSnapshot snapshot = BuildSnapshot(configurator);
        IReadOnlyList<SubscriptionBinding> bindings = snapshot.Endpoints[0].SubscriptionBindings;

        Assert.HasCount(3, bindings);
        Assert.IsTrue(bindings.All(static b => b.IsFiltered));
        Assert.IsTrue(bindings.Any(static b => b.HeaderMatchMode == HeaderMatchMode.All && b.RoutingKeyPattern is null && b.HeaderFilters!.Count == 2));
        Assert.IsTrue(bindings.Any(static b => b.HeaderMatchMode == HeaderMatchMode.Any && b.RoutingKeyPattern is null && b.HeaderFilters!.Count == 2));
        Assert.IsTrue(bindings.Any(static b => b.RoutingKeyPattern == "orders.#" && b.HeaderFilters!.Count == 2 && b.HeaderMatchMode == HeaderMatchMode.All));
    }

    [TestMethod]
    public void BuildSnapshot_BindingUnconsumedMessageType_ThrowsConfigurationException()
    {
        var configurator = new ServiceBrokerClientConfigurator();
        configurator.UseBrokerService(static o => o.ServiceAddress = new Uri("https://localhost:5001"));
        configurator.ReceiveEndpoint("orders-invalid", static ep =>
        {
            ep.ConfigureConsumer<OrderCreatedConsumer>();
            ep.BindRoutingKey<InvoiceIssued>("invoices.*");
        });

        var ex = Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => BuildSnapshot(configurator));
        Assert.Contains("InvoiceIssued", ex.Message, StringComparison.Ordinal);
        Assert.Contains("orders-invalid", ex.Message, StringComparison.Ordinal);
    }

    [TestMethod]
    public void BuildSnapshot_ConsumerDefinitionAndTemporaryEndpoint_PreservesBindings()
    {
        var configurator = new ServiceBrokerClientConfigurator();
        configurator.UseBrokerService(static o =>
        {
            o.ServiceAddress = new Uri("https://localhost:5001");
            o.ClientInstanceId = "client-instance-1";
        });
        configurator.AddConsumer<OrderCreatedConsumer, OrderCreatedConsumerDefinition>();
        configurator.TemporaryEndpoint("live-feed", static ep =>
        {
            ep.ConfigureConsumer<InvoiceIssuedConsumer>();
            ep.BindRoutingKey<InvoiceIssued>("invoices.eu.#");
        });
        configurator.ConfigureEndpoints();

        ClientConfigurationSnapshot snapshot = BuildSnapshot(configurator);
        ClientEndpointRegistration durable = snapshot.Endpoints.Single(static e => e.EndpointName == "defined-orders");
        ClientEndpointRegistration temp = snapshot.Endpoints.Single(static e => e.IsTemporary);

        Assert.HasCount(2, durable.SubscriptionBindings);
        Assert.IsTrue(durable.SubscriptionBindings.Any(static b => b.RoutingKeyPattern == "orders.eu.*"));
        Assert.IsTrue(durable.SubscriptionBindings.Any(static b => b.HeaderFilters is not null && b.HeaderFilters["region"] == "eu"));

        Assert.HasCount(1, temp.SubscriptionBindings);
        Assert.AreEqual("invoices.eu.#", temp.SubscriptionBindings[0].RoutingKeyPattern);
    }

    [TestMethod]
    public void Bind_InvalidPatternHeadersOrEmptyBinding_ThrowsImmediately()
    {
        var configurator = new ServiceBrokerClientConfigurator();
        configurator.UseBrokerService(static o => o.ServiceAddress = new Uri("https://localhost:5001"));

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            configurator.ReceiveEndpoint("bad-1", static ep => ep.BindRoutingKey<OrderCreated>("ord*")));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            configurator.ReceiveEndpoint("bad-2", static ep => ep.BindRoutingKey<OrderCreated>("orders..created")));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            configurator.ReceiveEndpoint("bad-3", static ep => ep.BindHeaders<OrderCreated>([])));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            configurator.ReceiveEndpoint("bad-4", static ep => ep.Bind<OrderCreated>(static _ => { })));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            configurator.ReceiveEndpoint("bad-5", static ep => ep.Bind<OrderCreated>(static b => b.WithHeader("x-a", "1").WithHeader("X-A", "2"))));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            configurator.ReceiveEndpoint("bad-6", static ep => ep.Bind<OrderCreated>(static b => b.WithHeader("x-é", "1"))));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            configurator.ReceiveEndpoint("bad-7", static ep => ep.Bind<OrderCreated>(static b => b.WithHeader("x-a", "1").WithHeaderMatchMode((HeaderMatchMode)99))));
    }

    [TestMethod]
    public void BuildSnapshot_RecurringScheduleWithInvalidRoutingKey_ThrowsConfigurationException()
    {
        var configurator = new ServiceBrokerClientConfigurator();
        configurator.UseBrokerService(static o => o.ServiceAddress = new Uri("https://localhost:5001"));

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            configurator.AddRecurringPublish(
                "invalid-rk-job",
                "0 * * * *",
                new OrderCreated("ORD-1"),
                static o => o.RoutingKey = "orders.*"));
    }

    [TestMethod]
    public void GrpcProtoMapper_ToRegisterEndpointRequest_EmitsAllBindingsAndDistinctMessageTypes()
    {
        var configurator = new ServiceBrokerClientConfigurator();
        configurator.UseBrokerService(static o =>
        {
            o.ServiceAddress = new Uri("https://localhost:5001");
            o.ClientInstanceId = "node-1";
            o.ApplicationName = "test-app";
        });
        configurator.ReceiveEndpoint("mixed-bindings", static ep =>
        {
            ep.ConfigureConsumer<MultiMessageConsumer>();
            ep.Bind<OrderCreated>(static b => b
                .WithRoutingKey("orders.eu.*")
                .WithHeaders(EuRegionHeader, HeaderMatchMode.Any));
        });

        ClientConfigurationSnapshot snapshot = BuildSnapshot(configurator);
        ClientProto.RegisterEndpointRequest request = GrpcProtoMapper.ToRegisterEndpointRequest(
            snapshot.Options,
            snapshot.Endpoints[0],
            receiveWaitTimeoutMs: 5_000);

        // Both distinct URNs stay in subscribed_message_types for backward compatibility.
        Assert.HasCount(2, request.SubscribedMessageTypes);

        // CRITICAL Wave 2 contract: ALL bindings (both filtered and unfiltered) MUST be populated in subscription_bindings.
        Assert.HasCount(2, request.SubscriptionBindings);
        ClientProto.SubscriptionBindingProto filtered = request.SubscriptionBindings.Single(static b => !string.IsNullOrEmpty(b.RoutingKeyPattern));
        ClientProto.SubscriptionBindingProto unfiltered = request.SubscriptionBindings.Single(static b => string.IsNullOrEmpty(b.RoutingKeyPattern));

        Assert.AreEqual("orders.eu.*", filtered.RoutingKeyPattern);
        Assert.AreEqual(ClientProto.HeaderMatchModeProto.Any, filtered.HeaderMatchMode);
        Assert.AreEqual("eu", filtered.HeaderFilters["region"]);
        Assert.AreEqual(string.Empty, unfiltered.RoutingKeyPattern);
        Assert.IsEmpty(unfiltered.HeaderFilters);
        Assert.AreEqual(ClientProto.HeaderMatchModeProto.All, unfiltered.HeaderMatchMode);
    }

    [TestMethod]
    public void GrpcProtoMapper_ToProtoOutgoing_MapsRoutingKeyAndNullToEmptyString()
    {
        var withKey = new OutgoingTransportMessage(string.Empty, null, ["urn:message:test:v1"], ReadOnlyMemory<byte>.Empty, "orders.eu.created");
        var withoutKey = new OutgoingTransportMessage(string.Empty, null, ["urn:message:test:v1"], ReadOnlyMemory<byte>.Empty);

        Assert.AreEqual("orders.eu.created", GrpcProtoMapper.ToProtoOutgoing(withKey).RoutingKey);
        Assert.AreEqual(string.Empty, GrpcProtoMapper.ToProtoOutgoing(withoutKey).RoutingKey);
    }

    [TestMethod]
    public void EnvelopeFactory_ValidatesRoutingKeyAndMirrorsToHeader()
    {
        var registry = new MessageTypeRegistry(new DefaultMessageTypeNameFormatter());
        var serializer = new SystemTextJsonMessageSerializer();
        var ctx = new SendContext { RoutingKey = "orders.eu.created" };

        MessageEnvelope envelope = EnvelopeFactory.Create(
            new OrderCreated("ORD-99"),
            registry,
            serializer,
            "test-app",
            destinationService: null,
            ctx,
            TimeProvider.System);

        Assert.AreEqual("orders.eu.created", envelope.RoutingKey);
        Assert.AreEqual("orders.eu.created", envelope.Headers[ServiceBrokerHeaders.RoutingKey]);

        var invalidCtx = new SendContext { RoutingKey = "orders.#" };
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            EnvelopeFactory.Create(new OrderCreated("ORD-100"), registry, serializer, "test-app", null, invalidCtx, TimeProvider.System));
    }

    private static ClientConfigurationSnapshot BuildSnapshot(ServiceBrokerClientConfigurator configurator) =>
        configurator.BuildSnapshot(
            new MessageTypeRegistry(new DefaultMessageTypeNameFormatter()),
            new KebabCaseEndpointNameFormatter());

    private sealed record OrderCreated(string OrderId);

    private sealed record InvoiceIssued(string InvoiceId);

    private sealed class OrderCreatedConsumer : IConsumer<OrderCreated>
    {
        public Task ConsumeAsync(ConsumeContext<OrderCreated> context, CancellationToken cancellationToken) => Task.CompletedTask;
    }

    private sealed class InvoiceIssuedConsumer : IConsumer<InvoiceIssued>
    {
        public Task ConsumeAsync(ConsumeContext<InvoiceIssued> context, CancellationToken cancellationToken) => Task.CompletedTask;
    }

    private sealed class MultiMessageConsumer : IConsumer<OrderCreated>, IConsumer<InvoiceIssued>
    {
        public Task ConsumeAsync(ConsumeContext<OrderCreated> context, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task ConsumeAsync(ConsumeContext<InvoiceIssued> context, CancellationToken cancellationToken) => Task.CompletedTask;
    }

    private sealed class OrderCreatedConsumerDefinition : ConsumerDefinition<OrderCreatedConsumer>
    {
        public OrderCreatedConsumerDefinition()
        {
            EndpointName = "defined-orders";
        }

        protected override void ConfigureConsumer(IReceiveEndpointConfigurator endpointConfigurator)
        {
            endpointConfigurator.BindRoutingKey<OrderCreated>("orders.eu.*");
            endpointConfigurator.BindHeaders<OrderCreated>(EuRegionHeader);
        }
    }
}
