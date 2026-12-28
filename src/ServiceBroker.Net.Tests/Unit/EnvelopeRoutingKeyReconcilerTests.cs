using System.Text.Json;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Verifies that the envelope property and header always carry the routing key used for routing.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class EnvelopeRoutingKeyReconcilerTests
{
    private static readonly SystemTextJsonMessageSerializer Serializer = new();

    [TestMethod]
    [DataRow(null, null, null, null, DisplayName = "No routing key")]
    [DataRow("", null, null, null, DisplayName = "Empty explicit routing key")]
    [DataRow(null, "a.b", "a.b", "a.b", DisplayName = "Envelope agrees")]
    [DataRow("a.b", "a.b", "a.b", "a.b", DisplayName = "Envelope and explicit routing key agree")]
    public void Reconcile_EnvelopeAgrees_ReturnsOriginalBytes(string? explicitKey, string? property, string? header, string? expected)
    {
        MessageEnvelope envelope = CreateEnvelope(property, header);
        ReadOnlyMemory<byte> bytes = Serializer.SerializeEnvelope(envelope);

        ReconciledEnvelope result = EnvelopeRoutingKeyReconciler.Reconcile(Serializer, explicitKey, bytes);

        Assert.AreEqual(envelope.MessageId, result.Envelope.MessageId);
        Assert.AreEqual(bytes, result.EnvelopeUtf8Bytes);
        Assert.AreEqual(expected, result.Envelope.RoutingKey);
    }

    [TestMethod]
    [DataRow("x", null, null, "x")]
    [DataRow("x", "y", "y", "x")]
    [DataRow("x", "x", "y", "x")]
    [DataRow("x", "X", "X", "x")]
    [DataRow(null, "x", null, "x")]
    [DataRow(null, "x", "y", "x")]
    [DataRow(null, null, "x", "x")]
    public void Reconcile_EnvelopeLacksOrContradictsKey_WritesPropertyAndHeader(string? explicitKey, string? property, string? header, string expected)
    {
        MessageEnvelope envelope = CreateEnvelope(property, header);

        ReconciledEnvelope result = EnvelopeRoutingKeyReconciler.Reconcile(
            Serializer, explicitKey, Serializer.SerializeEnvelope(envelope));

        MessageEnvelope written = Serializer.DeserializeEnvelope(result.EnvelopeUtf8Bytes);
        Assert.AreEqual(expected, result.Envelope.RoutingKey);
        Assert.AreEqual(expected, written.RoutingKey);
        Assert.AreEqual(expected, written.Headers[ServiceBrokerHeaders.RoutingKey]);
        Assert.AreEqual("kept", written.Headers["x-other"]);
        Assert.AreEqual(envelope.MessageId, written.MessageId);
        Assert.AreEqual(envelope.Payload.GetRawText(), written.Payload.GetRawText());
    }

    [TestMethod]
    [DataRow("orders.*", null)]
    [DataRow(" ", null)]
    [DataRow(null, "a b")]
    public void Reconcile_InvalidKey_Throws(string? explicitKey, string? header)
    {
        MessageEnvelope envelope = CreateEnvelope(null, header);

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => EnvelopeRoutingKeyReconciler.Reconcile(Serializer, explicitKey, Serializer.SerializeEnvelope(envelope)));
    }

    [TestMethod]
    public void ReconcileIfEnvelope_PayloadIsNoEnvelope_PassesThroughUnlessKeyIsExplicit()
    {
        ReadOnlyMemory<byte> bytes = "{}"u8.ToArray();

        (MessageEnvelope? envelope, ReadOnlyMemory<byte> result) = EnvelopeRoutingKeyReconciler.ReconcileIfEnvelope(Serializer, string.Empty, bytes);

        Assert.IsNull(envelope);
        Assert.AreEqual(bytes, result);
        Assert.ThrowsExactly<MessageSerializationException>(() => EnvelopeRoutingKeyReconciler.ReconcileIfEnvelope(Serializer, "a", bytes));
    }

    [TestMethod]
    public void ReconcileIfEnvelope_InvalidJsonRoutingKeyWithEmptyExplicitKey_Throws()
    {
        ReadOnlyMemory<byte> invalidRoutingKeyJson = """
            {
              "envelopeVersion": "1.0",
              "messageId": "0194f0f0-0000-7000-8000-000000000001",
              "messageType": "urn:message:orders:created:v1",
              "messageTypes": ["urn:message:orders:created:v1"],
              "sentAt": "2026-01-01T00:00:00Z",
              "sourceService": "unit",
              "routingKey": "orders.*",
              "headers": {},
              "payload": { "id": 1 }
            }
            """u8.ToArray();

        MessageSerializationException ex = Assert.ThrowsExactly<MessageSerializationException>(
            () => EnvelopeRoutingKeyReconciler.ReconcileIfEnvelope(Serializer, string.Empty, invalidRoutingKeyJson));
        Assert.IsInstanceOfType<ServiceBrokerConfigurationException>(ex.InnerException);
    }

    [TestMethod]
    public void ApplyRoutingKey_EnvelopeAlreadyAgrees_ReturnsSameInstance()
    {
        MessageEnvelope envelope = CreateEnvelope("a.b", "a.b");

        Assert.AreSame(envelope, EnvelopeRoutingKeyReconciler.ApplyRoutingKey(envelope, "a.b"));
        MessageEnvelope updated = EnvelopeRoutingKeyReconciler.ApplyRoutingKey(envelope, "c");
        Assert.AreEqual("c", updated.RoutingKey);
        Assert.AreEqual("c", updated.Headers[ServiceBrokerHeaders.RoutingKey]);
        Assert.AreEqual("a.b", envelope.Headers[ServiceBrokerHeaders.RoutingKey]);
    }

    private static MessageEnvelope CreateEnvelope(string? property, string? header)
    {
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase) { ["x-other"] = "kept" };
        if (header is not null)
        {
            headers[ServiceBrokerHeaders.RoutingKey] = header;
        }

        return new MessageEnvelope
        {
            MessageId = Guid.CreateVersion7(),
            MessageType = "urn:message:orders:created:v1",
            MessageTypes = ["urn:message:orders:created:v1"],
            SentAt = DateTimeOffset.UnixEpoch,
            SourceService = "unit",
            RoutingKey = property,
            Headers = headers,
            Payload = JsonSerializer.SerializeToElement(new { id = 1 }),
        };
    }
}
