using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Verifies <c>UT-03</c>, <c>IT-COMP-01</c>, <c>FR-003</c>–<c>FR-005</c>, <c>NFR-017</c>, and <c>NFR-018</c>:
/// canonical UTF-8 JSON envelope serialization (no BOM, string enums, zero CLR names), schema evolution,
/// <see cref="MessageUpcasterPipeline"/>, size limits, and golden v1.0 wire compatibility.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class MessageSerializerAndUpcasterTests
{
    private const string GoldenV10EnvelopeJson = """
        {
          "envelopeVersion": "1.0",
          "messageId": "0195c8f2-7d3a-7b41-a210-9c4f1d2e3a11",
          "messageType": "urn:message:orders:order-submitted:v1",
          "messageTypes": [
            "urn:message:orders:order-submitted:v1"
          ],
          "schemaVersion": 1,
          "correlationId": "0195c8f0-1122-7c00-8000-000000000001",
          "causationId": "0195c8f1-9988-7d10-8000-000000000002",
          "conversationId": "a7f2b9e4-3c11-4f88-9e12-55aa66bb77cc",
          "sentAt": "2026-11-28T01:15:00.123Z",
          "expiresAt": "2026-11-28T02:15:00.123Z",
          "sourceService": "checkout-api",
          "destinationService": "//servicebroker.net/services/orders",
          "contentType": "application/json; charset=utf-8",
          "headers": {
            "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            "sb-partition-key": "order-42",
            "x-tenant-id": "tenant-acme"
          },
          "payload": {
            "orderId": "ORD-2026-0042",
            "customerId": "CUST-99",
            "totalAmount": 149.95,
            "priority": "high"
          }
        }
        """;

    [TestMethod]
    public void EnvelopeRoundTripsUtf8WithoutBomCamelCaseStringEnumsAndZeroClrNames()
    {
        var registry = new MessageTypeRegistry();
        var serializer = new SystemTextJsonMessageSerializer();
        Guid correlationId = Guid.CreateVersion7();
        Guid causationId = Guid.CreateVersion7();

        var order = new OrderSubmittedV1("ORD-100", "CUST-7", 42.50m, OrderPriority.High);
        var ctx = new SendContext<OrderSubmittedV1>(order)
        {
            CorrelationId = correlationId,
            CausationId = causationId,
            PartitionKey = "cust-7",
            TimeToLive = TimeSpan.FromMinutes(10),
        };
        ctx.Headers["x-tenant-id"] = "acme";

        MessageEnvelope envelope = serializer.CreateEnvelope(
            order,
            registry,
            sourceService: "checkout-api",
            destinationService: "//servicebroker.net/services/orders",
            context: ctx);

        ReadOnlyMemory<byte> bytes = serializer.SerializeEnvelope(envelope);

        // Must be UTF-8 strictly without BOM (EF BB BF)
        Assert.IsFalse(
            bytes.Length >= 3 && bytes.Span[0] == 0xEF && bytes.Span[1] == 0xBB && bytes.Span[2] == 0xBF,
            "Serialized JSON envelope MUST NOT emit UTF-8 BOM (SPEC-05).");

        string json = Encoding.UTF8.GetString(bytes.Span);
        StringAssert.Contains(json, "\"priority\":\"high\"", StringComparison.Ordinal);
        Assert.IsFalse(json.Contains("AssemblyQualifiedName", StringComparison.OrdinalIgnoreCase));
        Assert.IsFalse(json.Contains("Version=", StringComparison.OrdinalIgnoreCase));
        Assert.IsFalse(json.Contains("$type", StringComparison.OrdinalIgnoreCase));

        MessageEnvelope roundTripped = serializer.DeserializeEnvelope(bytes);
        Assert.AreEqual(envelope.MessageId, roundTripped.MessageId);
        Assert.AreEqual("urn:message:orders:order-submitted:v1", roundTripped.MessageType);
        Assert.AreEqual(correlationId, roundTripped.CorrelationId);
        Assert.AreEqual(causationId, roundTripped.CausationId);
        Assert.AreEqual("cust-7", roundTripped.Headers[ServiceBrokerHeaders.PartitionKey]);
        Assert.AreEqual("acme", roundTripped.Headers["X-TENANT-ID"]); // Case-insensitive header lookup

        var payload = (OrderSubmittedV1)serializer.DeserializePayload(roundTripped.Payload, typeof(OrderSubmittedV1));
        Assert.AreEqual(order, payload);
    }

    [TestMethod]
    public void GoldenV10AndExtendedV1XEnvelopesDeserializeWithForwardAndBackwardCompatibility()
    {
        // IT-COMP-01: Golden v1.0 envelope + v2 producer -> v1 consumer (unknown fields skipped) + v1 -> v2 (missing optional fields)
        var serializer = new SystemTextJsonMessageSerializer();

        MessageEnvelope golden = serializer.DeserializeEnvelope(Encoding.UTF8.GetBytes(GoldenV10EnvelopeJson));
        Assert.AreEqual(Guid.Parse("0195c8f2-7d3a-7b41-a210-9c4f1d2e3a11"), golden.MessageId);
        Assert.AreEqual("urn:message:orders:order-submitted:v1", golden.MessageType);
        Assert.AreEqual("tenant-acme", golden.Headers["x-tenant-id"]);

        // v1 payload -> v2 consumer (missing optional CouponCode defaults cleanly)
        var asV2 = (OrderSubmittedV2Additive)serializer.DeserializePayload(golden.Payload, typeof(OrderSubmittedV2Additive));
        Assert.AreEqual("ORD-2026-0042", asV2.OrderId);
        Assert.AreEqual(OrderPriority.High, asV2.Priority);
        Assert.IsNull(asV2.CouponCode);

        // v1.x extended envelope with unknown envelope + payload fields -> v1 consumer skips cleanly
        const string extendedJson = """
            {
              "envelopeVersion": "1.1",
              "futureEnvelopeField": "ignored-safely",
              "messageId": "0195c8f2-7d3a-7b41-a210-9c4f1d2e3a12",
              "messageType": "urn:message:orders:order-submitted:v1",
              "sentAt": "2026-11-28T01:15:00.123Z",
              "sourceService": "checkout-api-v2",
              "payload": {
                "orderId": "ORD-2026-0099",
                "customerId": "CUST-42",
                "totalAmount": 99.00,
                "priority": "normal",
                "brandNewV2Field": { "nested": true }
              }
            }
            """;

        MessageEnvelope extended = serializer.DeserializeEnvelope(Encoding.UTF8.GetBytes(extendedJson));
        Assert.AreEqual(1, extended.MessageTypes.Count);
        Assert.AreEqual("urn:message:orders:order-submitted:v1", extended.MessageTypes[0]);

        var asV1 = (OrderSubmittedV1)serializer.DeserializePayload(extended.Payload, typeof(OrderSubmittedV1));
        Assert.AreEqual("ORD-2026-0099", asV1.OrderId);
        Assert.AreEqual(OrderPriority.Normal, asV1.Priority);
    }

    [TestMethod]
    public void UpcasterPipelineTransformsChainedVersionsAndDetectsCycles()
    {
        var serializer = new SystemTextJsonMessageSerializer();
        MessageEnvelope v1Envelope = serializer.DeserializeEnvelope(Encoding.UTF8.GetBytes(GoldenV10EnvelopeJson));

        var pipeline = new MessageUpcasterPipeline([new OrderV1ToV2Upcaster(), new OrderV2ToV3Upcaster()]);
        MessageEnvelope v3Envelope = pipeline.UpcastIfNeeded(v1Envelope);

        Assert.AreEqual("urn:message:orders:order-submitted:v3", v3Envelope.MessageType);
        Assert.AreEqual(3, v3Envelope.SchemaVersion);

        var v3Payload = (OrderSubmittedV3)serializer.DeserializePayload(v3Envelope.Payload, typeof(OrderSubmittedV3));
        Assert.AreEqual("ORD-2026-0042", v3Payload.OrderId);
        Assert.AreEqual("EUR", v3Payload.Currency);
        Assert.AreEqual("tenant-acme", v3Payload.TenantTag);

        // Non-matching message passes through untouched
        MessageEnvelope unchanged = pipeline.UpcastIfNeeded(v3Envelope);
        Assert.AreSame(v3Envelope, unchanged);

        // Cyclic upcasters are rejected at runtime
        var cyclicPipeline = new MessageUpcasterPipeline([new CycleAToB(), new CycleBToA()]);
        MessageEnvelope cycleStart = v1Envelope with { MessageType = "urn:message:cycle:a:v1" };
        Assert.ThrowsExactly<MessageSerializationException>(() => cyclicPipeline.UpcastIfNeeded(cycleStart));
    }

    [TestMethod]
    public void SerializerEnforcesPayloadSizeHeaderLimitsAndRequiredFields()
    {
        var smallSerializer = new SystemTextJsonMessageSerializer(maxMessageSizeBytes: 128);
        var registry = new MessageTypeRegistry();
        var bigOrder = new OrderSubmittedV1(new string('X', 200), "CUST-1", 10m, OrderPriority.Normal);
        MessageEnvelope bigEnvelope = smallSerializer.CreateEnvelope(bigOrder, registry, "test-app");

        MessageTooLargeException tooLarge = Assert.ThrowsExactly<MessageTooLargeException>(
            () => smallSerializer.SerializeEnvelope(bigEnvelope));
        Assert.IsGreaterThan(128, tooLarge.ActualSizeBytes);
        Assert.AreEqual(128, tooLarge.MaxAllowedBytes);

        Assert.ThrowsExactly<MessageTooLargeException>(
            () => smallSerializer.DeserializeEnvelope(new byte[129]));

        var serializer = new SystemTextJsonMessageSerializer();
        Assert.ThrowsExactly<MessageSerializationException>(() => serializer.DeserializeEnvelope(ReadOnlyMemory<byte>.Empty));
        Assert.ThrowsExactly<MessageSerializationException>(() => serializer.DeserializeEnvelope("{not valid json"u8.ToArray()));
        Assert.ThrowsExactly<MessageSerializationException>(() => serializer.DeserializeEnvelope("{}"u8.ToArray()));

        // Header count limit (> 64)
        var manyHeaders = new Dictionary<string, string>();
        for (int i = 0; i < 65; i++)
        {
            manyHeaders[$"h-{i}"] = "v";
        }

        MessageEnvelope headerFlood = serializer.CreateEnvelope(
            new OrderSubmittedV1("1", "c", 1m, OrderPriority.Normal),
            registry,
            "app") with
        { Headers = manyHeaders };
        Assert.ThrowsExactly<MessageSerializationException>(() => serializer.SerializeEnvelope(headerFlood));

        // Single header value length limit (> 4096)
        MessageEnvelope hugeHeader = headerFlood with
        {
            Headers = new Dictionary<string, string> { ["x-big"] = new('a', 4097) },
        };
        Assert.ThrowsExactly<MessageSerializationException>(() => serializer.SerializeEnvelope(hugeHeader));
    }

    private enum OrderPriority
    {
        Normal,
        High,
    }

    [MessageType("urn:message:orders:order-submitted:v1")]
    private sealed record OrderSubmittedV1(string OrderId, string CustomerId, decimal TotalAmount, OrderPriority Priority);

    private sealed record OrderSubmittedV2Additive(
        string OrderId,
        string CustomerId,
        decimal TotalAmount,
        OrderPriority Priority,
        string? CouponCode = null);

    [MessageType("urn:message:orders:order-submitted:v3")]
    private sealed record OrderSubmittedV3(string OrderId, string Currency, string TenantTag);

    private sealed class OrderV1ToV2Upcaster : IMessageUpcaster
    {
        public string SourceMessageType => "urn:message:orders:order-submitted:v1";
        public string TargetMessageType => "urn:message:orders:order-submitted:v2";

        public JsonNode Upcast(JsonNode payload, IReadOnlyDictionary<string, string> headers)
        {
            JsonObject obj = payload.AsObject();
            obj["currency"] = "EUR";
            return obj;
        }
    }

    private sealed class OrderV2ToV3Upcaster : IMessageUpcaster
    {
        public string SourceMessageType => "urn:message:orders:order-submitted:v2";
        public string TargetMessageType => "urn:message:orders:order-submitted:v3";

        public JsonNode Upcast(JsonNode payload, IReadOnlyDictionary<string, string> headers)
        {
            JsonObject obj = payload.AsObject();
            obj["tenantTag"] = headers.TryGetValue("x-tenant-id", out string? tenant) ? tenant : "unknown";
            return obj;
        }
    }

    private sealed class CycleAToB : IMessageUpcaster
    {
        public string SourceMessageType => "urn:message:cycle:a:v1";
        public string TargetMessageType => "urn:message:cycle:b:v1";
        public JsonNode Upcast(JsonNode payload, IReadOnlyDictionary<string, string> headers) => payload;
    }

    private sealed class CycleBToA : IMessageUpcaster
    {
        public string SourceMessageType => "urn:message:cycle:b:v1";
        public string TargetMessageType => "urn:message:cycle:a:v1";
        public JsonNode Upcast(JsonNode payload, IReadOnlyDictionary<string, string> headers) => payload;
    }
}
