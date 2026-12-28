extern alias ServiceAsm;

using System.Text.Json;
using Google.Protobuf;
using Grpc.Core;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Grpc;
using ServiceProto = ServiceAsm::ServiceBroker.Net.Protocol.V1;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Verifies that every message a client sends with an ACK or NACK leaves <see cref="GrpcConsumeStreamSession"/> with one
/// valid routing key in property and header.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class GrpcConsumeStreamSessionRoutingKeyTests
{
    private const string Urn = "urn:message:orders:created:v1";
    private static readonly SystemTextJsonMessageSerializer Serializer = new();
    private static readonly string[] Sources = ["send", "publish", "schedule", "fault"];

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    [DataRow("", "a.b", null, "a.b", DisplayName = "Property only")]
    [DataRow("", null, "a.b", "a.b", DisplayName = "Header only")]
    [DataRow("", "a.b", "c", "a.b", DisplayName = "Conflicting, property wins")]
    [DataRow("x", "a.b", "c", "x", DisplayName = "Explicit key wins")]
    [DataRow("", null, null, null, DisplayName = "No routing key")]
    public async Task ReadClientEventsAsync_AnyKeySource_WritesPropertyAndHeader(string explicitKey, string? property, string? header, string? expected)
    {
        foreach (string source in Sources)
        {
            ReadOnlyMemory<byte> original = Serializer.SerializeEnvelope(CreateEnvelope(property, header));

            (MessageEnvelope? parsed, ReadOnlyMemory<byte> bytes) = await MapAsync(source, original, explicitKey);

            MessageEnvelope written = Serializer.DeserializeEnvelope(bytes);
            Assert.AreEqual(expected, written.RoutingKey, source);
            Assert.AreEqual(expected, written.Headers.GetValueOrDefault(ServiceBrokerHeaders.RoutingKey), source);
            if (source != "send")
            {
                Assert.IsNotNull(parsed, source);
                Assert.AreEqual(expected, parsed.RoutingKey, source);
            }
        }
    }

    [TestMethod]
    [DataRow("orders.*", null, DisplayName = "Explicit")]
    [DataRow("", "orders.*", DisplayName = "Header only")]
    public async Task ReadClientEventsAsync_InvalidKey_EndsStreamWithInvalidArgument(string explicitKey, string? header)
    {
        ReadOnlyMemory<byte> bytes = Serializer.SerializeEnvelope(CreateEnvelope(null, header));
        foreach (string source in Sources)
        {
            RpcException exception = await Assert.ThrowsExactlyAsync<RpcException>(() => MapAsync(source, bytes, explicitKey));
            Assert.AreEqual(StatusCode.InvalidArgument, exception.StatusCode, source);
        }
    }

    [TestMethod]
    public async Task ReadClientEventsAsync_PayloadIsNoEnvelope_PassesThroughUnlessKeyIsExplicit()
    {
        byte[] bytes = "{}"u8.ToArray();
        foreach (string source in Sources)
        {
            (MessageEnvelope? parsed, ReadOnlyMemory<byte> mapped) = await MapAsync(source, bytes, string.Empty);
            Assert.IsNull(parsed, source);
            Assert.IsTrue(mapped.Span.SequenceEqual(bytes), source);

            RpcException exception = await Assert.ThrowsExactlyAsync<RpcException>(() => MapAsync(source, bytes, "a"));
            Assert.AreEqual(StatusCode.InvalidArgument, exception.StatusCode, source);
        }
    }

    private async Task<(MessageEnvelope? Envelope, ReadOnlyMemory<byte> Bytes)> MapAsync(string source, ReadOnlyMemory<byte> envelopeBytes, string routingKey)
    {
        var message = new ServiceProto.OutgoingMessage
        {
            EndpointName = "billing",
            MessageTypes = { Urn },
            EnvelopeJsonUtf8 = ByteString.CopyFrom(envelopeBytes.Span),
            RoutingKey = routingKey,
        };
        ServiceProto.ConsumeClientFrame frame = source switch
        {
            "send" => new() { Ack = new ServiceProto.DeliveryAck { DownstreamSends = { message } } },
            "publish" => new() { Ack = new ServiceProto.DeliveryAck { DownstreamPublishes = { message } } },
            "schedule" => new()
            {
                Ack = new ServiceProto.DeliveryAck
                {
                    DownstreamSchedules =
                    {
                        new ServiceProto.ScheduledOutgoingMessage
                        {
                            TokenId = Guid.CreateVersion7().ToString("D"),
                            OperationKind = ServiceProto.ScheduledOperationKind.Publish,
                            Message = message,
                        },
                    },
                },
            },
            _ => new() { Nack = new ServiceProto.DeliveryNack { FaultPublishes = { message } } },
        };
        var init = new ServiceProto.ConsumeClientFrame { Init = new ServiceProto.ConsumeStreamInit { EndpointName = "orders" } };

        using GrpcConsumeStreamSession? session = await GrpcConsumeStreamSession.AcceptAsync(
            new FrameReader([init, frame]), new NullFrameWriter(), Serializer, TestContext.CancellationToken);
        ConsumeClientEvent? mapped = null;
        await foreach (ConsumeClientEvent clientEvent in session!.ReadClientEventsAsync(TestContext.CancellationToken))
        {
            mapped = clientEvent;
        }

        Assert.IsNotNull(mapped);
        return source switch
        {
            "send" => (null, mapped.Ack!.DownstreamSends[0].EnvelopeJsonUtf8),
            "publish" => (mapped.Ack!.DownstreamPublishes[0].Envelope, mapped.Ack.DownstreamPublishes[0].EnvelopeJsonUtf8),
            "schedule" => (mapped.Ack!.DownstreamSchedules![0].Envelope, mapped.Ack.DownstreamSchedules[0].EnvelopeJsonUtf8),
            _ => (mapped.Nack!.FaultPublishes![0].Envelope, mapped.Nack.FaultPublishes[0].EnvelopeJsonUtf8),
        };
    }

    private static MessageEnvelope CreateEnvelope(string? property, string? header) => new()
    {
        MessageId = Guid.CreateVersion7(),
        MessageType = Urn,
        MessageTypes = [Urn],
        SentAt = DateTimeOffset.UnixEpoch,
        SourceService = "unit",
        RoutingKey = property,
        Headers = header is null ? [] : new Dictionary<string, string> { [ServiceBrokerHeaders.RoutingKey] = header },
        Payload = JsonSerializer.SerializeToElement(new { id = 1 }),
    };

    private sealed class FrameReader(IReadOnlyList<ServiceProto.ConsumeClientFrame> frames) : IAsyncStreamReader<ServiceProto.ConsumeClientFrame>
    {
        private int _index = -1;

        public ServiceProto.ConsumeClientFrame Current => frames[_index];

        public Task<bool> MoveNext(CancellationToken cancellationToken) => Task.FromResult(++_index < frames.Count);
    }

    private sealed class NullFrameWriter : IServerStreamWriter<ServiceProto.ConsumeServerFrame>
    {
        public WriteOptions? WriteOptions { get; set; }

        public Task WriteAsync(ServiceProto.ConsumeServerFrame message) => Task.CompletedTask;
    }
}
