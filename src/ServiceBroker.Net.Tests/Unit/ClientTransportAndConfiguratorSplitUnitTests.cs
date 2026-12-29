extern alias ClientAsm;

using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Http.Headers;
using System.Reflection;
using System.Runtime.InteropServices;
using System.Text;
using Google.Protobuf;
using Grpc.Core;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ClientProto = ClientAsm::ServiceBroker.Net.Protocol.V1;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests for Wave 1 <see cref="GrpcBrokerTransport"/> decomposition (<see cref="GrpcProtoMapper"/>,
/// <see cref="GrpcBrokerConsumeStream"/>, and consolidated unary RPC handling) and Wave 2
/// <see cref="ServiceBrokerClientConfigurator"/> decomposition (<see cref="ReceiveEndpointConfigurator"/>
/// and <see cref="ClientConfigurationValidator"/>).
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ClientTransportAndConfiguratorSplitUnitTests
{
    private static readonly string[] ExpectedOutgoingMessageTypes = ["urn:message:orders:created:v1", "urn:message:base:v1"];
    private static readonly string[] ExpectedSubscribedMessageTypes = ["urn:msg:a:v1", "urn:msg:b:v1"];

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public void GrpcProtoMapper_ToProtoOutgoing_MapsFieldsAndPreservesZeroCopySegment()
    {
        byte[] backingArray = Encoding.UTF8.GetBytes("{\"id\":1}");
        var slice = new ReadOnlyMemory<byte>(backingArray, 1, backingArray.Length - 2);
        var message = new OutgoingTransportMessage(
            EndpointName: "orders",
            PartitionKey: "tenant-42",
            MessageTypes: ["urn:message:orders:created:v1", "urn:message:base:v1"],
            EnvelopeJsonUtf8: slice);

        ClientProto.OutgoingMessage proto = GrpcProtoMapper.ToProtoOutgoing(message);

        Assert.AreEqual("orders", proto.EndpointName);
        Assert.AreEqual("tenant-42", proto.PartitionKey);
        CollectionAssert.AreEqual(ExpectedOutgoingMessageTypes, proto.MessageTypes.ToArray());

        Assert.IsTrue(MemoryMarshal.TryGetArray(proto.EnvelopeJsonUtf8.Memory, out ArraySegment<byte> segment));
        Assert.AreSame(backingArray, segment.Array);
        Assert.AreEqual(1, segment.Offset);
        Assert.AreEqual(slice.Length, segment.Count);

        var publishMessage = new OutgoingTransportMessage(
            EndpointName: string.Empty,
            PartitionKey: null,
            MessageTypes: ["urn:message:orders:event:v1"],
            EnvelopeJsonUtf8: backingArray);
        ClientProto.OutgoingMessage publishProto = GrpcProtoMapper.ToProtoOutgoing(publishMessage);
        Assert.AreEqual(string.Empty, publishProto.EndpointName);
        Assert.AreEqual(string.Empty, publishProto.PartitionKey);
    }

    [TestMethod]
    public void GrpcProtoMapper_ToRegisterEndpointRequestAndInitFrame_MapAllRegistrationFields()
    {
        var options = new ServiceBrokerClientOptions
        {
            ClientInstanceId = "client-inst-01",
            ApplicationName = "orders-worker",
        };
        var endpoint = new ClientEndpointRegistration(
            EndpointName: "orders-ep",
            ConcurrencyLimit: 16,
            ReceiveBatchSize: 8,
            ReceiveWaitTimeout: TimeSpan.FromSeconds(12),
            EnableNativePoisonMessageHandling: true,
            PoisonRollbackThreshold: 5,
            UnhandledMessagePolicy: UnhandledMessagePolicy.MoveToDeadLetter,
            ExpiredMessagePolicy: ExpiredMessagePolicy.Discard,
            ConsumerBindings:
            [
                new ConsumerMessageBinding(typeof(DummyConsumer), typeof(DummyMessageA), "urn:msg:a:v1"),
                new ConsumerMessageBinding(typeof(DummyConsumer), typeof(DummyMessageB), "urn:msg:b:v1"),
                new ConsumerMessageBinding(typeof(DummyConsumer), typeof(DummyMessageA), "urn:msg:a:v1"),
            ],
            EndpointConsumeFilterTypes: [],
            ImmediateRetryPolicy: RetryPolicyDefinition.Disabled,
            DelayedRedeliveryPolicy: RetryPolicyDefinition.Disabled);

        ClientProto.RegisterEndpointRequest reg = GrpcProtoMapper.ToRegisterEndpointRequest(options, endpoint, 12_000);
        Assert.AreEqual("client-inst-01", reg.ClientInstanceId);
        Assert.AreEqual("orders-worker", reg.ApplicationName);
        Assert.AreEqual("orders-ep", reg.EndpointName);
        Assert.AreEqual(16, reg.ConcurrencyLimit);
        Assert.AreEqual(8, reg.ReceiveBatchSize);
        Assert.AreEqual(12_000, reg.ReceiveWaitTimeoutMs);
        Assert.IsTrue(reg.EnableNativePoisonHandling);
        Assert.AreEqual(5, reg.PoisonRollbackThreshold);
        CollectionAssert.AreEqual(ExpectedSubscribedMessageTypes, reg.SubscribedMessageTypes.ToArray());

        ClientProto.ConsumeClientFrame initFrame = GrpcProtoMapper.ToConsumeStreamInitFrame(options, endpoint);
        Assert.AreEqual(ClientProto.ConsumeClientFrame.FrameOneofCase.Init, initFrame.FrameCase);
        Assert.AreEqual("client-inst-01", initFrame.Init.ClientInstanceId);
        Assert.AreEqual("orders-worker", initFrame.Init.ApplicationName);
        Assert.AreEqual("orders-ep", initFrame.Init.EndpointName);
        Assert.AreEqual(16, initFrame.Init.InitialCredits);
        Assert.AreEqual(8, initFrame.Init.ReceiveBatchSize);
    }

    [TestMethod]
    public void ReceiveEndpointConfigurator_EnableNativePoisonMessageHandling_DefaultsFalseAndPropagatesExplicitTrue()
    {
        var defaultConfigurator = new ServiceBrokerClientConfigurator();
        defaultConfigurator.UseBrokerService(opts =>
        {
            opts.ClientInstanceId = "ci-1";
            opts.ApplicationName = "app-1";
        });
        defaultConfigurator.ReceiveEndpoint("default-ep", static _ => { });
        defaultConfigurator.TemporaryEndpoint("default", static _ => { });
        defaultConfigurator.ReceiveEndpoint("explicit-on-ep", static ep => ep.EnableNativePoisonMessageHandling = true);
        defaultConfigurator.TemporaryEndpoint("explicit-on", static ep => ep.EnableNativePoisonMessageHandling = true);

        ClientConfigurationSnapshot snapshot = defaultConfigurator.BuildSnapshot(
            new MessageTypeRegistry(),
            new KebabCaseEndpointNameFormatter());
        var options = new ServiceBrokerClientOptions { ClientInstanceId = "ci-1", ApplicationName = "app-1" };

        ClientEndpointRegistration defaultEp = snapshot.Endpoints.Single(static e => e.EndpointName == "default-ep");
        ClientEndpointRegistration defaultTmp = snapshot.Endpoints.Single(static e => e.EndpointName.StartsWith("tmp-default-", StringComparison.Ordinal));
        ClientEndpointRegistration explicitOnEp = snapshot.Endpoints.Single(static e => e.EndpointName == "explicit-on-ep");
        ClientEndpointRegistration explicitOnTmp = snapshot.Endpoints.Single(static e => e.EndpointName.StartsWith("tmp-explicit-on-", StringComparison.Ordinal));

        Assert.IsFalse(defaultEp.EnableNativePoisonMessageHandling);
        Assert.IsFalse(defaultTmp.EnableNativePoisonMessageHandling);
        Assert.IsTrue(explicitOnEp.EnableNativePoisonMessageHandling);
        Assert.IsTrue(explicitOnTmp.EnableNativePoisonMessageHandling);

        Assert.IsFalse(GrpcProtoMapper.ToRegisterEndpointRequest(options, defaultEp, 5000).EnableNativePoisonHandling);
        Assert.IsFalse(GrpcProtoMapper.ToRegisterEndpointRequest(options, defaultTmp, 5000).EnableNativePoisonHandling);
        Assert.IsTrue(GrpcProtoMapper.ToRegisterEndpointRequest(options, explicitOnEp, 5000).EnableNativePoisonHandling);
        Assert.IsTrue(GrpcProtoMapper.ToRegisterEndpointRequest(options, explicitOnTmp, 5000).EnableNativePoisonHandling);
    }

    [TestMethod]
    public void GrpcProtoMapper_RequestAndResponse_RoundTripWithZeroCopy()
    {
        byte[] reqBytes = Encoding.UTF8.GetBytes("{\"req\":1}");
        ClientProto.BrokerRequestMessage autoEndpointReq = GrpcProtoMapper.ToBrokerRequestMessage(null, reqBytes, 5_000);
        Assert.AreEqual(string.Empty, autoEndpointReq.DestinationEndpoint);
        Assert.AreEqual(5_000, autoEndpointReq.TimeoutMs);
        Assert.IsTrue(MemoryMarshal.TryGetArray(autoEndpointReq.EnvelopeJsonUtf8.Memory, out ArraySegment<byte> reqSeg));
        Assert.AreSame(reqBytes, reqSeg.Array);

        ClientProto.BrokerRequestMessage namedEndpointReq = GrpcProtoMapper.ToBrokerRequestMessage("billing", reqBytes, 2_500);
        Assert.AreEqual("billing", namedEndpointReq.DestinationEndpoint);

        byte[] respBytes = Encoding.UTF8.GetBytes("{\"fault\":true}");
        var protoResp = new ClientProto.BrokerResponseMessage
        {
            IsFault = true,
            EnvelopeJsonUtf8 = UnsafeByteOperations.UnsafeWrap(respBytes),
        };
        BrokerRequestTransportResponse dtoResp = GrpcProtoMapper.ToTransportResponse(protoResp);
        Assert.IsTrue(dtoResp.IsFault);
        Assert.IsTrue(MemoryMarshal.TryGetArray(dtoResp.EnvelopeJsonUtf8, out ArraySegment<byte> respSeg));
        Assert.AreSame(respBytes, respSeg.Array);
    }

    [TestMethod]
    public void GrpcProtoMapper_ToSettlementFrame_MapsAckAndAllNackActionsWithExplicitHostName()
    {
        byte[] sendPayload = Encoding.UTF8.GetBytes("{\"send\":1}");
        byte[] pubPayload = Encoding.UTF8.GetBytes("{\"pub\":1}");
        byte[] responsePayload = Encoding.UTF8.GetBytes("{\"resp\":1}");

        var ackRequest = new DeliverySettlementRequest(
            DeliveryId: "del-ack-1",
            IsAck: true,
            DownstreamSends: [new OutgoingTransportMessage("ep-b", "pk-1", ["urn:cmd:v1"], sendPayload)],
            DownstreamPublishes: [new OutgoingTransportMessage(string.Empty, null, ["urn:evt:v1"], pubPayload)],
            ResponseEnvelopeBytes: responsePayload);

        ClientProto.ConsumeClientFrame ackFrame = GrpcProtoMapper.ToSettlementFrame(ackRequest, "host-ignored-on-ack");
        Assert.AreEqual(ClientProto.ConsumeClientFrame.FrameOneofCase.Ack, ackFrame.FrameCase);
        Assert.AreEqual("del-ack-1", ackFrame.Ack.DeliveryId);
        Assert.HasCount(1, ackFrame.Ack.DownstreamSends);
        Assert.AreEqual("ep-b", ackFrame.Ack.DownstreamSends[0].EndpointName);
        Assert.HasCount(1, ackFrame.Ack.DownstreamPublishes);
        Assert.IsTrue(MemoryMarshal.TryGetArray(ackFrame.Ack.ResponseEnvelopeJsonUtf8.Memory, out ArraySegment<byte> respSeg));
        Assert.AreSame(responsePayload, respSeg.Array);

        (ClientNackAction Input, ClientProto.NackAction Expected)[] nackCases =
        [
            (ClientNackAction.DelayedRedelivery, ClientProto.NackAction.DelayedRedelivery),
            (ClientNackAction.DeadLetter, ClientProto.NackAction.DeadLetter),
            (ClientNackAction.RequestFault, ClientProto.NackAction.RequestFault),
            (ClientNackAction.Discard, ClientProto.NackAction.Discard),
            (ClientNackAction.Unspecified, ClientProto.NackAction.Unspecified),
        ];

        foreach ((ClientNackAction inputAction, ClientProto.NackAction expectedAction) in nackCases)
        {
            var nackRequest = new DeliverySettlementRequest(
                DeliveryId: $"del-{inputAction}",
                IsAck: false,
                NackAction: inputAction,
                DeadLetterReason: DeadLetterReason.RetryExhausted,
                ExceptionType: "System.InvalidOperationException",
                FaultMessage: "boom",
                StackTrace: "at Foo.Bar()",
                RetryAttempts: 3,
                FaultErrorCode: "ERR_BOOM",
                DelaySeconds: 15);

            ClientProto.ConsumeClientFrame nackFrame = GrpcProtoMapper.ToSettlementFrame(nackRequest, "custom-node-07");
            Assert.AreEqual(ClientProto.ConsumeClientFrame.FrameOneofCase.Nack, nackFrame.FrameCase);
            Assert.AreEqual($"del-{inputAction}", nackFrame.Nack.DeliveryId);
            Assert.AreEqual(expectedAction, nackFrame.Nack.Action);
            Assert.AreEqual((int)DeadLetterReason.RetryExhausted, nackFrame.Nack.DeadLetterReason);
            Assert.AreEqual("System.InvalidOperationException", nackFrame.Nack.ExceptionType);
            Assert.AreEqual("boom", nackFrame.Nack.FaultMessage);
            Assert.AreEqual("at Foo.Bar()", nackFrame.Nack.StackTrace);
            Assert.AreEqual(3, nackFrame.Nack.RetryAttempts);
            Assert.AreEqual("custom-node-07", nackFrame.Nack.ClientHostName);
            Assert.AreEqual("ERR_BOOM", nackFrame.Nack.FaultErrorCode);
            Assert.AreEqual(15, nackFrame.Nack.DelaySeconds);
        }
    }

    [TestMethod]
    public void GrpcProtoMapper_ControlFramesAndServerEvents_MapAllCasesAndInvalidGuidsSafely()
    {
        ClientProto.ConsumeClientFrame credits = GrpcProtoMapper.ToGrantCreditsFrame(10);
        Assert.AreEqual(ClientProto.ConsumeClientFrame.FrameOneofCase.Credits, credits.FrameCase);
        Assert.AreEqual(10, credits.Credits.AdditionalCredits);

        ClientProto.ConsumeClientFrame heartbeat = GrpcProtoMapper.ToHeartbeatFrame("del-hb-1");
        Assert.AreEqual(ClientProto.ConsumeClientFrame.FrameOneofCase.Heartbeat, heartbeat.FrameCase);
        Assert.AreEqual("del-hb-1", heartbeat.Heartbeat.DeliveryId);

        ClientProto.ConsumeClientFrame drain = GrpcProtoMapper.ToDrainFrame();
        Assert.AreEqual(ClientProto.ConsumeClientFrame.FrameOneofCase.Drain, drain.FrameCase);

        Guid cg = Guid.NewGuid();
        Guid ch = Guid.NewGuid();
        long leaseMs = new DateTimeOffset(2026, 12, 14, 12, 0, 0, TimeSpan.Zero).ToUnixTimeMilliseconds();
        byte[] payload = Encoding.UTF8.GetBytes("{\"hello\":\"world\"}");

        var validDeliveryFrame = new ClientProto.ConsumeServerFrame
        {
            Delivery = new ClientProto.DeliveredMessage
            {
                DeliveryId = "del-1",
                EnvelopeJsonUtf8 = UnsafeByteOperations.UnsafeWrap(payload),
                ConversationGroupId = cg.ToString("D"),
                ConversationHandle = ch.ToString("D"),
                MessageSequenceNumber = 42,
                ServiceName = "svc",
                ContractName = "contract",
                RedeliveryAttempt = 2,
                LeaseExpiresUnixMs = leaseMs,
                ExpectsResponse = true,
            },
        };

        Assert.IsTrue(GrpcProtoMapper.TryToConsumeServerEvent(validDeliveryFrame, out ConsumeServerEvent? validEvent));
        Assert.AreEqual(ConsumeServerEventKind.Delivery, validEvent.Kind);
        Assert.IsNotNull(validEvent.Delivery);
        Assert.AreEqual("del-1", validEvent.Delivery.DeliveryId);
        Assert.IsTrue(validEvent.Delivery.ExpectsResponse);
        Assert.AreEqual(cg, validEvent.Delivery.BrokerInfo.ConversationGroupId);
        Assert.AreEqual(ch, validEvent.Delivery.BrokerInfo.ConversationHandle);
        Assert.AreEqual(42, validEvent.Delivery.BrokerInfo.MessageSequenceNumber);
        Assert.AreEqual("svc", validEvent.Delivery.BrokerInfo.ServiceName);
        Assert.AreEqual("contract", validEvent.Delivery.BrokerInfo.ContractName);
        Assert.AreEqual(2, validEvent.Delivery.BrokerInfo.RedeliveryAttempt);
        Assert.AreEqual(DateTimeOffset.FromUnixTimeMilliseconds(leaseMs), validEvent.Delivery.BrokerInfo.LeaseExpiresAt);

        var invalidGuidFrame = new ClientProto.ConsumeServerFrame
        {
            Delivery = new ClientProto.DeliveredMessage
            {
                DeliveryId = "del-2",
                EnvelopeJsonUtf8 = UnsafeByteOperations.UnsafeWrap(payload),
                ConversationGroupId = "not-a-guid",
                ConversationHandle = string.Empty,
                LeaseExpiresUnixMs = leaseMs,
            },
        };

        Assert.IsTrue(GrpcProtoMapper.TryToConsumeServerEvent(invalidGuidFrame, out ConsumeServerEvent? invalidGuidEvent));
        Assert.AreEqual(Guid.Empty, invalidGuidEvent.Delivery!.BrokerInfo.ConversationGroupId);
        Assert.AreEqual(Guid.Empty, invalidGuidEvent.Delivery.BrokerInfo.ConversationHandle);

        var drainingFrame = new ClientProto.ConsumeServerFrame
        {
            Draining = new ClientProto.ServerDraining { Reason = "maintenance" },
        };
        Assert.IsTrue(GrpcProtoMapper.TryToConsumeServerEvent(drainingFrame, out ConsumeServerEvent? drainingEvent));
        Assert.AreEqual(ConsumeServerEventKind.ServerDraining, drainingEvent.Kind);
        Assert.AreEqual("maintenance", drainingEvent.DrainingReason);

        var leaseExtendedFrame = new ClientProto.ConsumeServerFrame
        {
            LeaseExtended = new ClientProto.LeaseExtended { DeliveryId = "del-3", NewLeaseExpiresUnixMs = leaseMs + 5_000 },
        };
        Assert.IsTrue(GrpcProtoMapper.TryToConsumeServerEvent(leaseExtendedFrame, out ConsumeServerEvent? leaseEvent));
        Assert.AreEqual(ConsumeServerEventKind.LeaseExtended, leaseEvent.Kind);
        Assert.AreEqual("del-3", leaseEvent.DeliveryId);
        Assert.AreEqual(DateTimeOffset.FromUnixTimeMilliseconds(leaseMs + 5_000), leaseEvent.NewLeaseExpiresAt);

        Assert.IsFalse(GrpcProtoMapper.TryToConsumeServerEvent(new ClientProto.ConsumeServerFrame(), out ConsumeServerEvent? emptyEvent));
        Assert.IsNull(emptyEvent);
    }

    [TestMethod]
    public async Task GrpcBrokerConsumeStream_PropagatesCustomClientHostNameAndSupportsDefaultConstructor()
    {
        var writtenFramesCustom = new List<ClientProto.ConsumeClientFrame>();
        AsyncDuplexStreamingCall<ClientProto.ConsumeClientFrame, ClientProto.ConsumeServerFrame> customCall = CreateCall(writtenFramesCustom, []);
        await using var customStream = new GrpcBrokerConsumeStream(customCall, "custom-host-99");

        await customStream.SendSettlementAsync(
            new DeliverySettlementRequest(
                DeliveryId: "del-nack-custom",
                IsAck: false,
                NackAction: ClientNackAction.DeadLetter),
            TestContext.CancellationToken);

        Assert.HasCount(1, writtenFramesCustom);
        Assert.AreEqual("custom-host-99", writtenFramesCustom[0].Nack.ClientHostName);

        var writtenFramesDefault = new List<ClientProto.ConsumeClientFrame>();
        AsyncDuplexStreamingCall<ClientProto.ConsumeClientFrame, ClientProto.ConsumeServerFrame> defaultCall = CreateCall(writtenFramesDefault, []);
        await using var defaultStream = new GrpcBrokerConsumeStream(defaultCall);

        await defaultStream.SendSettlementAsync(
            new DeliverySettlementRequest(
                DeliveryId: "del-nack-default",
                IsAck: false,
                NackAction: ClientNackAction.Discard),
            TestContext.CancellationToken);

        Assert.HasCount(1, writtenFramesDefault);
        Assert.AreEqual(Environment.MachineName, writtenFramesDefault[0].Nack.ClientHostName);
    }

    [TestMethod]
    public async Task GrpcBrokerConsumeStream_ReadEventsAsync_StreamsKnownFramesAndSkipsEmpty()
    {
        ClientProto.ConsumeServerFrame[] serverFrames =
        [
            new ClientProto.ConsumeServerFrame(),
            new ClientProto.ConsumeServerFrame { Draining = new ClientProto.ServerDraining { Reason = "shutdown" } },
            new ClientProto.ConsumeServerFrame { LeaseExtended = new ClientProto.LeaseExtended { DeliveryId = "d-1", NewLeaseExpiresUnixMs = 1_000 } },
        ];

        AsyncDuplexStreamingCall<ClientProto.ConsumeClientFrame, ClientProto.ConsumeServerFrame> call = CreateCall([], serverFrames);
        await using var stream = new GrpcBrokerConsumeStream(call, "node-1");

        var events = new List<ConsumeServerEvent>();
        await foreach (ConsumeServerEvent evt in stream.ReadEventsAsync(TestContext.CancellationToken))
        {
            events.Add(evt);
        }

        Assert.HasCount(2, events);
        Assert.AreEqual(ConsumeServerEventKind.ServerDraining, events[0].Kind);
        Assert.AreEqual("shutdown", events[0].DrainingReason);
        Assert.AreEqual(ConsumeServerEventKind.LeaseExtended, events[1].Kind);
        Assert.AreEqual("d-1", events[1].DeliveryId);
    }

    [TestMethod]
    public async Task GrpcBrokerTransport_ConsolidatedUnaryRpcs_TranslateErrorsAndTraceHeaders()
    {
        StatusCode nextStatus = StatusCode.Unavailable;
        string nextDetail = "broker down";
        var recordedHeaders = new List<(string Path, bool HasTraceParent)>();

        using var handler = new StubGrpcHttpHandler(req =>
        {
            recordedHeaders.Add((req.RequestUri!.AbsolutePath, req.Headers.Contains(ServiceBrokerHeaders.TraceParent)));
            return CreateGrpcStatusResponse(nextStatus, nextDetail);
        });

        var options = new ServiceBrokerClientOptions
        {
            ServiceAddress = new Uri("http://localhost:5096"),
            ApplicationName = "unary-error-test",
            ConfigureGrpcChannel = ch => ch.HttpHandler = handler,
        };

        await using var transport = new GrpcBrokerTransport(options, TimeProvider.System);
        ClientEndpointRegistration endpoint = CreateEndpoint();
        var message = new OutgoingTransportMessage("orders", null, ["urn:cmd:v1"], Encoding.UTF8.GetBytes("{}"));
        var requestId = Guid.NewGuid();

        // Empty batch short-circuits without issuing RPCs
        await transport.SendBatchAsync([], TestContext.CancellationToken);
        await transport.PublishBatchAsync([], TestContext.CancellationToken);
        Assert.IsEmpty(recordedHeaders);

        // Unavailable across all 6 unary RPCs
        nextStatus = StatusCode.Unavailable;
        nextDetail = "unavailable-detail";
        await Assert.ThrowsExactlyAsync<BrokerUnavailableException>(() => transport.RegisterEndpointAsync(endpoint, TestContext.CancellationToken));
        await Assert.ThrowsExactlyAsync<BrokerUnavailableException>(() => transport.SendAsync(message, TestContext.CancellationToken));
        await Assert.ThrowsExactlyAsync<BrokerUnavailableException>(() => transport.SendBatchAsync([message], TestContext.CancellationToken));
        await Assert.ThrowsExactlyAsync<BrokerUnavailableException>(() => transport.PublishAsync(message, TestContext.CancellationToken));
        await Assert.ThrowsExactlyAsync<BrokerUnavailableException>(() => transport.PublishBatchAsync([message], TestContext.CancellationToken));
        await Assert.ThrowsExactlyAsync<BrokerUnavailableException>(() => transport.RequestAsync("billing", requestId, message.EnvelopeJsonUtf8, TimeSpan.FromSeconds(5), TestContext.CancellationToken));

        // InvalidArgument -> ServiceBrokerConfigurationException
        nextStatus = StatusCode.InvalidArgument;
        nextDetail = "bad-arg";
        await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(() => transport.SendAsync(message, TestContext.CancellationToken));

        // Arbitrary gRPC status (Internal) -> BrokerUnavailableException with [gRPC Internal: ...]
        nextStatus = StatusCode.Internal;
        nextDetail = "boom";
        BrokerUnavailableException internalEx = await Assert.ThrowsExactlyAsync<BrokerUnavailableException>(
            () => transport.PublishAsync(message, TestContext.CancellationToken));
        StringAssert.Contains(internalEx.Message, "[gRPC Internal: boom]");

        // DeadlineExceeded: non-Request -> BrokerUnavailableException; Request -> RequestTimeoutException
        nextStatus = StatusCode.DeadlineExceeded;
        nextDetail = "timed out";
        await Assert.ThrowsExactlyAsync<BrokerUnavailableException>(() => transport.SendAsync(message, TestContext.CancellationToken));

        RequestTimeoutException timeoutEx = await Assert.ThrowsExactlyAsync<RequestTimeoutException>(
            () => transport.RequestAsync("billing", requestId, message.EnvelopeJsonUtf8, TimeSpan.FromSeconds(7), TestContext.CancellationToken));
        Assert.AreEqual(requestId, timeoutEx.RequestMessageId);
        Assert.AreEqual(TimeSpan.FromSeconds(7), timeoutEx.Timeout);

        // Cancelled with caller token cancelled -> OperationCanceledException (including RequestAsync)
        using var cancelledCts = new CancellationTokenSource();
        await cancelledCts.CancelAsync();
        await Assert.ThrowsExactlyAsync<OperationCanceledException>(
            () => transport.RequestAsync("billing", requestId, message.EnvelopeJsonUtf8, TimeSpan.FromSeconds(5), cancelledCts.Token));

        // Success paths for PublishAsync & RequestAsync
        using var successHandler = new StubGrpcHttpHandler(req =>
            req.RequestUri!.AbsolutePath.EndsWith("/Publish", StringComparison.Ordinal)
                ? CreateGrpcMessageResponse(new ClientProto.PublishResponse { MessageId = "m-1", SubscriberCount = 3 })
                : CreateGrpcMessageResponse(new ClientProto.BrokerResponseMessage
                {
                    IsFault = false,
                    EnvelopeJsonUtf8 = UnsafeByteOperations.UnsafeWrap(Encoding.UTF8.GetBytes("{\"ok\":true}")),
                }));
        var successOptions = new ServiceBrokerClientOptions
        {
            ServiceAddress = new Uri("http://localhost:5095"),
            ApplicationName = "unary-success-test",
            ConfigureGrpcChannel = ch => ch.HttpHandler = successHandler,
        };
        await using var successTransport = new GrpcBrokerTransport(successOptions, TimeProvider.System);
        int subscribers = await successTransport.PublishAsync(message, TestContext.CancellationToken);
        Assert.AreEqual(3, subscribers);

        BrokerRequestTransportResponse rpcResp = await successTransport.RequestAsync(
            "billing",
            requestId,
            message.EnvelopeJsonUtf8,
            TimeSpan.FromSeconds(5),
            TestContext.CancellationToken);
        Assert.IsFalse(rpcResp.IsFault);
        Assert.AreEqual("{\"ok\":true}", Encoding.UTF8.GetString(rpcResp.EnvelopeJsonUtf8.Span));

        // RegisterEndpointAsync never sends traceparent even when Activity.Current is active; SendAsync does
        recordedHeaders.Clear();
        using var activity = new Activity("test-rpc").Start();
        await Assert.ThrowsExactlyAsync<BrokerUnavailableException>(() => transport.RegisterEndpointAsync(endpoint, TestContext.CancellationToken));
        await Assert.ThrowsExactlyAsync<BrokerUnavailableException>(() => transport.SendAsync(message, TestContext.CancellationToken));

        Assert.HasCount(2, recordedHeaders);
        Assert.IsFalse(recordedHeaders[0].HasTraceParent, "RegisterEndpointAsync must omit trace metadata.");
        Assert.IsTrue(recordedHeaders[1].HasTraceParent, "SendAsync must propagate traceparent when Activity.Current is set.");
    }

    [TestMethod]
    public void ServiceBrokerClientConfigurator_BuildSnapshot_IsIdempotentAcrossFormattersAndErrors()
    {
        var configurator = new ServiceBrokerClientConfigurator();
        configurator.UseBrokerService(o => o.ApplicationName = "idempotency-app");
        configurator.AddConsumer<Wave2OrderConsumer>();
        configurator.ReceiveEndpoint("manual-ep", ep =>
        {
            ep.ConcurrencyLimit = 4;
            ep.ConfigureConsumer<Wave2BillingConsumer>();
            ep.AddConsumeFilter<Wave2ConsumeFilter>();
        });
        configurator.ConfigureEndpoints();

        Assert.ThrowsExactly<ArgumentNullException>(() =>
            configurator.BuildSnapshot(null!, new KebabCaseEndpointNameFormatter()));
        Assert.ThrowsExactly<ArgumentNullException>(() =>
            configurator.BuildSnapshot(new MessageTypeRegistry(), null!));

        // First BuildSnapshot with KebabCaseEndpointNameFormatter
        ClientConfigurationSnapshot snap1 = configurator.BuildSnapshot(
            new MessageTypeRegistry(),
            new KebabCaseEndpointNameFormatter());
        Assert.HasCount(2, snap1.Endpoints);
        Assert.AreEqual("manual-ep", snap1.Endpoints[0].EndpointName);
        Assert.AreEqual("wave2-order", snap1.Endpoints[1].EndpointName);

        // Mid-build failure with invalid convention name must not mutate _endpoints
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            configurator.BuildSnapshot(new MessageTypeRegistry(), new InvalidEndpointNameFormatter()));

        // Second BuildSnapshot with a different prefix formatter produces clean independent names
        ClientConfigurationSnapshot snap2 = configurator.BuildSnapshot(
            new MessageTypeRegistry(),
            new PrefixEndpointNameFormatter("custom-"));
        Assert.HasCount(2, snap2.Endpoints);
        Assert.AreEqual("custom-wave2orderconsumer", snap2.Endpoints[0].EndpointName);
        Assert.AreEqual("manual-ep", snap2.Endpoints[1].EndpointName);
        Assert.HasCount(1, snap2.Endpoints[1].ConsumerBindings);
        Assert.AreEqual(typeof(Wave2BillingConsumer), snap2.Endpoints[1].ConsumerBindings[0].ConsumerType);
    }

    [TestMethod]
    public void ServiceBrokerClientConfigurator_BuildSnapshot_MergesConventionConsumerIntoExplicitEndpointWithoutMutatingSource()
    {
        var configurator = new ServiceBrokerClientConfigurator();
        configurator.UseBrokerService(o => o.ApplicationName = "merge-app");
        configurator.UseImmediateRetry(r => r.Immediate(2));
        configurator.AddConsumer<Wave2OrderConsumer>();
        configurator.ReceiveEndpoint("custom-wave2orderconsumer", ep =>
        {
            ep.ConcurrencyLimit = 6;
            ep.ReceiveBatchSize = 4;
            ep.ConfigureConsumer<Wave2BillingConsumer>();
            ep.UseImmediateRetry(r => r.Interval(3, TimeSpan.FromSeconds(2)));
        });
        configurator.ConfigureEndpoints();

        // First call merges Wave2OrderConsumer into cloned "custom-wave2orderconsumer"
        ClientConfigurationSnapshot mergedSnapshot = configurator.BuildSnapshot(
            new MessageTypeRegistry(),
            new PrefixEndpointNameFormatter("custom-"));

        Assert.HasCount(1, mergedSnapshot.Endpoints);
        ClientEndpointRegistration mergedEndpoint = mergedSnapshot.Endpoints[0];
        Assert.AreEqual("custom-wave2orderconsumer", mergedEndpoint.EndpointName);
        Assert.AreEqual(6, mergedEndpoint.ConcurrencyLimit);
        Assert.AreEqual(4, mergedEndpoint.ReceiveBatchSize);
        Assert.AreEqual(RetryPolicyKind.Interval, mergedEndpoint.ImmediateRetryPolicy.Kind);
        Assert.AreEqual(3, mergedEndpoint.ImmediateRetryPolicy.RetryLimit);
        Assert.HasCount(2, mergedEndpoint.ConsumerBindings);

        // Subsequent call with a different formatter proves the explicit endpoint was NOT mutated by the first merge
        ClientConfigurationSnapshot separateSnapshot = configurator.BuildSnapshot(
            new MessageTypeRegistry(),
            new KebabCaseEndpointNameFormatter());

        Assert.HasCount(2, separateSnapshot.Endpoints);
        Assert.HasCount(1, separateSnapshot.Endpoints[0].ConsumerBindings);
        Assert.AreEqual(typeof(Wave2BillingConsumer), separateSnapshot.Endpoints[0].ConsumerBindings[0].ConsumerType);
        Assert.AreEqual("wave2-order", separateSnapshot.Endpoints[1].EndpointName);
        Assert.HasCount(1, separateSnapshot.Endpoints[1].ConsumerBindings);
        Assert.AreEqual(typeof(Wave2OrderConsumer), separateSnapshot.Endpoints[1].ConsumerBindings[0].ConsumerType);
    }

    [TestMethod]
    public void ServiceBrokerClientConfigurator_RetryNoneOverrideAndApplicationNameFallback_WorkCorrectly()
    {
        var configurator = new ServiceBrokerClientConfigurator();
        configurator.UseImmediateRetry(r => r.Immediate(3));
        configurator.UseDelayedRedelivery(r => r.Intervals(TimeSpan.FromSeconds(5)));
        configurator.ReceiveEndpoint("ep-override-none", ep =>
        {
            ep.ConfigureConsumer<Wave2OrderConsumer>();
            ep.UseImmediateRetry(r => r.None());
            ep.UseDelayedRedelivery(r => r.None());
        });
        configurator.ReceiveEndpoint("ep-inherit-global", ep =>
        {
            ep.ConfigureConsumer<Wave2BillingConsumer>();
        });

        ClientConfigurationSnapshot snapshot = configurator.BuildSnapshot(
            new MessageTypeRegistry(),
            new KebabCaseEndpointNameFormatter());

        string expectedFallbackApp = Assembly.GetEntryAssembly()?.GetName().Name?.ToLowerInvariant()
            ?? ServiceBrokerClientDefaults.DefaultApplicationName;
        Assert.AreEqual(expectedFallbackApp, snapshot.Options.ApplicationName);
        Assert.IsFalse(string.IsNullOrWhiteSpace(snapshot.Options.ApplicationName));

        ClientEndpointRegistration inheritEp = snapshot.Endpoints.Single(e => e.EndpointName == "ep-inherit-global");
        Assert.IsTrue(inheritEp.ImmediateRetryPolicy.IsEnabled);
        Assert.AreEqual(3, inheritEp.ImmediateRetryPolicy.RetryLimit);
        Assert.IsTrue(inheritEp.DelayedRedeliveryPolicy.IsEnabled);

        ClientEndpointRegistration noneEp = snapshot.Endpoints.Single(e => e.EndpointName == "ep-override-none");
        Assert.AreEqual(RetryPolicyKind.None, noneEp.ImmediateRetryPolicy.Kind);
        Assert.IsFalse(noneEp.ImmediateRetryPolicy.IsEnabled);
        Assert.AreEqual(RetryPolicyKind.None, noneEp.DelayedRedeliveryPolicy.Kind);
        Assert.IsFalse(noneEp.DelayedRedeliveryPolicy.IsEnabled);

        // Explicit ApplicationName overrides fallback
        configurator.UseBrokerService(o => o.ApplicationName = "explicit-service-name");
        ClientConfigurationSnapshot explicitAppSnapshot = configurator.BuildSnapshot(
            new MessageTypeRegistry(),
            new KebabCaseEndpointNameFormatter());
        Assert.AreEqual("explicit-service-name", explicitAppSnapshot.Options.ApplicationName);
    }

    [TestMethod]
    public void ReceiveEndpointConfigurator_Clone_CreatesIndependentCopy()
    {
        var registered = new List<Type>();
        var original = new ReceiveEndpointConfigurator("orders", registered.Add)
        {
            ConcurrencyLimit = 5,
            ReceiveBatchSize = 10,
            ReceiveWaitTimeout = TimeSpan.FromSeconds(9),
            EnableNativePoisonMessageHandling = false,
            PoisonRollbackThreshold = 2,
            UnhandledMessagePolicy = UnhandledMessagePolicy.Discard,
            ExpiredMessagePolicy = ExpiredMessagePolicy.MoveToDeadLetter,
        };
        original.ConfigureConsumer<Wave2OrderConsumer>();
        original.AddConsumeFilter<Wave2ConsumeFilter>();
        original.UseImmediateRetry(r => r.Immediate(2));
        original.UseDelayedRedelivery(r => r.Intervals(TimeSpan.FromSeconds(2)));

        ReceiveEndpointConfigurator clone = original.Clone();
        clone.ConcurrencyLimit = 99;
        clone.AddConsumerType(typeof(Wave2BillingConsumer));
        clone.AddConsumeFilter<Wave2ConsumeFilter>();

        Assert.AreEqual(5, original.ConcurrencyLimit);
        Assert.HasCount(1, original.ConsumerTypes);
        Assert.HasCount(1, original.ConsumeFilterTypes);
        Assert.AreEqual(99, clone.ConcurrencyLimit);
        Assert.HasCount(2, clone.ConsumerTypes);
        Assert.HasCount(2, clone.ConsumeFilterTypes);
        Assert.AreEqual(original.ImmediateRetryPolicy, clone.ImmediateRetryPolicy);
        Assert.AreEqual(original.DelayedRedeliveryPolicy, clone.DelayedRedeliveryPolicy);
    }

    [TestMethod]
    public void ClientConfigurationValidator_ValidatesAllBoundsRegexDuplicatesAndConsumers()
    {
        // Options validation
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            ClientConfigurationValidator.ValidateOptions(new ServiceBrokerClientOptions { ServiceAddress = null! }));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            ClientConfigurationValidator.ValidateOptions(new ServiceBrokerClientOptions { MaxMessageSizeBytes = 0 }));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            ClientConfigurationValidator.ValidateOptions(new ServiceBrokerClientOptions { MaxBatchPayloadBytes = 0 }));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            ClientConfigurationValidator.ValidateOptions(new ServiceBrokerClientOptions { ShutdownTimeout = TimeSpan.Zero }));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            ClientConfigurationValidator.ValidateOptions(new ServiceBrokerClientOptions { DefaultRequestTimeout = TimeSpan.Zero }));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            ClientConfigurationValidator.ValidateOptions(new ServiceBrokerClientOptions { GrpcKeepAlivePingDelay = TimeSpan.Zero }));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            ClientConfigurationValidator.ValidateOptions(new ServiceBrokerClientOptions { GrpcKeepAlivePingTimeout = TimeSpan.Zero }));

        // Endpoint bounds validation
        ReceiveEndpointConfigurator validEp = new("valid-ep_1", static _ => { });
        ClientConfigurationValidator.ValidateEndpoint(validEp);

        ReceiveEndpointConfigurator badConcurrency = new("ep", static _ => { }) { ConcurrencyLimit = 0 };
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            ClientConfigurationValidator.ValidateEndpoint(badConcurrency));

        ReceiveEndpointConfigurator lowBatch = new("ep", static _ => { }) { ReceiveBatchSize = 0 };
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            ClientConfigurationValidator.ValidateEndpoint(lowBatch));

        ReceiveEndpointConfigurator highBatch = new("ep", static _ => { }) { ReceiveBatchSize = ServiceBrokerClientDefaults.MaxReceiveBatchSize + 1 };
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            ClientConfigurationValidator.ValidateEndpoint(highBatch));

        ReceiveEndpointConfigurator lowPoison = new("ep", static _ => { }) { PoisonRollbackThreshold = 0 };
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            ClientConfigurationValidator.ValidateEndpoint(lowPoison));

        ReceiveEndpointConfigurator highPoison = new("ep", static _ => { }) { PoisonRollbackThreshold = ServiceBrokerClientDefaults.SqlServerPoisonRollbackLimit };
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            ClientConfigurationValidator.ValidateEndpoint(highPoison));

        ReceiveEndpointConfigurator badTimeout = new("ep", static _ => { }) { ReceiveWaitTimeout = TimeSpan.Zero };
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            ClientConfigurationValidator.ValidateEndpoint(badTimeout));

        // Endpoint name regex validation
        ClientConfigurationValidator.ValidateEndpointName("a");
        ClientConfigurationValidator.ValidateEndpointName("orders_v1-ep");
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => ClientConfigurationValidator.ValidateEndpointName(null));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => ClientConfigurationValidator.ValidateEndpointName(" "));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => ClientConfigurationValidator.ValidateEndpointName("Orders"));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => ClientConfigurationValidator.ValidateEndpointName("-orders"));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => ClientConfigurationValidator.ValidateEndpointName(new string('a', 65)));

        // Case-insensitive duplicate ReceiveEndpoint check
        var configurator = new ServiceBrokerClientConfigurator();
        configurator.ReceiveEndpoint("orders-ep", static _ => { });
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            configurator.ReceiveEndpoint("ORDERS-EP", static _ => { }));

        // Consumer type validation
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            ClientConfigurationValidator.ValidateAndGetConsumedMessageTypes(typeof(DummyConsumer)));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            ClientConfigurationValidator.ValidateAndGetConsumedMessageTypes(typeof(AbstractWave2Consumer)));
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            ClientConfigurationValidator.ValidateAndGetConsumedMessageTypes(typeof(IWave2ConsumerInterface)));

        List<Type> consumed = ClientConfigurationValidator.ValidateAndGetConsumedMessageTypes(typeof(Wave2OrderConsumer));
        Assert.HasCount(1, consumed);
        Assert.AreEqual(typeof(DummyMessageA), consumed[0]);

        // AddConsumers(Assembly) filters to concrete non-abstract consumers only
        var scanCfg = new ServiceBrokerClientConfigurator();
        scanCfg.AddConsumers(typeof(ClientTransportAndConfiguratorSplitUnitTests).Assembly);
        Assert.Contains(typeof(Wave2OrderConsumer), scanCfg.RegisteredConsumerTypes);
        Assert.Contains(typeof(Wave2BillingConsumer), scanCfg.RegisteredConsumerTypes);
        Assert.DoesNotContain(typeof(AbstractWave2Consumer), scanCfg.RegisteredConsumerTypes);
        Assert.DoesNotContain(typeof(IWave2ConsumerInterface), scanCfg.RegisteredConsumerTypes);
        Assert.DoesNotContain(typeof(DummyConsumer), scanCfg.RegisteredConsumerTypes);
    }

    private static AsyncDuplexStreamingCall<ClientProto.ConsumeClientFrame, ClientProto.ConsumeServerFrame> CreateCall(
        List<ClientProto.ConsumeClientFrame> writtenFrames,
        ClientProto.ConsumeServerFrame[] serverFrames) =>
        new(
            new RecordingClientStreamWriter(writtenFrames),
            new ArrayServerStreamReader(serverFrames),
            Task.FromResult(new Metadata()),
            static () => Status.DefaultSuccess,
            static () => new Metadata(),
            static () => { });

    private static HttpResponseMessage CreateGrpcStatusResponse(StatusCode statusCode, string detail)
    {
        var response = new HttpResponseMessage(HttpStatusCode.OK)
        {
            Version = HttpVersion.Version20,
            Content = new ByteArrayContent([]),
        };
        response.Content.Headers.ContentType = new MediaTypeHeaderValue("application/grpc");
        response.TrailingHeaders.Add("grpc-status", ((int)statusCode).ToString(CultureInfo.InvariantCulture));
        response.TrailingHeaders.Add("grpc-message", detail);
        return response;
    }

    private static HttpResponseMessage CreateGrpcMessageResponse(IMessage message)
    {
        byte[] payload = message.ToByteArray();
        byte[] framed = new byte[5 + payload.Length];
        framed[0] = 0;
        framed[1] = (byte)(payload.Length >> 24);
        framed[2] = (byte)(payload.Length >> 16);
        framed[3] = (byte)(payload.Length >> 8);
        framed[4] = (byte)payload.Length;
        payload.CopyTo(framed, 5);

        var response = new HttpResponseMessage(HttpStatusCode.OK)
        {
            Version = HttpVersion.Version20,
            Content = new ByteArrayContent(framed),
        };
        response.Content.Headers.ContentType = new MediaTypeHeaderValue("application/grpc");
        response.TrailingHeaders.Add("grpc-status", "0");
        return response;
    }

    private static ClientEndpointRegistration CreateEndpoint() =>
        new(
            EndpointName: "orders",
            ConcurrencyLimit: 1,
            ReceiveBatchSize: 1,
            ReceiveWaitTimeout: TimeSpan.FromSeconds(5),
            EnableNativePoisonMessageHandling: true,
            PoisonRollbackThreshold: 3,
            UnhandledMessagePolicy: UnhandledMessagePolicy.MoveToDeadLetter,
            ExpiredMessagePolicy: ExpiredMessagePolicy.Discard,
            ConsumerBindings: [],
            EndpointConsumeFilterTypes: [],
            ImmediateRetryPolicy: RetryPolicyDefinition.Disabled,
            DelayedRedeliveryPolicy: RetryPolicyDefinition.Disabled);

    private sealed class StubGrpcHttpHandler(Func<HttpRequestMessage, HttpResponseMessage> responder) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken) =>
            cancellationToken.IsCancellationRequested
                ? Task.FromCanceled<HttpResponseMessage>(cancellationToken)
                : Task.FromResult(responder(request));
    }

    private sealed class RecordingClientStreamWriter(List<ClientProto.ConsumeClientFrame> frames) : IClientStreamWriter<ClientProto.ConsumeClientFrame>
    {
        public WriteOptions? WriteOptions { get; set; }

        public Task CompleteAsync() => Task.CompletedTask;

        public Task WriteAsync(ClientProto.ConsumeClientFrame message)
        {
            frames.Add(message);
            return Task.CompletedTask;
        }

        public Task WriteAsync(ClientProto.ConsumeClientFrame message, CancellationToken cancellationToken) => WriteAsync(message);
    }

    private sealed class ArrayServerStreamReader(ClientProto.ConsumeServerFrame[] frames) : IAsyncStreamReader<ClientProto.ConsumeServerFrame>
    {
        private int _index = -1;

        public ClientProto.ConsumeServerFrame Current => _index >= 0 && _index < frames.Length ? frames[_index] : null!;

        public Task<bool> MoveNext(CancellationToken cancellationToken)
        {
            _index++;
            return Task.FromResult(_index < frames.Length);
        }
    }

    private sealed class DummyConsumer;

    private sealed class DummyMessageA;

    private sealed class DummyMessageB;

    private sealed class Wave2OrderConsumer : IConsumer<DummyMessageA>
    {
        public Task ConsumeAsync(ConsumeContext<DummyMessageA> context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class Wave2BillingConsumer : IConsumer<DummyMessageB>
    {
        public Task ConsumeAsync(ConsumeContext<DummyMessageB> context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private abstract class AbstractWave2Consumer : IConsumer<DummyMessageA>
    {
        public abstract Task ConsumeAsync(ConsumeContext<DummyMessageA> context, CancellationToken cancellationToken = default);
    }

    private interface IWave2ConsumerInterface : IConsumer<DummyMessageA>;

    private sealed class Wave2ConsumeFilter : IConsumeFilter
    {
        public Task InvokeAsync(
            ConsumeContext context,
            Func<ConsumeContext, CancellationToken, Task> next,
            CancellationToken cancellationToken = default) =>
            next(context, cancellationToken);
    }

    private sealed class PrefixEndpointNameFormatter(string prefix) : IEndpointNameFormatter
    {
        public string FormatEndpointName(Type consumerType) =>
            $"{prefix}{consumerType.Name.ToLowerInvariant()}";
    }

    private sealed class InvalidEndpointNameFormatter : IEndpointNameFormatter
    {
        public string FormatEndpointName(Type consumerType) => "INVALID UPPERCASE NAME!";
    }
}
