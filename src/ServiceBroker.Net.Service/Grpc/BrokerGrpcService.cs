using System.Diagnostics;
using Grpc.Core;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Protocol.V1;
using ServiceBroker.Net.Service.Broker;

namespace ServiceBroker.Net.Service.Grpc;

/// <summary>
/// gRPC server implementation of <c>servicebroker.v1.BrokerService</c> (<c>ADR-011</c>, <c>SPEC-05</c> Section 8).
/// </summary>
internal sealed class BrokerGrpcService : BrokerService.BrokerServiceBase
{
    private readonly BrokerEngine _engine;
    private readonly EndpointReceiveCoordinator _receiveCoordinator;
    private readonly ReplyEndpointManager _replyManager;
    private readonly IMessageSerializer _serializer;

    public BrokerGrpcService(
        BrokerEngine engine,
        EndpointReceiveCoordinator receiveCoordinator,
        ReplyEndpointManager replyManager,
        IMessageSerializer serializer)
    {
        ArgumentNullException.ThrowIfNull(engine);
        ArgumentNullException.ThrowIfNull(receiveCoordinator);
        ArgumentNullException.ThrowIfNull(replyManager);
        ArgumentNullException.ThrowIfNull(serializer);

        _engine = engine;
        _receiveCoordinator = receiveCoordinator;
        _replyManager = replyManager;
        _serializer = serializer;
    }

    public override async Task<RegisterEndpointResponse> RegisterEndpoint(
        RegisterEndpointRequest request,
        ServerCallContext context)
    {
        try
        {
            Topology.EndpointTopologyModel endpoint = await _engine.RegisterEndpointAsync(
                request.EndpointName,
                request.EnableNativePoisonHandling,
                context.CancellationToken).ConfigureAwait(false);

            if (request.PoisonRollbackThreshold > 0)
            {
                _receiveCoordinator.SetPoisonRollbackThreshold(endpoint.EndpointName, request.PoisonRollbackThreshold);
            }

            if (request.SubscribedMessageTypes.Count > 0)
            {
                await _engine.Subscriptions.UpsertSubscriptionsAsync(
                    _engine.CurrentModel.SchemaName,
                    endpoint.ServiceUri,
                    endpoint.EndpointName,
                    request.SubscribedMessageTypes,
                    context.CancellationToken).ConfigureAwait(false);
            }

            return new RegisterEndpointResponse
            {
                ProvisionedOrValidated = true,
                ServiceInstanceId = _engine.ServiceInstanceId,
            };
        }
        catch (ServiceBrokerConfigurationException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
        catch (TopologyValidationException ex)
        {
            throw new RpcException(new Status(StatusCode.FailedPrecondition, ex.Message));
        }
        catch (ServiceBrokerNotEnabledException ex)
        {
            throw new RpcException(new Status(StatusCode.FailedPrecondition, ex.Message));
        }
        catch (ServiceBrokerUnsupportedEngineException ex)
        {
            throw new RpcException(new Status(StatusCode.FailedPrecondition, ex.Message));
        }
    }

    public override async Task<SendResponse> Send(SendRequest request, ServerCallContext context)
    {
        if (request.Message is null)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "SendRequest.Message is required."));
        }

        try
        {
            ReadOnlyMemory<byte> bytes = request.Message.EnvelopeJsonUtf8.Memory;
            MessageEnvelope envelope = _serializer.DeserializeEnvelope(bytes);
            ActivityContext? grpcParent = ExtractGrpcTraceContext(context.RequestHeaders);
            using Activity? activity = ServiceBrokerDiagnostics.StartServiceIngestActivity(
                "send",
                request.Message.EndpointName,
                envelope,
                grpcParent,
                bytes.Length);

            string? partitionKey = string.IsNullOrEmpty(request.Message.PartitionKey)
                ? null
                : request.Message.PartitionKey;

            await _engine.SendAsync(
                request.Message.EndpointName,
                bytes,
                partitionKey,
                context.CancellationToken).ConfigureAwait(false);

            ServiceBrokerMetrics.RecordMessageSent(request.Message.EndpointName, "service");
            return new SendResponse { MessageId = envelope.MessageId.ToString("D") };
        }
        catch (ServiceBrokerConfigurationException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
        catch (MessageTooLargeException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
        catch (MessageSerializationException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
    }

    public override async Task<SendBatchResponse> SendBatch(SendBatchRequest request, ServerCallContext context)
    {
        try
        {
            var items = new List<(string EndpointName, ReadOnlyMemory<byte> EnvelopeUtf8Bytes, string? PartitionKey)>(request.Messages.Count);
            var response = new SendBatchResponse();

            foreach (OutgoingMessage msg in request.Messages)
            {
                ReadOnlyMemory<byte> bytes = msg.EnvelopeJsonUtf8.Memory;
                MessageEnvelope envelope = _serializer.DeserializeEnvelope(bytes);
                string? partitionKey = string.IsNullOrEmpty(msg.PartitionKey) ? null : msg.PartitionKey;
                items.Add((msg.EndpointName, bytes, partitionKey));
                response.MessageIds.Add(envelope.MessageId.ToString("D"));
            }

            await _engine.SendBatchAsync(items, context.CancellationToken).ConfigureAwait(false);
            foreach ((string endpointName, _, _) in items)
            {
                ServiceBrokerMetrics.RecordMessageSent(endpointName, "service");
            }

            return response;
        }
        catch (ServiceBrokerConfigurationException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
        catch (MessageTooLargeException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
        catch (MessageSerializationException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
    }

    public override async Task<PublishResponse> Publish(PublishRequest request, ServerCallContext context)
    {
        if (request.Message is null)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "PublishRequest.Message is required."));
        }

        try
        {
            ReadOnlyMemory<byte> bytes = request.Message.EnvelopeJsonUtf8.Memory;
            MessageEnvelope envelope = _serializer.DeserializeEnvelope(bytes);
            ActivityContext? grpcParent = ExtractGrpcTraceContext(context.RequestHeaders);
            using Activity? activity = ServiceBrokerDiagnostics.StartServiceIngestActivity(
                "publish",
                envelope.MessageType,
                envelope,
                grpcParent,
                bytes.Length);

            IReadOnlyList<string> messageTypes = request.Message.MessageTypes.Count > 0
                ? request.Message.MessageTypes
                : envelope.MessageTypes;
            string? partitionKey = string.IsNullOrEmpty(request.Message.PartitionKey)
                ? null
                : request.Message.PartitionKey;

            int subscriberCount = await _engine.PublishAsync(
                messageTypes,
                bytes,
                partitionKey,
                context.CancellationToken).ConfigureAwait(false);

            ServiceBrokerMetrics.RecordMessagePublished(envelope.MessageType, "service");
            return new PublishResponse
            {
                MessageId = envelope.MessageId.ToString("D"),
                SubscriberCount = subscriberCount,
            };
        }
        catch (ServiceBrokerConfigurationException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
        catch (MessageTooLargeException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
        catch (MessageSerializationException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
    }

    public override async Task<PublishBatchResponse> PublishBatch(PublishBatchRequest request, ServerCallContext context)
    {
        try
        {
            var items = new List<(IReadOnlyList<string> MessageTypes, ReadOnlyMemory<byte> EnvelopeUtf8Bytes, string? PartitionKey)>(request.Messages.Count);
            var response = new PublishBatchResponse();

            foreach (OutgoingMessage msg in request.Messages)
            {
                ReadOnlyMemory<byte> bytes = msg.EnvelopeJsonUtf8.Memory;
                MessageEnvelope envelope = _serializer.DeserializeEnvelope(bytes);
                IReadOnlyList<string> messageTypes = msg.MessageTypes.Count > 0 ? msg.MessageTypes : envelope.MessageTypes;
                string? partitionKey = string.IsNullOrEmpty(msg.PartitionKey) ? null : msg.PartitionKey;
                items.Add((messageTypes, bytes, partitionKey));
                response.MessageIds.Add(envelope.MessageId.ToString("D"));
            }

            await _engine.PublishBatchAsync(items, context.CancellationToken).ConfigureAwait(false);
            foreach ((IReadOnlyList<string> messageTypes, _, _) in items)
            {
                string primaryType = messageTypes.Count > 0 ? messageTypes[0] : "unknown";
                ServiceBrokerMetrics.RecordMessagePublished(primaryType, "service");
            }

            return response;
        }
        catch (ServiceBrokerConfigurationException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
        catch (MessageTooLargeException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
        catch (MessageSerializationException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
    }

    public override async Task<BrokerResponseMessage> Request(BrokerRequestMessage request, ServerCallContext context)
    {
        if (request.EnvelopeJsonUtf8.IsEmpty)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "BrokerRequestMessage.EnvelopeJsonUtf8 is required."));
        }

        TimeSpan timeout = request.TimeoutMs > 0
            ? TimeSpan.FromMilliseconds(request.TimeoutMs)
            : TimeSpan.FromSeconds(30);

        try
        {
            MessageEnvelope requestEnvelope = _serializer.DeserializeEnvelope(request.EnvelopeJsonUtf8.Memory);
            ActivityContext? grpcParent = ExtractGrpcTraceContext(context.RequestHeaders);
            string destination = string.IsNullOrWhiteSpace(request.DestinationEndpoint)
                ? requestEnvelope.MessageType
                : request.DestinationEndpoint;
            using Activity? activity = ServiceBrokerDiagnostics.StartServiceIngestActivity(
                "request",
                destination,
                requestEnvelope,
                grpcParent,
                request.EnvelopeJsonUtf8.Length);

            BrokerRequestResult result = await _replyManager.SendRequestAsync(
                string.IsNullOrWhiteSpace(request.DestinationEndpoint) ? null : request.DestinationEndpoint,
                request.EnvelopeJsonUtf8.Memory,
                timeout,
                context.CancellationToken).ConfigureAwait(false);

            ServiceBrokerMetrics.RecordMessageSent(destination, "service");
            return new BrokerResponseMessage
            {
                IsFault = result.IsFault,
                EnvelopeJsonUtf8 = Google.Protobuf.UnsafeByteOperations.UnsafeWrap(result.EnvelopeJsonUtf8),
            };
        }
        catch (RequestTimeoutException ex)
        {
            throw new RpcException(new Status(StatusCode.DeadlineExceeded, ex.Message));
        }
        catch (ServiceBrokerConfigurationException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
        catch (MessageTooLargeException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
        catch (MessageSerializationException ex)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, ex.Message));
        }
    }

    public override Task ConsumeStream(
        IAsyncStreamReader<ConsumeClientFrame> requestStream,
        IServerStreamWriter<ConsumeServerFrame> responseStream,
        ServerCallContext context) =>
        _receiveCoordinator.RunStreamSessionAsync(requestStream, responseStream, context.CancellationToken);

    private static ActivityContext? ExtractGrpcTraceContext(Metadata? headers)
    {
        if (headers is null || headers.Count == 0)
        {
            return null;
        }

        string? traceParent = headers.GetValue(ServiceBrokerHeaders.TraceParent);
        string? traceState = headers.GetValue(ServiceBrokerHeaders.TraceState);
        return ServiceBrokerDiagnostics.TryParseTraceContext(traceParent, traceState, out ActivityContext extracted)
            ? extracted
            : null;
    }
}
