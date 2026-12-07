using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using Grpc.Core;
using Microsoft.Data.SqlClient;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Protocol.V1;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Infrastructure;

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
    private readonly TimeProvider _timeProvider;

    public BrokerGrpcService(
        BrokerEngine engine,
        EndpointReceiveCoordinator receiveCoordinator,
        ReplyEndpointManager replyManager,
        IMessageSerializer serializer,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(engine);
        ArgumentNullException.ThrowIfNull(receiveCoordinator);
        ArgumentNullException.ThrowIfNull(replyManager);
        ArgumentNullException.ThrowIfNull(serializer);

        _engine = engine;
        _receiveCoordinator = receiveCoordinator;
        _replyManager = replyManager;
        _serializer = serializer;
        _timeProvider = timeProvider ?? TimeProvider.System;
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
        catch (Exception ex) when (TryMapToRpcException(ex, out RpcException? rpcEx))
        {
            throw rpcEx;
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
        catch (Exception ex) when (TryMapToRpcException(ex, out RpcException? rpcEx))
        {
            throw rpcEx;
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
        catch (Exception ex) when (TryMapToRpcException(ex, out RpcException? rpcEx))
        {
            throw rpcEx;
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
        catch (Exception ex) when (TryMapToRpcException(ex, out RpcException? rpcEx))
        {
            throw rpcEx;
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
        catch (Exception ex) when (TryMapToRpcException(ex, out RpcException? rpcEx))
        {
            throw rpcEx;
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

        MessageEnvelope? requestEnvelope = null;
        try
        {
            requestEnvelope = _serializer.DeserializeEnvelope(request.EnvelopeJsonUtf8.Memory);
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
        catch (RequestFaultException faultEx)
        {
            BrokerRequestResult faultResult = CreateRequestFaultResult(requestEnvelope, faultEx);
            return new BrokerResponseMessage
            {
                IsFault = faultResult.IsFault,
                EnvelopeJsonUtf8 = Google.Protobuf.UnsafeByteOperations.UnsafeWrap(faultResult.EnvelopeJsonUtf8),
            };
        }
        catch (Exception ex) when (TryMapToRpcException(ex, out RpcException? rpcEx))
        {
            throw rpcEx;
        }
    }

    public override async Task ConsumeStream(
        IAsyncStreamReader<ConsumeClientFrame> requestStream,
        IServerStreamWriter<ConsumeServerFrame> responseStream,
        ServerCallContext context)
    {
        try
        {
            await _receiveCoordinator
                .RunStreamSessionAsync(requestStream, responseStream, context.CancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception ex) when (TryMapToRpcException(ex, out RpcException? rpcEx))
        {
            throw rpcEx;
        }
    }

    internal static RpcException? MapToRpcException(Exception exception) => exception switch
    {
        RequestTimeoutException => new RpcException(new Status(StatusCode.DeadlineExceeded, exception.Message)),
        ServiceBrokerConfigurationException or MessageTooLargeException or MessageSerializationException =>
            new RpcException(new Status(StatusCode.InvalidArgument, exception.Message)),
        TopologyValidationException or IncompatibleSchemaVersionException or ServiceBrokerNotEnabledException or ServiceBrokerUnsupportedEngineException =>
            new RpcException(new Status(StatusCode.FailedPrecondition, exception.Message)),
        SqlException sqlEx when SqlTransientErrorDetector.IsTransient(sqlEx) =>
            new RpcException(new Status(StatusCode.Unavailable, SensitiveDataRedactor.ScrubSecrets(sqlEx.Message))),
        _ => null,
    };

    internal BrokerRequestResult CreateRequestFaultResult(MessageEnvelope? requestEnvelope, RequestFaultException faultEx) =>
        new(IsFault: true, BuildRequestFaultEnvelopeBytes(requestEnvelope, faultEx));

    private ReadOnlyMemory<byte> BuildRequestFaultEnvelopeBytes(MessageEnvelope? requestEnvelope, RequestFaultException faultEx)
    {
        const int maxFaultMessageLength = 2_048;

        DateTimeOffset now = _timeProvider.GetUtcNow();
        string scrubbedMessage = SensitiveDataRedactor.ScrubSecrets(faultEx.RemoteMessage);
        if (scrubbedMessage.Length > maxFaultMessageLength)
        {
            scrubbedMessage = scrubbedMessage[..maxFaultMessageLength];
        }

        var faultPayload = new RequestFaultPayload(
            faultEx.RequestMessageId,
            now,
            faultEx.RemoteExceptionType,
            scrubbedMessage,
            faultEx.ErrorCode);

        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
        {
            [ServiceBrokerHeaders.MessageKind] = "fault",
            [ServiceBrokerHeaders.FaultExceptionType] = faultEx.RemoteExceptionType,
            [ServiceBrokerHeaders.FaultMessage] = scrubbedMessage,
        };

        var faultEnvelope = new MessageEnvelope
        {
            EnvelopeVersion = "1.0",
            MessageId = Guid.CreateVersion7(),
            MessageType = ReplyEndpointManager.RequestFaultMessageTypeUrn,
            MessageTypes = [ReplyEndpointManager.RequestFaultMessageTypeUrn],
            SchemaVersion = 1,
            CorrelationId = requestEnvelope?.CorrelationId ?? faultEx.RequestMessageId,
            CausationId = faultEx.RequestMessageId,
            ConversationId = requestEnvelope?.ConversationId,
            SentAt = now,
            SourceService = _replyManager.ReplyServiceUri ?? _engine.CurrentModel.BusInitiatorServiceUri,
            DestinationService = requestEnvelope?.ResponseService,
            ContentType = _serializer.ContentType,
            Headers = headers,
            Payload = _serializer.SerializePayload(faultPayload, typeof(RequestFaultPayload)),
        };

        return _serializer.SerializeEnvelope(faultEnvelope);
    }

    private static bool TryMapToRpcException(Exception exception, [NotNullWhen(true)] out RpcException? rpcException)
    {
        rpcException = MapToRpcException(exception);
        return rpcException is not null;
    }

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
