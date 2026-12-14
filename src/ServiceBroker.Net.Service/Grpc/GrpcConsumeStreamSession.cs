using System.Runtime.CompilerServices;
using Google.Protobuf;
using Grpc.Core;
using ServiceBroker.Net.Protocol.V1;
using ServiceBroker.Net.Service.Broker;

namespace ServiceBroker.Net.Service.Grpc;

/// <summary>
/// gRPC bidirectional streaming implementation of <see cref="IConsumeDeliverySession"/>.
/// </summary>
internal sealed class GrpcConsumeStreamSession : IConsumeDeliverySession
{
    private readonly IAsyncStreamReader<ConsumeClientFrame> _requestStream;
    private readonly IServerStreamWriter<ConsumeServerFrame> _responseStream;
    private readonly SemaphoreSlim _writeLock = new(1, 1);

    private GrpcConsumeStreamSession(
        IAsyncStreamReader<ConsumeClientFrame> requestStream,
        IServerStreamWriter<ConsumeServerFrame> responseStream,
        ConsumeSessionInit init)
    {
        _requestStream = requestStream;
        _responseStream = responseStream;
        Init = init;
    }

    public ConsumeSessionInit Init { get; }

    public static async Task<GrpcConsumeStreamSession?> AcceptAsync(
        IAsyncStreamReader<ConsumeClientFrame> requestStream,
        IServerStreamWriter<ConsumeServerFrame> responseStream,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(requestStream);
        ArgumentNullException.ThrowIfNull(responseStream);

        if (!await requestStream.MoveNext(cancellationToken).ConfigureAwait(false))
        {
            return null;
        }

        ConsumeClientFrame firstFrame = requestStream.Current;
        if (firstFrame.FrameCase != ConsumeClientFrame.FrameOneofCase.Init || firstFrame.Init is null)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "First ConsumeStream frame must be ConsumeStreamInit."));
        }

        ConsumeStreamInit wireInit = firstFrame.Init;
        var init = new ConsumeSessionInit(
            EndpointName: wireInit.EndpointName,
            InitialCredits: wireInit.InitialCredits,
            ReceiveBatchSize: wireInit.ReceiveBatchSize,
            ClientInstanceId: wireInit.ClientInstanceId,
            ApplicationName: wireInit.ApplicationName);

        return new GrpcConsumeStreamSession(requestStream, responseStream, init);
    }

    public async IAsyncEnumerable<ConsumeClientEvent> ReadClientEventsAsync(
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        while (await _requestStream.MoveNext(cancellationToken).ConfigureAwait(false))
        {
            ConsumeClientEvent? mapped = MapClientFrame(_requestStream.Current);
            if (mapped is not null)
            {
                yield return mapped;
            }
        }
    }

    public Task SendDeliveryAsync(DeliveredBrokerMessage delivery, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(delivery);

        var frame = new ConsumeServerFrame
        {
            Delivery = new DeliveredMessage
            {
                DeliveryId = delivery.DeliveryId,
                EnvelopeJsonUtf8 = UnsafeByteOperations.UnsafeWrap(delivery.EnvelopeJsonUtf8),
                ConversationGroupId = delivery.ConversationGroupId.ToString("D"),
                ConversationHandle = delivery.ConversationHandle.ToString("D"),
                MessageSequenceNumber = delivery.MessageSequenceNumber,
                ServiceName = delivery.ServiceName,
                ContractName = delivery.ContractName,
                RedeliveryAttempt = delivery.RedeliveryAttempt,
                LeaseExpiresUnixMs = delivery.LeaseExpiresAt.ToUnixTimeMilliseconds(),
                ExpectsResponse = delivery.ExpectsResponse,
            },
        };

        return WriteFrameAsync(frame, cancellationToken);
    }

    public async Task SendLeaseExtendedAsync(
        string deliveryId,
        DateTimeOffset newLeaseExpiresAt,
        CancellationToken cancellationToken)
    {
        var frame = new ConsumeServerFrame
        {
            LeaseExtended = new LeaseExtended
            {
                DeliveryId = deliveryId,
                NewLeaseExpiresUnixMs = newLeaseExpiresAt.ToUnixTimeMilliseconds(),
            },
        };

        try
        {
            await WriteFrameAsync(frame, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is OperationCanceledException or InvalidOperationException or IOException or RpcException or ObjectDisposedException)
        {
            // Stream already closing or disposed concurrently.
        }
    }

    public async Task TrySendDrainingAsync(string reason, CancellationToken cancellationToken)
    {
        var frame = new ConsumeServerFrame
        {
            Draining = new ServerDraining { Reason = reason },
        };

        try
        {
            await WriteFrameAsync(frame, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is OperationCanceledException or InvalidOperationException or IOException or RpcException or ObjectDisposedException)
        {
            // Stream already closed.
        }
    }

    public void Dispose() => _writeLock.Dispose();

    private static ConsumeClientEvent? MapClientFrame(ConsumeClientFrame frame) => frame.FrameCase switch
    {
        ConsumeClientFrame.FrameOneofCase.Credits when frame.Credits is not null =>
            new ConsumeClientEvent(ConsumeClientEventKind.Credits, AdditionalCredits: frame.Credits.AdditionalCredits),
        ConsumeClientFrame.FrameOneofCase.Ack when frame.Ack is not null =>
            new ConsumeClientEvent(ConsumeClientEventKind.Ack, DeliveryId: frame.Ack.DeliveryId, Ack: MapAck(frame.Ack)),
        ConsumeClientFrame.FrameOneofCase.Nack when frame.Nack is not null =>
            new ConsumeClientEvent(ConsumeClientEventKind.Nack, DeliveryId: frame.Nack.DeliveryId, Nack: MapNack(frame.Nack)),
        ConsumeClientFrame.FrameOneofCase.Heartbeat when frame.Heartbeat is not null =>
            new ConsumeClientEvent(ConsumeClientEventKind.Heartbeat, DeliveryId: frame.Heartbeat.DeliveryId),
        ConsumeClientFrame.FrameOneofCase.Drain =>
            new ConsumeClientEvent(ConsumeClientEventKind.Drain),
        _ => null,
    };

    private static DeliveryAckPayload MapAck(DeliveryAck ack)
    {
        DownstreamSendItem[] sends = ack.DownstreamSends.Count == 0
            ? []
            : [.. ack.DownstreamSends.Select(static s => new DownstreamSendItem(
                s.EndpointName,
                string.IsNullOrEmpty(s.PartitionKey) ? null : s.PartitionKey,
                s.EnvelopeJsonUtf8.Memory))];

        DownstreamPublishItem[] publishes = ack.DownstreamPublishes.Count == 0
            ? []
            : [.. ack.DownstreamPublishes.Select(static p => new DownstreamPublishItem(
                p.MessageTypes,
                string.IsNullOrEmpty(p.PartitionKey) ? null : p.PartitionKey,
                p.EnvelopeJsonUtf8.Memory))];

        return new DeliveryAckPayload(
            ack.DeliveryId,
            sends,
            publishes,
            ack.ResponseEnvelopeJsonUtf8.Memory);
    }

    private static DeliveryNackPayload MapNack(DeliveryNack nack) =>
        new(
            DeliveryId: nack.DeliveryId,
            Action: MapNackAction(nack.Action),
            ExceptionType: nack.ExceptionType,
            FaultMessage: nack.FaultMessage,
            FaultErrorCode: nack.FaultErrorCode,
            DelaySeconds: nack.DelaySeconds,
            RetryAttempts: nack.RetryAttempts,
            DeadLetterReason: nack.DeadLetterReason,
            StackTrace: nack.StackTrace,
            ClientHostName: nack.ClientHostName);

    private static DeliveryNackAction MapNackAction(NackAction action) => action switch
    {
        NackAction.DelayedRedelivery => DeliveryNackAction.DelayedRedelivery,
        NackAction.RequestFault => DeliveryNackAction.RequestFault,
        NackAction.Discard => DeliveryNackAction.Discard,
        _ => DeliveryNackAction.DeadLetter,
    };

    private async Task WriteFrameAsync(ConsumeServerFrame frame, CancellationToken cancellationToken)
    {
        await _writeLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await _responseStream.WriteAsync(frame, cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _writeLock.Release();
        }
    }
}
