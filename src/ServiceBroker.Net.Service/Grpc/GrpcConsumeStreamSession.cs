using System.Runtime.CompilerServices;
using Google.Protobuf;
using Grpc.Core;
using ServiceBroker.Net.Protocol.V1;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Security;

namespace ServiceBroker.Net.Service.Grpc;

/// <summary>
/// gRPC bidirectional streaming implementation of <see cref="IConsumeDeliverySession"/>.
/// </summary>
internal sealed class GrpcConsumeStreamSession : IConsumeDeliverySession
{
    private static readonly long MinUnixTimeMilliseconds = DateTimeOffset.MinValue.ToUnixTimeMilliseconds();
    private static readonly long MaxUnixTimeMilliseconds = DateTimeOffset.MaxValue.ToUnixTimeMilliseconds();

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
        CancellationToken cancellationToken,
        BrokerPrincipal? principal = null)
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
            ApplicationName: wireInit.ApplicationName,
            Principal: principal ?? BrokerPrincipal.Anonymous,
            IsTemporary: wireInit.IsTemporary,
            AllowPipelinedBatchDelivery: wireInit.AllowPipelinedBatchDelivery);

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

        DownstreamScheduleItem[]? schedules = ack.DownstreamSchedules.Count == 0
            ? null
            : [.. ack.DownstreamSchedules.Select(MapScheduledOutgoingMessage)];

        return new DeliveryAckPayload(
            ack.DeliveryId,
            sends,
            publishes,
            ack.ResponseEnvelopeJsonUtf8.Memory,
            schedules);
    }

    internal static DownstreamScheduleItem MapScheduledOutgoingMessage(ScheduledOutgoingMessage? scheduled)
    {
        if (scheduled is null)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "ScheduledOutgoingMessage is required."));
        }

        if (scheduled.Message is null)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "ScheduledOutgoingMessage.Message is required."));
        }

        Guid tokenId = Guid.Empty;
        if (!string.IsNullOrWhiteSpace(scheduled.TokenId)
            && (!Guid.TryParse(scheduled.TokenId, out tokenId) || tokenId == Guid.Empty))
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "ScheduledOutgoingMessage.TokenId must be a valid non-empty GUID when provided."));
        }

        ServiceBroker.Net.Management.ScheduledMessageOperationKind operationKind = scheduled.OperationKind switch
        {
            ScheduledOperationKind.Send => ServiceBroker.Net.Management.ScheduledMessageOperationKind.Send,
            ScheduledOperationKind.Publish => ServiceBroker.Net.Management.ScheduledMessageOperationKind.Publish,
            _ => throw new RpcException(new Status(StatusCode.InvalidArgument, $"Unsupported ScheduledOperationKind '{scheduled.OperationKind}'.")),
        };

        long unixMs = scheduled.ScheduledEnqueueUnixMs;
        if (unixMs < MinUnixTimeMilliseconds || unixMs > MaxUnixTimeMilliseconds)
        {
            throw new RpcException(new Status(
                StatusCode.InvalidArgument,
                $"ScheduledOutgoingMessage.ScheduledEnqueueUnixMs ({unixMs}) is outside the valid DateTimeOffset range [{MinUnixTimeMilliseconds}, {MaxUnixTimeMilliseconds}]."));
        }

        OutgoingMessage msg = scheduled.Message;
        string? endpointName = string.IsNullOrEmpty(msg.EndpointName) ? null : msg.EndpointName;
        string? partitionKey = string.IsNullOrEmpty(msg.PartitionKey) ? null : msg.PartitionKey;
        IReadOnlyList<string> messageTypes = msg.MessageTypes.Count == 0 ? [] : [.. msg.MessageTypes];

        return new DownstreamScheduleItem(
            tokenId,
            operationKind,
            endpointName,
            partitionKey,
            messageTypes,
            msg.EnvelopeJsonUtf8.Memory,
            DateTimeOffset.FromUnixTimeMilliseconds(unixMs));
    }

    private static DeliveryNackPayload MapNack(DeliveryNack nack)
    {
        DownstreamPublishItem[]? faultPublishes = nack.FaultPublishes.Count == 0
            ? null
            : [.. nack.FaultPublishes.Select(static p => new DownstreamPublishItem(
                p.MessageTypes,
                string.IsNullOrEmpty(p.PartitionKey) ? null : p.PartitionKey,
                p.EnvelopeJsonUtf8.Memory))];

        return new DeliveryNackPayload(
            DeliveryId: nack.DeliveryId,
            Action: MapNackAction(nack.Action),
            ExceptionType: nack.ExceptionType,
            FaultMessage: nack.FaultMessage,
            FaultErrorCode: nack.FaultErrorCode,
            DelaySeconds: nack.DelaySeconds,
            RetryAttempts: nack.RetryAttempts,
            DeadLetterReason: nack.DeadLetterReason,
            StackTrace: nack.StackTrace,
            ClientHostName: nack.ClientHostName,
            FaultPublishes: faultPublishes);
    }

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
