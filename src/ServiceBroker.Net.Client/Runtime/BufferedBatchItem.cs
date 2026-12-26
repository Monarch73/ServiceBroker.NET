using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Represents a validated delivery buffered for batch consumer execution, retaining its active
/// lease heartbeat handle, isolated outgoing buffer, and completion signal until settled or aborted.
/// </summary>
internal sealed class BufferedBatchItem
{
    private CancellationTokenSource? _heartbeatCts;
    private Task? _heartbeatTask;

    public BufferedBatchItem(
        ReceivedClientDelivery delivery,
        MessageEnvelope envelope,
        object payload,
        Type messageType,
        Type consumerType,
        string messageTypeUrn,
        AtomicOutgoingBuffer outgoingBuffer,
        DateTimeOffset receivedAt,
        int redeliveryAttempt,
        ReceiveContext? receiveContext,
        long startTimestamp,
        Action? onCompleted = null)
    {
        ArgumentNullException.ThrowIfNull(delivery);
        ArgumentNullException.ThrowIfNull(envelope);
        ArgumentNullException.ThrowIfNull(payload);
        ArgumentNullException.ThrowIfNull(messageType);
        ArgumentNullException.ThrowIfNull(consumerType);
        ArgumentException.ThrowIfNullOrWhiteSpace(messageTypeUrn);
        ArgumentNullException.ThrowIfNull(outgoingBuffer);

        Delivery = delivery;
        Envelope = envelope;
        Payload = payload;
        MessageType = messageType;
        ConsumerType = consumerType;
        MessageTypeUrn = messageTypeUrn;
        OutgoingBuffer = outgoingBuffer;
        ReceivedAt = receivedAt;
        RedeliveryAttempt = redeliveryAttempt;
        ReceiveContext = receiveContext;
        StartTimestamp = startTimestamp;
        OnCompleted = onCompleted;
        Completion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    public ReceivedClientDelivery Delivery { get; }

    public MessageEnvelope Envelope { get; }

    public object Payload { get; }

    public Type MessageType { get; }

    public Type ConsumerType { get; }

    public string MessageTypeUrn { get; }

    public AtomicOutgoingBuffer OutgoingBuffer { get; }

    public DateTimeOffset ReceivedAt { get; }

    public int RedeliveryAttempt { get; }

    public ReceiveContext? ReceiveContext { get; }

    public long StartTimestamp { get; }

    public TaskCompletionSource Completion { get; }

    private Action? OnCompleted { get; }

    public ServiceBrokerReceiveInfo BrokerInfo => Delivery.BrokerInfo;

    public void AttachHeartbeat(CancellationTokenSource heartbeatCts, Task? heartbeatTask)
    {
        ArgumentNullException.ThrowIfNull(heartbeatCts);
        _heartbeatCts = heartbeatCts;
        _heartbeatTask = heartbeatTask;
    }

    public async Task StopHeartbeatAsync()
    {
        CancellationTokenSource? cts = Interlocked.Exchange(ref _heartbeatCts, null);
        Task? heartbeatTask = Interlocked.Exchange(ref _heartbeatTask, null);
        if (cts is null)
        {
            return;
        }

        try
        {
            await cts.CancelAsync().ConfigureAwait(false);
            if (heartbeatTask is not null)
            {
                try
                {
                    await heartbeatTask.ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    // Expected once heartbeating stops prior to settlement or stream abort.
                }
            }
        }
        finally
        {
            cts.Dispose();
        }
    }

    public void SignalCompleted()
    {
        if (Completion.TrySetResult())
        {
            OnCompleted?.Invoke();
        }
    }
}
