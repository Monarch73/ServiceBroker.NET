using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Thread-safe per-attempt outgoing buffer enforcing cumulative <c>MaxBatchPayloadBytes</c> in O(1)
/// and building isolated immutable <see cref="DeliverySettlementRequest"/> snapshots on <c>ACK</c>.
/// </summary>
internal sealed class AtomicOutgoingBuffer
{
    private readonly Lock _lock = new();
    private readonly int _maxBatchPayloadBytes;
    private List<OutgoingTransportMessage>? _sends;
    private List<OutgoingTransportMessage>? _publishes;
    private ReadOnlyMemory<byte>? _responseEnvelopeBytes;
    private long _totalBufferedBytes;

    public AtomicOutgoingBuffer(int maxBatchPayloadBytes)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBatchPayloadBytes);
        _maxBatchPayloadBytes = maxBatchPayloadBytes;
    }

    public long TotalBufferedBytes
    {
        get
        {
            lock (_lock)
            {
                return _totalBufferedBytes;
            }
        }
    }

    public ReadOnlyMemory<byte>? ResponseEnvelopeBytes
    {
        get
        {
            lock (_lock)
            {
                return _responseEnvelopeBytes;
            }
        }
    }

    public IReadOnlyList<OutgoingTransportMessage> SnapshotSends()
    {
        lock (_lock)
        {
            return _sends is { Count: > 0 } ? [.. _sends] : [];
        }
    }

    public IReadOnlyList<OutgoingTransportMessage> SnapshotPublishes()
    {
        lock (_lock)
        {
            return _publishes is { Count: > 0 } ? [.. _publishes] : [];
        }
    }

    public void AddSend(OutgoingTransportMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);

        lock (_lock)
        {
            EnsureWithinLimit(message.EnvelopeJsonUtf8.Length);
            (_sends ??= []).Add(message);
            _totalBufferedBytes += message.EnvelopeJsonUtf8.Length;
        }
    }

    public void AddPublish(OutgoingTransportMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);

        lock (_lock)
        {
            EnsureWithinLimit(message.EnvelopeJsonUtf8.Length);
            (_publishes ??= []).Add(message);
            _totalBufferedBytes += message.EnvelopeJsonUtf8.Length;
        }
    }

    public void EnsureCanRespond()
    {
        lock (_lock)
        {
            if (_responseEnvelopeBytes.HasValue)
            {
                throw new InvalidOperationException("RespondAsync has already been called for this request delivery.");
            }
        }
    }

    public void SetResponse(ReadOnlyMemory<byte> envelopeBytes)
    {
        lock (_lock)
        {
            // Check duplicate response FIRST so concurrent double-reply does not misreport MessageTooLargeException.
            if (_responseEnvelopeBytes.HasValue)
            {
                throw new InvalidOperationException("RespondAsync has already been called for this request delivery.");
            }

            EnsureWithinLimit(envelopeBytes.Length);
            _responseEnvelopeBytes = envelopeBytes;
            _totalBufferedBytes += envelopeBytes.Length;
        }
    }

    public void Clear()
    {
        lock (_lock)
        {
            _sends?.Clear();
            _publishes?.Clear();
            _responseEnvelopeBytes = null;
            _totalBufferedBytes = 0;
        }
    }

    public DeliverySettlementRequest CreateAckSettlement(string deliveryId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId);

        lock (_lock)
        {
            return new DeliverySettlementRequest(
                deliveryId,
                IsAck: true,
                DownstreamSends: _sends is { Count: > 0 } ? [.. _sends] : [],
                DownstreamPublishes: _publishes is { Count: > 0 } ? [.. _publishes] : [],
                ResponseEnvelopeBytes: _responseEnvelopeBytes);
        }
    }

    private void EnsureWithinLimit(int additionalBytes)
    {
        long projectedTotal = _totalBufferedBytes + additionalBytes;
        if (projectedTotal > _maxBatchPayloadBytes)
        {
            throw new MessageTooLargeException(
                projectedTotal > int.MaxValue ? int.MaxValue : (int)projectedTotal,
                _maxBatchPayloadBytes);
        }
    }
}
