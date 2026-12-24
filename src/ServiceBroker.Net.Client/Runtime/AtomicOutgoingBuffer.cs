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
    private List<ScheduledTransportMessage>? _schedules;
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

    public IReadOnlyList<ScheduledTransportMessage> SnapshotSchedules()
    {
        lock (_lock)
        {
            return _schedules is { Count: > 0 } ? [.. _schedules] : [];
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

    public void AddScheduled(ScheduledTransportMessage scheduled)
    {
        ArgumentNullException.ThrowIfNull(scheduled);

        lock (_lock)
        {
            int length = scheduled.Message.EnvelopeJsonUtf8.Length;
            EnsureWithinLimit(length);
            (_schedules ??= []).Add(scheduled);
            _totalBufferedBytes += length;
        }
    }

    public bool TryRemoveScheduled(Guid tokenId)
    {
        if (tokenId == Guid.Empty)
        {
            return false;
        }

        lock (_lock)
        {
            if (_schedules is null)
            {
                return false;
            }

            for (int i = 0; i < _schedules.Count; i++)
            {
                if (_schedules[i].TokenId == tokenId)
                {
                    _totalBufferedBytes -= _schedules[i].Message.EnvelopeJsonUtf8.Length;
                    _schedules.RemoveAt(i);
                    return true;
                }
            }

            return false;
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
            _schedules?.Clear();
            _responseEnvelopeBytes = null;
            _totalBufferedBytes = 0;
        }
    }

    public DeliverySettlementRequest CreateAckSettlement(string deliveryId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId);

        lock (_lock)
        {
            IReadOnlyList<OutgoingTransportMessage> sends = _sends is { Count: > 0 } ? [.. _sends] : [];
            IReadOnlyList<OutgoingTransportMessage> publishes = _publishes is { Count: > 0 } ? [.. _publishes] : [];
            IReadOnlyList<ScheduledTransportMessage> schedules = _schedules is { Count: > 0 } ? [.. _schedules] : [];
            return DeliverySettlementRequest.Ack(deliveryId, sends, publishes, _responseEnvelopeBytes, schedules);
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
