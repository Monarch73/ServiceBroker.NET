using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Testing.Transport;

internal sealed class InMemoryEndpointQueue : IDisposable
{
    private readonly Lock _gate = new();
    private readonly LinkedList<InMemoryQueuedDelivery> _pending = new();
    private readonly Dictionary<string, InMemoryQueuedDelivery> _inFlight = new(StringComparer.Ordinal);
    private readonly HashSet<string> _inFlightPartitionKeys = new(StringComparer.Ordinal);
    private readonly List<SubscriptionBinding> _subscriptionBindings = [];
    private readonly TimeProvider _timeProvider;
    private readonly TimeSpan _leaseDuration;
    private readonly Action<InMemoryEndpointQueue>? _onOrphanExpired;

    private ClientEndpointRegistration? _endpoint;
    private InMemoryConsumeStream? _activeStream;
    private ITimer? _orphanReapTimer;
    private int _credits;
    private bool _isRegistered;
    private bool _isTemporary;
    private TimeSpan? _orphanTtl;
    private bool _enableDeadLetterQueue = true;
    private DateTimeOffset? _expiresAtUtc;
    private string? _ownerInstanceId;
    private bool _disposed;

    public InMemoryEndpointQueue(
        string endpointName,
        string serviceName,
        TimeProvider timeProvider,
        TimeSpan leaseDuration,
        Action<InMemoryEndpointQueue>? onOrphanExpired = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        ArgumentException.ThrowIfNullOrWhiteSpace(serviceName);
        ArgumentNullException.ThrowIfNull(timeProvider);

        EndpointName = endpointName;
        ServiceName = serviceName;
        _timeProvider = timeProvider;
        _leaseDuration = leaseDuration;
        _onOrphanExpired = onOrphanExpired;
    }

    public string EndpointName { get; }

    public string ServiceName { get; }

    public bool IsRegistered
    {
        get
        {
            lock (_gate)
            {
                return _isRegistered && !_disposed;
            }
        }
    }

    public bool IsTemporary
    {
        get
        {
            lock (_gate)
            {
                return _isTemporary;
            }
        }
    }

    public TimeSpan? OrphanTtl
    {
        get
        {
            lock (_gate)
            {
                return _orphanTtl;
            }
        }
    }

    public bool EnableDeadLetterQueue
    {
        get
        {
            lock (_gate)
            {
                return _enableDeadLetterQueue;
            }
        }
    }

    public DateTimeOffset? ExpiresAtUtc
    {
        get
        {
            lock (_gate)
            {
                return _expiresAtUtc;
            }
        }
    }

    public string? OwnerInstanceId
    {
        get
        {
            lock (_gate)
            {
                return _ownerInstanceId;
            }
        }
    }

    public ClientEndpointRegistration? Endpoint
    {
        get
        {
            lock (_gate)
            {
                return _endpoint;
            }
        }
    }

    public int PendingCount
    {
        get
        {
            lock (_gate)
            {
                return _pending.Count;
            }
        }
    }

    public int ActiveDeliveryCount
    {
        get
        {
            lock (_gate)
            {
                return _pending.Count + _inFlight.Count;
            }
        }
    }

    public void Register(ClientEndpointRegistration endpoint, string? ownerInstanceId = null)
    {
        ArgumentNullException.ThrowIfNull(endpoint);

        ITimer? timerToDispose;
        lock (_gate)
        {
            _endpoint = endpoint;
            _isRegistered = true;
            _isTemporary = endpoint.IsTemporary;
            _orphanTtl = endpoint.OrphanTtl;
            _enableDeadLetterQueue = endpoint.EnableDeadLetterQueue;
            _ownerInstanceId = ownerInstanceId;
            _expiresAtUtc = null;
            timerToDispose = _orphanReapTimer;
            _orphanReapTimer = null;

            _subscriptionBindings.Clear();
            if (endpoint.SubscriptionBindings.Count > 0)
            {
                _subscriptionBindings.AddRange(endpoint.SubscriptionBindings);
            }
            else
            {
                foreach (string urn in endpoint.ConsumerBindings
                    .Select(static b => b.MessageTypeUrn)
                    .Distinct(StringComparer.OrdinalIgnoreCase))
                {
                    _subscriptionBindings.Add(SubscriptionBinding.CreateUnfiltered(urn));
                }
            }
        }

        timerToDispose?.Dispose();
    }

    public bool IsExpired(DateTimeOffset now)
    {
        lock (_gate)
        {
            return _isTemporary
                && _activeStream is null
                && _expiresAtUtc is { } expiresAt
                && expiresAt <= now;
        }
    }

    public bool MatchesAnyBinding(
        IReadOnlyList<string> messageTypes,
        string? routingKey,
        IReadOnlyDictionary<string, string>? headers)
    {
        ArgumentNullException.ThrowIfNull(messageTypes);
        if (messageTypes.Count == 0)
        {
            return false;
        }

        lock (_gate)
        {
            if (_subscriptionBindings.Count == 0)
            {
                return false;
            }

            for (int i = 0; i < _subscriptionBindings.Count; i++)
            {
                SubscriptionBinding binding = _subscriptionBindings[i];
                for (int j = 0; j < messageTypes.Count; j++)
                {
                    if (string.Equals(binding.MessageTypeUrn, messageTypes[j], StringComparison.OrdinalIgnoreCase)
                        && SubscriptionRouteMatcher.IsMatch(binding, routingKey, headers))
                    {
                        return true;
                    }
                }
            }

            return false;
        }
    }

    public void AttachStream(InMemoryConsumeStream stream, int initialCredits)
    {
        ArgumentNullException.ThrowIfNull(stream);

        ITimer? timerToDispose;
        lock (_gate)
        {
            _activeStream = stream;
            _credits = Math.Max(0, initialCredits);
            _expiresAtUtc = null;
            timerToDispose = _orphanReapTimer;
            _orphanReapTimer = null;
        }

        timerToDispose?.Dispose();
        TryDispatchAvailable();
    }

    public void DetachStream(InMemoryConsumeStream stream)
    {
        ArgumentNullException.ThrowIfNull(stream);

        ITimer? timerToDispose = null;
        lock (_gate)
        {
            if (ReferenceEquals(_activeStream, stream))
            {
                _activeStream = null;
                _credits = 0;
                timerToDispose = ScheduleOrphanReapTimerLocked();
            }
        }

        timerToDispose?.Dispose();
    }

    public void GrantCredits(InMemoryConsumeStream stream, int additionalCredits)
    {
        ArgumentNullException.ThrowIfNull(stream);
        if (additionalCredits <= 0)
        {
            return;
        }

        lock (_gate)
        {
            if (!ReferenceEquals(_activeStream, stream) || stream.IsDraining)
            {
                return;
            }

            _credits += additionalCredits;
        }

        TryDispatchAvailable();
    }

    public void Enqueue(InMemoryQueuedDelivery delivery)
    {
        ArgumentNullException.ThrowIfNull(delivery);

        lock (_gate)
        {
            _pending.AddLast(delivery);
        }

        TryDispatchAvailable();
    }

    public void CompleteAbandon(InMemoryQueuedDelivery? requeueDelivery)
    {
        lock (_gate)
        {
            if (requeueDelivery is not null)
            {
                _pending.AddFirst(requeueDelivery);
            }

            int maxCredits = Math.Max(1, _endpoint?.EffectiveInitialCredits ?? 1);
            int availableRoom = maxCredits - _inFlight.Count;
            if (_credits < availableRoom)
            {
                _credits++;
            }
        }

        TryDispatchAvailable();
    }

    public bool TryTakeInFlight(string deliveryId, out InMemoryQueuedDelivery? delivery)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId);

        lock (_gate)
        {
            if (!_inFlight.Remove(deliveryId, out delivery))
            {
                return false;
            }

            if (!string.IsNullOrEmpty(delivery.PartitionKey))
            {
                _inFlightPartitionKeys.Remove(delivery.PartitionKey);
            }

            return true;
        }
    }

    public DateTimeOffset? ExtendLease(string deliveryId, TimeSpan leaseDuration, out InMemoryConsumeStream? activeStream)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId);

        lock (_gate)
        {
            if (!_inFlight.TryGetValue(deliveryId, out InMemoryQueuedDelivery? delivery))
            {
                activeStream = null;
                return null;
            }

            DateTimeOffset newExpiry = _timeProvider.GetUtcNow().Add(leaseDuration);
            delivery.LeaseExpiresAt = newExpiry;
            activeStream = _activeStream;
            return newExpiry;
        }
    }

    public void TryDispatchAvailable()
    {
        List<(InMemoryConsumeStream Stream, InMemoryQueuedDelivery Delivery)>? dispatched = null;

        lock (_gate)
        {
            InMemoryConsumeStream? stream = _activeStream;
            if (stream is null || stream.IsDraining || _credits <= 0 || _pending.Count == 0)
            {
                return;
            }

            bool allowPipelinedBatchDelivery = _endpoint?.AllowPipelinedBatchDelivery == true;
            DateTimeOffset now = _timeProvider.GetUtcNow();
            LinkedListNode<InMemoryQueuedDelivery>? node = _pending.First;
            while (node is not null && _credits > 0 && !stream.IsDraining)
            {
                LinkedListNode<InMemoryQueuedDelivery>? next = node.Next;
                InMemoryQueuedDelivery candidate = node.Value;

                if (!allowPipelinedBatchDelivery
                    && !string.IsNullOrEmpty(candidate.PartitionKey)
                    && _inFlightPartitionKeys.Contains(candidate.PartitionKey))
                {
                    node = next;
                    continue;
                }

                _pending.Remove(node);
                candidate.LeaseExpiresAt = now.Add(_leaseDuration);
                _inFlight[candidate.DeliveryId] = candidate;
                if (!string.IsNullOrEmpty(candidate.PartitionKey))
                {
                    _inFlightPartitionKeys.Add(candidate.PartitionKey);
                }

                _credits--;
                dispatched ??= [];
                dispatched.Add((stream, candidate));

                node = next;
            }
        }

        if (dispatched is null)
        {
            return;
        }

        // Enqueue forward to preserve strict FIFO order across pipelined batches.
        List<(InMemoryConsumeStream Stream, InMemoryQueuedDelivery Delivery)>? failed = null;
        for (int i = 0; i < dispatched.Count; i++)
        {
            (InMemoryConsumeStream stream, InMemoryQueuedDelivery delivery) = dispatched[i];
            if (!stream.TryEnqueueDelivery(delivery))
            {
                failed ??= [];
                failed.Add((stream, delivery));
            }
        }

        if (failed is null)
        {
            return;
        }

        bool needsRetry = false;
        lock (_gate)
        {
            // Push only failed dispatches back to the front in reverse order so FIFO order is preserved.
            for (int i = failed.Count - 1; i >= 0; i--)
            {
                (InMemoryConsumeStream stream, InMemoryQueuedDelivery delivery) = failed[i];
                if (_inFlight.Remove(delivery.DeliveryId))
                {
                    if (!string.IsNullOrEmpty(delivery.PartitionKey))
                    {
                        _inFlightPartitionKeys.Remove(delivery.PartitionKey);
                    }

                    _pending.AddFirst(delivery);
                    if (ReferenceEquals(_activeStream, stream))
                    {
                        _credits++;
                    }
                    else if (_activeStream is { IsDraining: false })
                    {
                        needsRetry = true;
                    }
                }
            }
        }

        if (needsRetry)
        {
            TryDispatchAvailable();
        }
    }

    public InMemoryConsumeStream? DetachActiveStream(bool suppressOrphanTimer = false)
    {
        ITimer? timerToDispose = null;
        InMemoryConsumeStream? stream;
        lock (_gate)
        {
            stream = _activeStream;
            _activeStream = null;
            _credits = 0;
            if (!suppressOrphanTimer && stream is not null)
            {
                timerToDispose = ScheduleOrphanReapTimerLocked();
            }
        }

        timerToDispose?.Dispose();
        return stream;
    }

    public void Dispose()
    {
        ITimer? timerToDispose;
        lock (_gate)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            _isRegistered = false;
            _subscriptionBindings.Clear();
            timerToDispose = _orphanReapTimer;
            _orphanReapTimer = null;
        }

        timerToDispose?.Dispose();
    }

    private ITimer? ScheduleOrphanReapTimerLocked()
    {
        if (_disposed || !_isTemporary || _orphanTtl is not { } ttl)
        {
            return null;
        }

        ITimer? previous = _orphanReapTimer;
        TimeSpan effectiveTtl = ttl <= TimeSpan.Zero ? TimeSpan.FromSeconds(1) : ttl;
        _expiresAtUtc = _timeProvider.GetUtcNow().Add(effectiveTtl);
        _orphanReapTimer = _timeProvider.CreateTimer(
            static state =>
            {
                var self = (InMemoryEndpointQueue)state!;
                self._onOrphanExpired?.Invoke(self);
            },
            this,
            effectiveTtl,
            Timeout.InfiniteTimeSpan);
        return previous;
    }
}
