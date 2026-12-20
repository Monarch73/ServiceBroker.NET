using System.Threading.Channels;
using ServiceBroker.Net.Client.Transport;

namespace ServiceBroker.Net.Testing.Transport;

internal sealed class InMemoryConsumeStream : IBrokerConsumeStream
{
    private readonly InMemoryBrokerState _state;
    private readonly InMemoryEndpointQueue _queue;
    private readonly Channel<ConsumeServerEvent> _events = Channel.CreateUnbounded<ConsumeServerEvent>(
        new UnboundedChannelOptions
        {
            SingleReader = true,
            SingleWriter = false,
            AllowSynchronousContinuations = false,
        });

    private int _isDraining;
    private int _disposed;

    public InMemoryConsumeStream(InMemoryBrokerState state, InMemoryEndpointQueue queue)
    {
        ArgumentNullException.ThrowIfNull(state);
        ArgumentNullException.ThrowIfNull(queue);

        _state = state;
        _queue = queue;
    }

    public bool IsDraining => Volatile.Read(ref _isDraining) != 0;

    public IAsyncEnumerable<ConsumeServerEvent> ReadEventsAsync(CancellationToken cancellationToken) =>
        _events.Reader.ReadAllAsync(cancellationToken);

    public Task SendSettlementAsync(DeliverySettlementRequest settlement, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(settlement);
        return _state.SettleDeliveryAsync(_queue.EndpointName, settlement, cancellationToken);
    }

    public Task GrantCreditsAsync(int additionalCredits, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (!IsDraining && Volatile.Read(ref _disposed) == 0 && additionalCredits > 0)
        {
            _queue.GrantCredits(this, additionalCredits);
        }

        return Task.CompletedTask;
    }

    public Task SendHeartbeatAsync(string deliveryId, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId);
        cancellationToken.ThrowIfCancellationRequested();

        _state.ExtendLease(_queue.EndpointName, deliveryId);
        return Task.CompletedTask;
    }

    public Task SendDrainAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Interlocked.Exchange(ref _isDraining, 1);
        return Task.CompletedTask;
    }

    public Task CompleteRequestsAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        Interlocked.Exchange(ref _isDraining, 1);
        _events.Writer.TryComplete();
        return Task.CompletedTask;
    }

    public ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            Interlocked.Exchange(ref _isDraining, 1);
            _queue.DetachStream(this);
            _events.Writer.TryComplete();
        }

        return ValueTask.CompletedTask;
    }

    internal bool TryEnqueueDelivery(InMemoryQueuedDelivery delivery)
    {
        ArgumentNullException.ThrowIfNull(delivery);
        if (IsDraining || Volatile.Read(ref _disposed) != 0)
        {
            return false;
        }

        var serverEvent = new ConsumeServerEvent(
            ConsumeServerEventKind.Delivery,
            Delivery: delivery.ToReceivedClientDelivery());
        return _events.Writer.TryWrite(serverEvent);
    }

    internal bool TryEnqueueLeaseExtended(string deliveryId, DateTimeOffset newLeaseExpiresAt)
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            return false;
        }

        var serverEvent = new ConsumeServerEvent(
            ConsumeServerEventKind.LeaseExtended,
            DeliveryId: deliveryId,
            NewLeaseExpiresAt: newLeaseExpiresAt);
        return _events.Writer.TryWrite(serverEvent);
    }
}
