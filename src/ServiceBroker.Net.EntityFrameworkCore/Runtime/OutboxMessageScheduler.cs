using Microsoft.EntityFrameworkCore;
using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Outbox;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.EntityFrameworkCore.Runtime;

internal sealed class OutboxMessageScheduler<TDbContext> : IMessageScheduler
    where TDbContext : DbContext
{
    private readonly IServiceProvider _scopedProvider;
    private readonly IBrokerConsumeOutgoingScope _outgoingScope;
    private readonly IBrokerEnvelopePreparer _envelopePreparer;
    private readonly EfCoreOutboxMessageBuffer<TDbContext> _buffer;
    private readonly IOutboxStore _outboxStore;
    private readonly IBus _bus;
    private readonly TimeProvider _timeProvider;

    public OutboxMessageScheduler(
        IServiceProvider scopedProvider,
        IBrokerConsumeOutgoingScope outgoingScope,
        IBrokerEnvelopePreparer envelopePreparer,
        EfCoreOutboxMessageBuffer<TDbContext> buffer,
        IOutboxStore outboxStore,
        IBus bus,
        TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(scopedProvider);
        ArgumentNullException.ThrowIfNull(outgoingScope);
        ArgumentNullException.ThrowIfNull(envelopePreparer);
        ArgumentNullException.ThrowIfNull(buffer);
        ArgumentNullException.ThrowIfNull(outboxStore);
        ArgumentNullException.ThrowIfNull(bus);
        ArgumentNullException.ThrowIfNull(timeProvider);

        _scopedProvider = scopedProvider;
        _outgoingScope = outgoingScope;
        _envelopePreparer = envelopePreparer;
        _buffer = buffer;
        _outboxStore = outboxStore;
        _bus = bus;
        _timeProvider = timeProvider;
    }

    public Task<ScheduledMessageHandle> ScheduleSendAsync<TMessage>(
        string endpointName,
        DateTimeOffset scheduledEnqueueTime,
        TMessage message,
        Action<SendContext<TMessage>>? configure = null,
        CancellationToken cancellationToken = default)
        where TMessage : class
    {
        if (_outgoingScope.CurrentConsumeContext is { } active)
        {
            return active.ScheduleSendAsync(endpointName, scheduledEnqueueTime, message, configure, cancellationToken);
        }

        return _envelopePreparer.PrepareScheduleSendAsync(
            endpointName,
            scheduledEnqueueTime,
            message,
            configure,
            _scopedProvider,
            CreateSink(),
            cancellationToken);
    }

    public Task<ScheduledMessageHandle> ScheduleSendAsync<TMessage>(
        string endpointName,
        TimeSpan delay,
        TMessage message,
        Action<SendContext<TMessage>>? configure = null,
        CancellationToken cancellationToken = default)
        where TMessage : class
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        ArgumentNullException.ThrowIfNull(message);

        if (_outgoingScope.CurrentConsumeContext is { } active)
        {
            return active.ScheduleSendAsync(endpointName, delay, message, configure, cancellationToken);
        }

        DateTimeOffset scheduledUtc = ScheduleDelayLimits.ValidateDelay(delay, _timeProvider);
        return _envelopePreparer.PrepareScheduleSendAsync(
            endpointName,
            scheduledUtc,
            message,
            configure,
            _scopedProvider,
            CreateSink(),
            cancellationToken);
    }

    public Task<ScheduledMessageHandle> SchedulePublishAsync<TMessage>(
        DateTimeOffset scheduledEnqueueTime,
        TMessage message,
        Action<PublishContext<TMessage>>? configure = null,
        CancellationToken cancellationToken = default)
        where TMessage : class
    {
        if (_outgoingScope.CurrentConsumeContext is { } active)
        {
            return active.SchedulePublishAsync(scheduledEnqueueTime, message, configure, cancellationToken);
        }

        return _envelopePreparer.PrepareSchedulePublishAsync(
            scheduledEnqueueTime,
            message,
            configure,
            _scopedProvider,
            CreateSink(),
            cancellationToken);
    }

    public Task<ScheduledMessageHandle> SchedulePublishAsync<TMessage>(
        TimeSpan delay,
        TMessage message,
        Action<PublishContext<TMessage>>? configure = null,
        CancellationToken cancellationToken = default)
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(message);

        if (_outgoingScope.CurrentConsumeContext is { } active)
        {
            return active.SchedulePublishAsync(delay, message, configure, cancellationToken);
        }

        DateTimeOffset scheduledUtc = ScheduleDelayLimits.ValidateDelay(delay, _timeProvider);
        return _envelopePreparer.PrepareSchedulePublishAsync(
            scheduledUtc,
            message,
            configure,
            _scopedProvider,
            CreateSink(),
            cancellationToken);
    }

    public async Task<bool> CancelScheduledAsync(
        Guid tokenId,
        CancellationToken cancellationToken = default)
    {
        if (tokenId == Guid.Empty)
        {
            return false;
        }

        // Stage 1: unsaved entity in the active DbContext change tracker.
        if (_buffer.TryRemoveScheduled(tokenId))
        {
            return true;
        }

        // Stage 2: committed, pending, unlocked row in OutboxMessages.
        if (await _outboxStore.TryCancelScheduledAsync(tokenId, _timeProvider.GetUtcNow(), cancellationToken).ConfigureAwait(false))
        {
            return true;
        }

        // Stage 3: already delivered to the broker; cancel native timer.
        return await _bus.CancelScheduledAsync(tokenId, cancellationToken).ConfigureAwait(false);
    }

    private EfCoreBrokerOutgoingSink<TDbContext> CreateSink() =>
        new(_buffer, outboxId: _buffer.OutboxId);
}
