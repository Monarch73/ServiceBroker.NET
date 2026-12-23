using Microsoft.EntityFrameworkCore;
using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.EntityFrameworkCore.Runtime;

internal sealed class OutboxPublishEndpoint<TDbContext> : IPublishEndpoint
    where TDbContext : DbContext
{
    private readonly IServiceProvider _scopedProvider;
    private readonly IBrokerConsumeOutgoingScope _outgoingScope;
    private readonly IBrokerEnvelopePreparer _envelopePreparer;
    private readonly EfCoreOutboxMessageBuffer<TDbContext> _buffer;

    public OutboxPublishEndpoint(
        IServiceProvider scopedProvider,
        IBrokerConsumeOutgoingScope outgoingScope,
        IBrokerEnvelopePreparer envelopePreparer,
        EfCoreOutboxMessageBuffer<TDbContext> buffer)
    {
        ArgumentNullException.ThrowIfNull(scopedProvider);
        ArgumentNullException.ThrowIfNull(outgoingScope);
        ArgumentNullException.ThrowIfNull(envelopePreparer);
        ArgumentNullException.ThrowIfNull(buffer);

        _scopedProvider = scopedProvider;
        _outgoingScope = outgoingScope;
        _envelopePreparer = envelopePreparer;
        _buffer = buffer;
    }

    public Task PublishAsync<TMessage>(
        TMessage message,
        CancellationToken cancellationToken = default)
        where TMessage : class
    {
        if (_outgoingScope.CurrentConsumeContext is { } active)
        {
            return active.PublishAsync(message, cancellationToken);
        }

        return _envelopePreparer.PreparePublishAsync(
            message,
            configure: null,
            _scopedProvider,
            CreateSink(),
            cancellationToken);
    }

    public Task PublishAsync<TMessage>(
        TMessage message,
        Action<PublishContext<TMessage>> configure,
        CancellationToken cancellationToken = default)
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(configure);

        if (_outgoingScope.CurrentConsumeContext is { } active)
        {
            return active.PublishAsync(message, configure, cancellationToken);
        }

        return _envelopePreparer.PreparePublishAsync(
            message,
            configure,
            _scopedProvider,
            CreateSink(),
            cancellationToken);
    }

    public Task PublishBatchAsync<TMessage>(
        IEnumerable<TMessage> messages,
        Action<PublishContext<TMessage>>? configureEach = null,
        CancellationToken cancellationToken = default)
        where TMessage : class
    {
        if (_outgoingScope.CurrentConsumeContext is { } active)
        {
            return active.PublishBatchAsync(messages, configureEach, cancellationToken);
        }

        return _envelopePreparer.PreparePublishBatchAsync(
            messages,
            configureEach,
            _scopedProvider,
            CreateSink(),
            cancellationToken);
    }

    private EfCoreBrokerOutgoingSink<TDbContext> CreateSink() =>
        new(_buffer, outboxId: _buffer.OutboxId);
}
