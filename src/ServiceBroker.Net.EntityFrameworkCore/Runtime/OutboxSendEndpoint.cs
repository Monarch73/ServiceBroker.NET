using Microsoft.EntityFrameworkCore;
using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.EntityFrameworkCore.Runtime;

internal sealed class OutboxSendEndpoint<TDbContext> : ISendEndpoint
    where TDbContext : DbContext
{
    private readonly IServiceProvider _scopedProvider;
    private readonly IBrokerEnvelopePreparer _envelopePreparer;
    private readonly EfCoreOutboxMessageBuffer<TDbContext> _buffer;

    public OutboxSendEndpoint(
        string endpointName,
        IServiceProvider scopedProvider,
        IBrokerEnvelopePreparer envelopePreparer,
        EfCoreOutboxMessageBuffer<TDbContext> buffer)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        ArgumentNullException.ThrowIfNull(scopedProvider);
        ArgumentNullException.ThrowIfNull(envelopePreparer);
        ArgumentNullException.ThrowIfNull(buffer);

        EndpointName = endpointName;
        _scopedProvider = scopedProvider;
        _envelopePreparer = envelopePreparer;
        _buffer = buffer;
    }

    public string EndpointName { get; }

    public Task SendAsync<TMessage>(
        TMessage message,
        CancellationToken cancellationToken = default)
        where TMessage : class =>
        _envelopePreparer.PrepareSendAsync(
            EndpointName,
            message,
            configure: null,
            _scopedProvider,
            CreateSink(),
            cancellationToken);

    public Task SendAsync<TMessage>(
        TMessage message,
        Action<SendContext<TMessage>> configure,
        CancellationToken cancellationToken = default)
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(configure);

        return _envelopePreparer.PrepareSendAsync(
            EndpointName,
            message,
            configure,
            _scopedProvider,
            CreateSink(),
            cancellationToken);
    }

    public Task SendBatchAsync<TMessage>(
        IEnumerable<TMessage> messages,
        Action<SendContext<TMessage>>? configureEach = null,
        CancellationToken cancellationToken = default)
        where TMessage : class =>
        _envelopePreparer.PrepareSendBatchAsync(
            EndpointName,
            messages,
            configureEach,
            _scopedProvider,
            CreateSink(),
            cancellationToken);

    private EfCoreBrokerOutgoingSink<TDbContext> CreateSink() =>
        new(_buffer, outboxId: _buffer.OutboxId);
}
