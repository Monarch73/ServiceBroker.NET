using Microsoft.EntityFrameworkCore;
using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.EntityFrameworkCore.Runtime;

internal sealed class OutboxSendEndpointProvider<TDbContext> : ISendEndpointProvider
    where TDbContext : DbContext
{
    private readonly IServiceProvider _scopedProvider;
    private readonly IBrokerConsumeOutgoingScope _outgoingScope;
    private readonly IBrokerEnvelopePreparer _envelopePreparer;
    private readonly EfCoreOutboxMessageBuffer<TDbContext> _buffer;

    public OutboxSendEndpointProvider(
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

    public ValueTask<ISendEndpoint> GetSendEndpointAsync(
        string endpointName,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);

        if (_outgoingScope.CurrentConsumeContext is { } active)
        {
            return active.GetSendEndpointAsync(endpointName, cancellationToken);
        }

        ISendEndpoint endpoint = new OutboxSendEndpoint<TDbContext>(
            endpointName,
            _scopedProvider,
            _envelopePreparer,
            _buffer);
        return ValueTask.FromResult(endpoint);
    }
}
