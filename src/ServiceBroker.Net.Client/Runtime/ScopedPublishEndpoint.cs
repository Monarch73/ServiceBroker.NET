using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Scoped <see cref="IPublishEndpoint"/> delegating to the active <see cref="ConsumeContext"/> when inside a consumer scope,
/// or preserving <paramref name="scopedProvider"/> when invoked outside a consumer scope (<c>SPEC-06</c> Section 3.3).
/// </summary>
internal sealed class ScopedPublishEndpoint(
    IServiceProvider scopedProvider,
    ConsumeContextAccessor accessor,
    IScopedClientDispatcher dispatcher) : IPublishEndpoint
{
    public Task PublishAsync<TMessage>(TMessage message, CancellationToken cancellationToken = default) where TMessage : class =>
        accessor.Current is { } current
            ? current.PublishAsync(message, cancellationToken)
            : dispatcher.PublishAsync(message, configure: null, activeScopeProvider: scopedProvider, cancellationToken);

    public Task PublishAsync<TMessage>(TMessage message, Action<PublishContext<TMessage>> configure, CancellationToken cancellationToken = default) where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(configure);

        return accessor.Current is { } current
            ? current.PublishAsync(message, configure, cancellationToken)
            : dispatcher.PublishAsync(message, configure, activeScopeProvider: scopedProvider, cancellationToken);
    }

    public Task PublishBatchAsync<TMessage>(IEnumerable<TMessage> messages, Action<PublishContext<TMessage>>? configureEach = null, CancellationToken cancellationToken = default) where TMessage : class =>
        accessor.Current is { } current
            ? current.PublishBatchAsync(messages, configureEach, cancellationToken)
            : dispatcher.PublishBatchAsync(messages, configureEach, activeScopeProvider: scopedProvider, cancellationToken);
}
