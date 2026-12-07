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
    IBus bus) : IPublishEndpoint
{
    public Task PublishAsync<TMessage>(TMessage message, CancellationToken cancellationToken = default) where TMessage : class
    {
        if (accessor.Current is not null)
        {
            return accessor.Current.PublishAsync(message, cancellationToken);
        }

        return bus is ClientBus clientBus
            ? clientBus.PublishForScopeAsync(message, scopedProvider, configure: null, cancellationToken)
            : bus.PublishAsync(message, cancellationToken);
    }

    public Task PublishAsync<TMessage>(TMessage message, Action<PublishContext<TMessage>> configure, CancellationToken cancellationToken = default) where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(configure);

        if (accessor.Current is not null)
        {
            return accessor.Current.PublishAsync(message, configure, cancellationToken);
        }

        return bus is ClientBus clientBus
            ? clientBus.PublishForScopeAsync(message, scopedProvider, configure, cancellationToken)
            : bus.PublishAsync(message, configure, cancellationToken);
    }

    public Task PublishBatchAsync<TMessage>(IEnumerable<TMessage> messages, Action<PublishContext<TMessage>>? configureEach = null, CancellationToken cancellationToken = default) where TMessage : class
    {
        if (accessor.Current is not null)
        {
            return accessor.Current.PublishBatchAsync(messages, configureEach, cancellationToken);
        }

        return bus is ClientBus clientBus
            ? clientBus.PublishBatchForScopeAsync(messages, scopedProvider, configureEach, cancellationToken)
            : bus.PublishBatchAsync(messages, configureEach, cancellationToken);
    }
}
