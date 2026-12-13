using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Internal send/publish dispatch boundary preserving an optional caller-supplied DI <see cref="IServiceProvider"/>
/// without downcasting <see cref="IBus"/> (<c>SPEC-06</c> Section 3.3).
/// </summary>
internal interface IScopedClientDispatcher
{
    ValueTask<ISendEndpoint> GetSendEndpointAsync(
        string endpointName,
        IServiceProvider? activeScopeProvider = null,
        CancellationToken cancellationToken = default);

    Task PublishAsync<TMessage>(
        TMessage message,
        Action<PublishContext<TMessage>>? configure = null,
        IServiceProvider? activeScopeProvider = null,
        CancellationToken cancellationToken = default)
        where TMessage : class;

    Task PublishBatchAsync<TMessage>(
        IEnumerable<TMessage> messages,
        Action<PublishContext<TMessage>>? configureEach = null,
        IServiceProvider? activeScopeProvider = null,
        CancellationToken cancellationToken = default)
        where TMessage : class;
}
