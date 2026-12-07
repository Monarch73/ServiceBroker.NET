using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Scoped <see cref="ISendEndpointProvider"/> delegating to the active <see cref="ConsumeContext"/> when inside a consumer scope,
/// or preserving <paramref name="scopedProvider"/> when invoked outside a consumer scope (<c>SPEC-06</c> Section 3.3).
/// </summary>
internal sealed class ScopedSendEndpointProvider(
    IServiceProvider scopedProvider,
    ConsumeContextAccessor accessor,
    IBus bus) : ISendEndpointProvider
{
    public ValueTask<ISendEndpoint> GetSendEndpointAsync(string endpointName, CancellationToken cancellationToken = default)
    {
        if (accessor.Current is not null)
        {
            return accessor.Current.GetSendEndpointAsync(endpointName, cancellationToken);
        }

        return bus is ClientBus clientBus
            ? clientBus.GetSendEndpointForScopeAsync(endpointName, scopedProvider, cancellationToken)
            : bus.GetSendEndpointAsync(endpointName, cancellationToken);
    }
}
