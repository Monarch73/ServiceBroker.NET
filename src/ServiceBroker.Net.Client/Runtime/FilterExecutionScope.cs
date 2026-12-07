using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Resolves filter services from an active DI scope when present, creating a short-lived
/// <see cref="AsyncServiceScope"/> only for root <see cref="IBus"/> calls outside any scope.
/// </summary>
internal readonly struct FilterExecutionScope(IServiceProvider serviceProvider, AsyncServiceScope? ownedScope)
    : IAsyncDisposable
{
    public IServiceProvider ServiceProvider => serviceProvider;

    public static FilterExecutionScope Enter(IServiceProvider? activeScopeProvider, IServiceScopeFactory scopeFactory)
    {
        if (activeScopeProvider is not null)
        {
            return new FilterExecutionScope(activeScopeProvider, ownedScope: null);
        }

        AsyncServiceScope scope = scopeFactory.CreateAsyncScope();
        return new FilterExecutionScope(scope.ServiceProvider, scope);
    }

    public ValueTask DisposeAsync() =>
        ownedScope is { } scope ? scope.DisposeAsync() : ValueTask.CompletedTask;
}
