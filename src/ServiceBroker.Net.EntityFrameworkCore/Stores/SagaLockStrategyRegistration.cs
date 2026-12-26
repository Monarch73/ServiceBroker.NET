using Microsoft.EntityFrameworkCore;
using ServiceBroker.Net.EntityFrameworkCore.Configuration;
using ServiceBroker.Net.EntityFrameworkCore.Locking;
using ServiceBroker.Net.Sagas;

namespace ServiceBroker.Net.EntityFrameworkCore.Stores;

internal sealed class SagaLockStrategyRegistration<TState, TDbContext>
    where TState : class, ISagaState
    where TDbContext : DbContext
{
    public SagaLockStrategyRegistration(
        ISagaLockStrategy strategy,
        EfCoreSagaRepositoryOptions options)
    {
        ArgumentNullException.ThrowIfNull(strategy);
        ArgumentNullException.ThrowIfNull(options);

        Strategy = strategy;
        Options = options;
    }

    public ISagaLockStrategy Strategy { get; }

    public EfCoreSagaRepositoryOptions Options { get; }
}
