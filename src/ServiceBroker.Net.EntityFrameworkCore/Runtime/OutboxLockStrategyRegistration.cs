using Microsoft.EntityFrameworkCore;
using ServiceBroker.Net.EntityFrameworkCore.Locking;

namespace ServiceBroker.Net.EntityFrameworkCore.Runtime;

internal sealed class OutboxLockStrategyRegistration<TDbContext>
    where TDbContext : DbContext
{
    public OutboxLockStrategyRegistration(IOutboxLockStrategy strategy)
    {
        ArgumentNullException.ThrowIfNull(strategy);
        Strategy = strategy;
    }

    public IOutboxLockStrategy Strategy { get; }
}
