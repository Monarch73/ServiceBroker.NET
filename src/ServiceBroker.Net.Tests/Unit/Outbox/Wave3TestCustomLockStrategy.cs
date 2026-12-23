using Microsoft.EntityFrameworkCore;
using ServiceBroker.Net.EntityFrameworkCore.Entities;
using ServiceBroker.Net.EntityFrameworkCore.Locking;

namespace ServiceBroker.Net.Tests.Unit.Outbox;

internal sealed class Wave3TestCustomLockStrategy : IOutboxLockStrategy
{
    public Task<IReadOnlyList<OutboxMessage>> ClaimPendingBatchAsync(
        DbContext dbContext,
        Guid lockId,
        int limit,
        DateTime nowUtc,
        DateTime lockedUntilUtc,
        CancellationToken cancellationToken = default) =>
        Task.FromResult<IReadOnlyList<OutboxMessage>>([]);
}
