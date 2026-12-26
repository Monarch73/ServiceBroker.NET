using System.Linq.Expressions;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.EntityFrameworkCore.Configuration;
using ServiceBroker.Net.EntityFrameworkCore.Locking;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Sagas;
using ServiceBroker.Net.Sagas.Exceptions;
using ServiceBroker.Net.Sagas.Persistence;

namespace ServiceBroker.Net.EntityFrameworkCore.Stores;

/// <summary>
/// Scoped EF Core implementation of <see cref="ISagaRepository{TState}"/> and <see cref="ISagaQueryRepository{TState}"/>
/// supporting optimistic concurrency retries with jitter, provider-agnostic pessimistic row locking,
/// and single-transaction atomicity with consumer inbox and transactional outbox middleware.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
/// <typeparam name="TDbContext">The application <see cref="DbContext"/> type.</typeparam>
public sealed class EntityFrameworkSagaRepository<TState, TDbContext>
    : ISagaRepository<TState>, ISagaQueryRepository<TState>
    where TState : class, ISagaState
    where TDbContext : DbContext
{
    private readonly TDbContext _dbContext;
    private readonly ISagaLockStrategy _lockStrategy;
    private readonly EfCoreSagaRepositoryOptions _options;
    private readonly IServiceProvider _scopedServices;
    private readonly TimeProvider _timeProvider;
    private readonly IBrokerConsumeOutgoingScope? _outgoingScope;

    /// <summary>
    /// Initializes a new instance of the <see cref="EntityFrameworkSagaRepository{TState, TDbContext}"/> class.
    /// </summary>
    /// <param name="dbContext">The scoped <typeparamref name="TDbContext"/>.</param>
    /// <param name="lockStrategyRegistration">Singleton lock strategy and options binding for this saga and context.</param>
    /// <param name="scopedServices">The scoped service provider for the active message delivery.</param>
    /// <param name="timeProvider">Optional <see cref="TimeProvider"/> used for optimistic retry delays.</param>
    /// <param name="outgoingScope">Optional consume outgoing scope used to clear buffered outgoing messages on retry.</param>
    internal EntityFrameworkSagaRepository(
        TDbContext dbContext,
        SagaLockStrategyRegistration<TState, TDbContext> lockStrategyRegistration,
        IServiceProvider scopedServices,
        TimeProvider? timeProvider = null,
        IBrokerConsumeOutgoingScope? outgoingScope = null)
    {
        ArgumentNullException.ThrowIfNull(dbContext);
        ArgumentNullException.ThrowIfNull(lockStrategyRegistration);
        ArgumentNullException.ThrowIfNull(scopedServices);

        EfCoreSagaMetadataHelper.EnsureSagaModelConfigured<TState, TDbContext>(dbContext);

        _dbContext = dbContext;
        _lockStrategy = lockStrategyRegistration.Strategy;
        _options = lockStrategyRegistration.Options;
        _scopedServices = scopedServices;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _outgoingScope = outgoingScope;
    }

    /// <inheritdoc />
    public async Task<SagaExecutionResult> SendAsync<TMessage>(
        SagaCorrelationPlan<TState, TMessage> plan,
        ConsumeContext<TMessage> context,
        Func<SagaInstanceContext<TState, TMessage>, CancellationToken, Task<SagaExecutionResult>> behavior,
        CancellationToken cancellationToken = default)
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(plan);
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(behavior);

        // Participate directly in caller-owned transactions (such as InboxConsumeFilter)
        // without nesting execution strategies or begin/commit/rollback calls.
        if (_dbContext.Database.CurrentTransaction is not null)
        {
            return await ExecuteAttemptAsync(plan, context, behavior, cancellationToken)
                .ConfigureAwait(false);
        }

        for (int attempt = 0; ; attempt++)
        {
            int strategyAttempt = 0;
            SagaExecutionResult executionResult = SagaExecutionResult.NotFound();

            try
            {
                await _dbContext.Database.CreateExecutionStrategy().ExecuteAsync(async ct =>
                {
                    if (strategyAttempt++ > 0)
                    {
                        _dbContext.ChangeTracker.Clear();
                        _outgoingScope?.ClearBufferedOutgoing();
                    }

                    await using IDbContextTransaction ownedTransaction = await _dbContext.Database
                        .BeginTransactionAsync(_options.IsolationLevel, ct)
                        .ConfigureAwait(false);

                    bool committed = false;
                    try
                    {
                        executionResult = await ExecuteAttemptAsync(plan, context, behavior, ct)
                            .ConfigureAwait(false);

                        await ownedTransaction.CommitAsync(ct).ConfigureAwait(false);
                        committed = true;
                    }
                    catch
                    {
                        if (!committed)
                        {
                            await EfCoreSagaMetadataHelper.SafeRollbackAsync(ownedTransaction).ConfigureAwait(false);
                        }

                        _dbContext.ChangeTracker.Clear();
                        _outgoingScope?.ClearBufferedOutgoing();
                        throw;
                    }
                }, cancellationToken).ConfigureAwait(false);

                return executionResult;
            }
            catch (SagaConcurrencyException) when (attempt < _options.MaxConcurrencyRetries)
            {
                TimeSpan delay = EfCoreSagaRepositoryOptions.ComputeRetryDelay(
                    attempt + 1,
                    _options.RetryBaseDelay,
                    _options.RetryMaxDelay);

                if (delay > TimeSpan.Zero)
                {
                    await Task.Delay(delay, _timeProvider, cancellationToken).ConfigureAwait(false);
                }
            }
        }
    }

    /// <inheritdoc />
    public async Task<TState?> FindByIdAsync(Guid correlationId, CancellationToken cancellationToken = default)
    {
        if (correlationId == Guid.Empty)
        {
            return null;
        }

        return await _dbContext.Set<TState>()
            .AsNoTracking()
            .FirstOrDefaultAsync(s => s.CorrelationId == correlationId, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<TState>> QueryAsync(
        Expression<Func<TState, bool>>? predicate = null,
        CancellationToken cancellationToken = default)
    {
        IQueryable<TState> query = _dbContext.Set<TState>().AsNoTracking();
        if (predicate is not null)
        {
            query = query.Where(predicate);
        }

        return await query.ToListAsync(cancellationToken).ConfigureAwait(false);
    }

    private async Task<SagaExecutionResult> ExecuteAttemptAsync<TMessage>(
        SagaCorrelationPlan<TState, TMessage> plan,
        ConsumeContext<TMessage> context,
        Func<SagaInstanceContext<TState, TMessage>, CancellationToken, Task<SagaExecutionResult>> behavior,
        CancellationToken cancellationToken)
        where TMessage : class
    {
        (TState? instance, bool isNew) = await LoadOrCreateInstanceAsync(plan, context, cancellationToken)
            .ConfigureAwait(false);

        if (instance is null)
        {
            return SagaExecutionResult.NotFound();
        }

        SagaExecutionResult result = await behavior(
            new SagaInstanceContext<TState, TMessage>
            {
                Instance = instance,
                IsNew = isNew,
                ConsumeContext = context,
                ScopedServices = _scopedServices,
            },
            cancellationToken).ConfigureAwait(false);

        if (result.ShouldDelete)
        {
            if (!isNew)
            {
                _dbContext.Set<TState>().Remove(instance);
                await SaveWithConcurrencyTranslationAsync(isNew: false, instance.CorrelationId, cancellationToken)
                    .ConfigureAwait(false);
            }
            else if (_dbContext.ChangeTracker.HasChanges())
            {
                // Skip inserting the finalized saga row while flushing any domain/outbox mutations.
                await SaveWithConcurrencyTranslationAsync(isNew: true, instance.CorrelationId, cancellationToken)
                    .ConfigureAwait(false);
            }

            return result;
        }

        if (result.ShouldPersist)
        {
            instance.Version = isNew
                ? Math.Max(instance.Version, 0) + 1
                : instance.Version + 1;

            if (isNew)
            {
                _dbContext.Set<TState>().Add(instance);
            }

            await SaveWithConcurrencyTranslationAsync(isNew, instance.CorrelationId, cancellationToken)
                .ConfigureAwait(false);
        }

        return result;
    }

    private async Task<(TState? Instance, bool IsNew)> LoadOrCreateInstanceAsync<TMessage>(
        SagaCorrelationPlan<TState, TMessage> plan,
        ConsumeContext<TMessage> context,
        CancellationToken cancellationToken)
        where TMessage : class
    {
        if (plan.UsesCorrelationId)
        {
            Guid correlationId = plan.ResolveCorrelationId(context);
            TState? existingById = _options.ConcurrencyMode == SagaConcurrencyMode.Pessimistic
                ? await _lockStrategy.LoadForUpdateAsync<TState>(_dbContext, correlationId, cancellationToken)
                    .ConfigureAwait(false)
                : await _dbContext.Set<TState>()
                    .FirstOrDefaultAsync(s => s.CorrelationId == correlationId, cancellationToken)
                    .ConfigureAwait(false);

            if (existingById is not null)
            {
                return (existingById, false);
            }

            if (!plan.CanCreateInstance)
            {
                return (null, false);
            }

            return (plan.CreateInstance(context, correlationId), true);
        }

        if (plan.PredicateFactory is null)
        {
            return (null, false);
        }

        Expression<Func<TState, bool>>? predicate = plan.PredicateFactory(context);
        if (predicate is null)
        {
            return (null, false);
        }

        TState? existingByPredicate;
        if (_options.ConcurrencyMode == SagaConcurrencyMode.Pessimistic)
        {
            existingByPredicate = await LoadByPredicateForUpdateAsync(
                predicate,
                plan,
                context,
                cancellationToken).ConfigureAwait(false);
        }
        else
        {
            existingByPredicate = await _dbContext.Set<TState>()
                .FirstOrDefaultAsync(predicate, cancellationToken)
                .ConfigureAwait(false);
        }

        if (existingByPredicate is not null)
        {
            return (existingByPredicate, false);
        }

        if (!plan.CanCreateInstance)
        {
            return (null, false);
        }

        Guid newId = plan.ResolveNewInstanceId(context);
        return (plan.CreateInstance(context, newId), true);
    }

    private async Task<TState?> LoadByPredicateForUpdateAsync<TMessage>(
        Expression<Func<TState, bool>> predicate,
        SagaCorrelationPlan<TState, TMessage> plan,
        ConsumeContext<TMessage> context,
        CancellationToken cancellationToken)
        where TMessage : class
    {
        Guid matchedId = await _dbContext.Set<TState>()
            .AsNoTracking()
            .Where(predicate)
            .Select(s => s.CorrelationId)
            .FirstOrDefaultAsync(cancellationToken)
            .ConfigureAwait(false);

        if (matchedId == Guid.Empty)
        {
            return null;
        }

        TState locked = await _lockStrategy.LoadForUpdateAsync<TState>(_dbContext, matchedId, cancellationToken)
            .ConfigureAwait(false)
            ?? throw CreateConcurrencyException(
                $"Saga '{typeof(TState).Name}' instance '{matchedId}' disappeared before pessimistic lock acquisition.");

        if (plan.InMemoryPredicate is not null && !plan.InMemoryPredicate(locked, context))
        {
            _dbContext.Entry(locked).State = EntityState.Detached;
            throw CreateConcurrencyException(
                $"Saga '{typeof(TState).Name}' instance '{matchedId}' no longer matched the correlation predicate after locking.");
        }

        return locked;
    }

    private async Task SaveWithConcurrencyTranslationAsync(
        bool isNew,
        Guid correlationId,
        CancellationToken cancellationToken)
    {
        try
        {
            await _dbContext.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (DbUpdateConcurrencyException ex)
        {
            throw CreateConcurrencyException(
                $"Optimistic concurrency conflict persisting saga '{typeof(TState).Name}' instance '{correlationId}'.",
                ex);
        }
        catch (DbUpdateException ex) when (isNew && EfCoreUniqueConstraintDetector.IsUniqueConstraintViolation(ex))
        {
            throw CreateConcurrencyException(
                $"Concurrent insert race detected for saga '{typeof(TState).Name}' instance '{correlationId}'.",
                ex);
        }
    }

    private SagaConcurrencyException CreateConcurrencyException(string message, Exception? innerException = null) =>
        new(
            message,
            _options.MaxConcurrencyRetries,
            _options.RetryBaseDelay,
            _options.RetryMaxDelay,
            innerException);
}
