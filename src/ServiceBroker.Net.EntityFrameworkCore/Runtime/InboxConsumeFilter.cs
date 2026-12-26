using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.EntityFrameworkCore.Configuration;
using ServiceBroker.Net.EntityFrameworkCore.Entities;
using ServiceBroker.Net.EntityFrameworkCore.Locking;
using ServiceBroker.Net.EntityFrameworkCore.Stores;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Outbox;
using ServiceBroker.Net.Sagas.Exceptions;

namespace ServiceBroker.Net.EntityFrameworkCore.Runtime;

/// <summary>
/// Consumer inbox middleware filter ensuring at-most-once committed execution per
/// <c>(MessageId, EndpointName)</c> and atomically staging downstream sends and publishes
/// into the transactional outbox inside the consumer's database transaction.
/// </summary>
/// <typeparam name="TDbContext">The application <see cref="DbContext"/> type.</typeparam>
public sealed class InboxConsumeFilter<TDbContext> : IConsumeFilter
    where TDbContext : DbContext
{
    private const int MaxClaimAttempts = 2;

    private readonly TDbContext _dbContext;
    private readonly EfCoreOutboxOptions _options;
    private readonly EfCoreOutboxMessageBuffer<TDbContext> _outboxBuffer;
    private readonly IBrokerConsumeOutgoingScope _outgoingScope;
    private readonly OutboxDeliverySignal<TDbContext> _signal;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<InboxConsumeFilter<TDbContext>> _logger;

    /// <summary>
    /// Initializes a new instance of the <see cref="InboxConsumeFilter{TDbContext}"/> class.
    /// </summary>
    /// <param name="dbContext">The scoped <typeparamref name="TDbContext"/>.</param>
    /// <param name="options">Validated EF Core outbox/inbox options for <typeparamref name="TDbContext"/>.</param>
    /// <param name="outboxBuffer">The scoped outbox message buffer.</param>
    /// <param name="outgoingScope">The scoped ambient consume outgoing scope.</param>
    /// <param name="signal">The singleton delivery wakeup signal.</param>
    /// <param name="timeProvider">The <see cref="TimeProvider"/> used for timestamps.</param>
    /// <param name="logger">Structured logger.</param>
    public InboxConsumeFilter(
        TDbContext dbContext,
        EfCoreOutboxOptions<TDbContext> options,
        EfCoreOutboxMessageBuffer<TDbContext> outboxBuffer,
        IBrokerConsumeOutgoingScope outgoingScope,
        OutboxDeliverySignal<TDbContext> signal,
        TimeProvider timeProvider,
        ILogger<InboxConsumeFilter<TDbContext>> logger)
    {
        ArgumentNullException.ThrowIfNull(dbContext);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(outboxBuffer);
        ArgumentNullException.ThrowIfNull(outgoingScope);
        ArgumentNullException.ThrowIfNull(signal);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentNullException.ThrowIfNull(logger);

        _dbContext = dbContext;
        _options = options.Options;
        _outboxBuffer = outboxBuffer;
        _outgoingScope = outgoingScope;
        _signal = signal;
        _timeProvider = timeProvider;
        _logger = logger;
    }

    /// <inheritdoc />
    public async Task InvokeAsync(
        ConsumeContext context,
        Func<ConsumeContext, CancellationToken, Task> next,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(next);

        string endpointName = ResolveEndpointName(context);
        bool hasOuterTransaction = _dbContext.Database.CurrentTransaction is not null;
        bool shouldNotify = false;

        for (int concurrencyAttempt = 0; ; concurrencyAttempt++)
        {
            int executionAttempt = 0;
            try
            {
                if (hasOuterTransaction)
                {
                    shouldNotify = await ExecuteWithInboxAsync(context, next, endpointName, cancellationToken)
                        .ConfigureAwait(false);
                }
                else
                {
                    await _dbContext.Database.CreateExecutionStrategy().ExecuteAsync(async ct =>
                    {
                        if (executionAttempt++ > 0)
                        {
                            _dbContext.ChangeTracker.Clear();
                            _outgoingScope.ClearBufferedOutgoing();
                        }

                        shouldNotify = await ExecuteWithInboxAsync(context, next, endpointName, ct).ConfigureAwait(false);
                    }, cancellationToken).ConfigureAwait(false);
                }

                break;
            }
            catch (SagaConcurrencyException ex) when (!hasOuterTransaction && concurrencyAttempt < ex.MaxConcurrencyRetries)
            {
                _dbContext.ChangeTracker.Clear();
                _outgoingScope.ClearBufferedOutgoing();

                TimeSpan delay = EfCoreSagaRepositoryOptions.ComputeRetryDelay(
                    concurrencyAttempt + 1,
                    ex.RetryBaseDelay,
                    ex.RetryMaxDelay);

                if (delay > TimeSpan.Zero)
                {
                    await Task.Delay(delay, _timeProvider, cancellationToken).ConfigureAwait(false);
                }
            }
        }

        if (shouldNotify)
        {
            _signal.Notify();
        }
    }

    private enum InboxClaimStatus
    {
        Claimed,
        DuplicateSkipped,
        Retry,
        OwnedTransactionConflict,
    }

    private readonly record struct InboxClaimResult(
        InboxClaimStatus Status,
        InboxState? State = null,
        DbUpdateException? ConflictException = null);

    private async Task<bool> ExecuteWithInboxAsync(
        ConsumeContext context,
        Func<ConsumeContext, CancellationToken, Task> next,
        string endpointName,
        CancellationToken cancellationToken)
    {
        for (int claimAttempt = 0; claimAttempt < MaxClaimAttempts; claimAttempt++)
        {
            IDbContextTransaction? activeTransaction = _dbContext.Database.CurrentTransaction;
            bool ownsTransaction = activeTransaction is null;
            IDbContextTransaction? ownedTransaction = null;
            bool committed = false;

            try
            {
                if (ownsTransaction)
                {
                    ownedTransaction = await _dbContext.Database
                        .BeginTransactionAsync(_options.IsolationLevel, cancellationToken)
                        .ConfigureAwait(false);
                    activeTransaction = ownedTransaction;
                }

                bool canRetry = claimAttempt + 1 < MaxClaimAttempts;
                InboxClaimResult claim = await TryClaimInboxStateAsync(
                    context.MessageId,
                    endpointName,
                    ownsTransaction,
                    activeTransaction!,
                    canRetry,
                    cancellationToken).ConfigureAwait(false);

                if (claim.Status == InboxClaimStatus.OwnedTransactionConflict)
                {
                    if (ownedTransaction is not null)
                    {
                        await EfCoreSagaMetadataHelper.SafeRollbackAsync(
                            ownedTransaction,
                            ex => OutboxRuntimeLog.InboxRollbackFailed(_logger, typeof(TDbContext).Name, ex)).ConfigureAwait(false);
                        await ownedTransaction.DisposeAsync().ConfigureAwait(false);
                        ownedTransaction = null;
                    }

                    _dbContext.ChangeTracker.Clear();

                    InboxClaimStatus resolution = await ResolveUniqueConflictAsync(
                        context.MessageId,
                        endpointName,
                        canRetry,
                        claim.ConflictException!,
                        cancellationToken).ConfigureAwait(false);

                    if (resolution == InboxClaimStatus.DuplicateSkipped)
                    {
                        return false;
                    }

                    continue;
                }

                if (claim.Status == InboxClaimStatus.DuplicateSkipped)
                {
                    return false;
                }

                if (claim.Status == InboxClaimStatus.Retry)
                {
                    continue;
                }

                InboxState inboxState = claim.State!;

                var sink = new EfCoreBrokerOutgoingSink<TDbContext>(
                    _outboxBuffer,
                    outboxId: null,
                    inboxMessageId: context.MessageId,
                    inboxEndpointName: endpointName);

                using (_outgoingScope.PushSink(sink))
                {
                    await next(context, cancellationToken).ConfigureAwait(false);
                }

                inboxState.ProcessedAtUtc = OutboxEntityMapper.ToUtcDateTime(_timeProvider.GetUtcNow());
                inboxState.LockId = null;
                inboxState.ConcurrencyToken = Guid.CreateVersion7();

                await _dbContext.SaveChangesAsync(cancellationToken).ConfigureAwait(false);

                if (ownedTransaction is not null)
                {
                    await ownedTransaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                    committed = true;
                }

                ServiceBrokerOutboxMetrics.RecordInboxProcessed(endpointName);
                return ownsTransaction && sink.CapturedCount > 0;
            }
            catch
            {
                if (ownedTransaction is not null && !committed)
                {
                    await EfCoreSagaMetadataHelper.SafeRollbackAsync(
                        ownedTransaction,
                        ex => OutboxRuntimeLog.InboxRollbackFailed(_logger, typeof(TDbContext).Name, ex)).ConfigureAwait(false);
                }

                if (ownsTransaction)
                {
                    _dbContext.ChangeTracker.Clear();
                }

                throw;
            }
            finally
            {
                if (ownedTransaction is not null)
                {
                    await ownedTransaction.DisposeAsync().ConfigureAwait(false);
                }
            }
        }

        throw new OutboxConcurrencyException(
            $"Failed to acquire inbox state lock for message '{context.MessageId}' on endpoint '{endpointName}'.");
    }

    private async Task<InboxClaimResult> TryClaimInboxStateAsync(
        Guid messageId,
        string endpointName,
        bool ownsTransaction,
        IDbContextTransaction activeTransaction,
        bool canRetry,
        CancellationToken cancellationToken)
    {
        InboxState? existing = await FindInboxStateAsync(messageId, endpointName, cancellationToken)
            .ConfigureAwait(false);

        if (existing is not null)
        {
            if (existing.ProcessedAtUtc is not null)
            {
                RecordDuplicateSkipped(messageId, endpointName);
                return new InboxClaimResult(InboxClaimStatus.DuplicateSkipped);
            }

            throw new OutboxConcurrencyException(
                $"Message '{messageId}' on endpoint '{endpointName}' is already being processed.");
        }

        var inboxState = new InboxState
        {
            MessageId = messageId,
            EndpointName = endpointName,
            ReceivedAtUtc = OutboxEntityMapper.ToUtcDateTime(_timeProvider.GetUtcNow()),
            ProcessedAtUtc = null,
            LockId = Guid.CreateVersion7(),
            ConcurrencyToken = Guid.CreateVersion7(),
        };

        string? savepointName = null;
        if (!ownsTransaction && activeTransaction.SupportsSavepoints)
        {
            savepointName = $"sb_inbox_{Guid.CreateVersion7():N}";
            await activeTransaction.CreateSavepointAsync(savepointName, cancellationToken).ConfigureAwait(false);
        }

        _dbContext.Set<InboxState>().Add(inboxState);

        try
        {
            await _dbContext.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (DbUpdateException ex) when (EfCoreUniqueConstraintDetector.IsUniqueConstraintViolation(ex))
        {
            if (ownsTransaction)
            {
                return new InboxClaimResult(InboxClaimStatus.OwnedTransactionConflict, ConflictException: ex);
            }

            _dbContext.Entry(inboxState).State = EntityState.Detached;

            if (savepointName is null)
            {
                throw;
            }

            await activeTransaction.RollbackToSavepointAsync(savepointName, cancellationToken).ConfigureAwait(false);

            InboxClaimStatus resolution = await ResolveUniqueConflictAsync(
                messageId,
                endpointName,
                canRetry,
                ex,
                cancellationToken).ConfigureAwait(false);

            return new InboxClaimResult(resolution);
        }

        if (savepointName is not null)
        {
            await activeTransaction.ReleaseSavepointAsync(savepointName, cancellationToken).ConfigureAwait(false);
        }

        return new InboxClaimResult(InboxClaimStatus.Claimed, State: inboxState);
    }

    private async Task<InboxClaimStatus> ResolveUniqueConflictAsync(
        Guid messageId,
        string endpointName,
        bool canRetry,
        DbUpdateException conflictException,
        CancellationToken cancellationToken)
    {
        InboxState? raced = await FindInboxStateAsync(messageId, endpointName, cancellationToken)
            .ConfigureAwait(false);

        if (raced is { ProcessedAtUtc: not null })
        {
            RecordDuplicateSkipped(messageId, endpointName);
            return InboxClaimStatus.DuplicateSkipped;
        }

        if (raced is null && canRetry)
        {
            return InboxClaimStatus.Retry;
        }

        throw new OutboxConcurrencyException(
            $"Concurrent inbox delivery conflict for message '{messageId}' on endpoint '{endpointName}'.",
            conflictException);
    }

    private Task<InboxState?> FindInboxStateAsync(
        Guid messageId,
        string endpointName,
        CancellationToken cancellationToken) =>
        _dbContext.Set<InboxState>()
            .AsNoTracking()
            .FirstOrDefaultAsync(
                s => s.MessageId == messageId && s.EndpointName == endpointName,
                cancellationToken);

    private string ResolveEndpointName(ConsumeContext context) =>
        _outgoingScope.CurrentEndpointName
        ?? (!string.IsNullOrWhiteSpace(context.BrokerInfo.ServiceName)
            ? context.BrokerInfo.ServiceName
            : context.DestinationService);

    private void RecordDuplicateSkipped(Guid messageId, string endpointName)
    {
        ServiceBrokerOutboxMetrics.RecordInboxDuplicateSkipped(endpointName);
        OutboxRuntimeLog.InboxDuplicateSkipped(_logger, messageId, endpointName, typeof(TDbContext).Name);
    }
}
