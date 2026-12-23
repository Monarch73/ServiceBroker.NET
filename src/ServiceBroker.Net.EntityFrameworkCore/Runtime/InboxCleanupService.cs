using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.EntityFrameworkCore.Configuration;
using ServiceBroker.Net.EntityFrameworkCore.Stores;
using ServiceBroker.Net.Outbox;

namespace ServiceBroker.Net.EntityFrameworkCore.Runtime;

/// <summary>
/// Singleton background service purging expired <c>InboxState</c> rows and delivered <c>OutboxMessage</c>
/// rows in bounded batches using <see cref="PeriodicTimer"/> and an injected <see cref="TimeProvider"/>.
/// </summary>
/// <typeparam name="TDbContext">The application <see cref="DbContext"/> type.</typeparam>
public sealed class InboxCleanupService<TDbContext> : IServiceBrokerHostedService, IDisposable
    where TDbContext : DbContext
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly EfCoreOutboxOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<InboxCleanupService<TDbContext>> _logger;

    private readonly Lock _lifecycleLock = new();
    private bool _started;
    private bool _stopped;
    private bool _disposed;
    private CancellationTokenSource? _cts;
    private Task? _loopTask;

    /// <summary>
    /// Initializes a new instance of the <see cref="InboxCleanupService{TDbContext}"/> class.
    /// </summary>
    /// <param name="scopeFactory">Factory creating a fresh DI scope per cleanup sweep.</param>
    /// <param name="options">Validated EF Core outbox/inbox options for <typeparamref name="TDbContext"/>.</param>
    /// <param name="timeProvider">The <see cref="TimeProvider"/> controlling timer ticks and retention cutoffs.</param>
    /// <param name="logger">Structured logger.</param>
    public InboxCleanupService(
        IServiceScopeFactory scopeFactory,
        EfCoreOutboxOptions<TDbContext> options,
        TimeProvider timeProvider,
        ILogger<InboxCleanupService<TDbContext>> logger)
    {
        ArgumentNullException.ThrowIfNull(scopeFactory);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentNullException.ThrowIfNull(logger);

        _scopeFactory = scopeFactory;
        _options = options.Options;
        _timeProvider = timeProvider;
        _logger = logger;
    }

    /// <inheritdoc />
    public Task StartAsync(CancellationToken cancellationToken = default)
    {
        lock (_lifecycleLock)
        {
            if (_started || _stopped || _disposed)
            {
                return Task.CompletedTask;
            }

            _started = true;
            _cts = new CancellationTokenSource();
            _loopTask = RunLoopAsync(_cts.Token);
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public async Task StopAsync(CancellationToken cancellationToken = default)
    {
        CancellationTokenSource? cts;
        Task? loopTask;

        lock (_lifecycleLock)
        {
            if (_stopped)
            {
                return;
            }

            _stopped = true;
            cts = _cts;
            loopTask = _loopTask;
        }

        bool cancelRequested = false;
        if (cts is not null)
        {
            try
            {
                await cts.CancelAsync().ConfigureAwait(false);
                cancelRequested = true;
            }
            catch (ObjectDisposedException)
            {
                cancelRequested = true;
            }
        }

        if (loopTask is not null)
        {
            try
            {
                await loopTask.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancelRequested && !cancellationToken.IsCancellationRequested)
            {
            }
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        CancellationTokenSource? cts;
        lock (_lifecycleLock)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            cts = _cts;
            _cts = null;
        }

        if (cts is not null)
        {
            try
            {
                cts.Cancel();
            }
            catch (ObjectDisposedException)
            {
            }

            cts.Dispose();
        }
    }

    internal async Task<(int InboxPurged, int OutboxPurged)> PurgeOnceAsync(CancellationToken cancellationToken = default)
    {
        await using AsyncServiceScope scope = _scopeFactory.CreateAsyncScope();
        EfCoreInboxStore<TDbContext> inboxStore = scope.ServiceProvider.GetRequiredService<EfCoreInboxStore<TDbContext>>();
        EfCoreOutboxStore<TDbContext> outboxStore = scope.ServiceProvider.GetRequiredService<EfCoreOutboxStore<TDbContext>>();

        DateTimeOffset nowUtc = _timeProvider.GetUtcNow();
        DateTimeOffset inboxCutoff = nowUtc.Subtract(_options.DuplicateDetectionWindow);
        int batchSize = _options.CleanupBatchSize;

        int totalInboxPurged = 0;
        while (true)
        {
            int deleted = await inboxStore.PurgeExpiredAsync(inboxCutoff, batchSize, cancellationToken).ConfigureAwait(false);
            totalInboxPurged += deleted;
            ServiceBrokerOutboxMetrics.RecordInboxPurged(deleted);

            if (deleted < batchSize)
            {
                break;
            }
        }

        int totalOutboxPurged = 0;
        if (_options.OutboxRetentionWindow is { } retentionWindow)
        {
            DateTimeOffset outboxCutoff = nowUtc.Subtract(retentionWindow);
            while (true)
            {
                int deleted = await outboxStore.PurgeDeliveredAsync(outboxCutoff, batchSize, cancellationToken).ConfigureAwait(false);
                totalOutboxPurged += deleted;
                ServiceBrokerOutboxMetrics.RecordOutboxPurged(deleted);

                if (deleted < batchSize)
                {
                    break;
                }
            }
        }

        if (totalInboxPurged > 0 || totalOutboxPurged > 0)
        {
            OutboxRuntimeLog.CleanupSweepCompleted(_logger, typeof(TDbContext).Name, totalInboxPurged, totalOutboxPurged);
        }

        return (totalInboxPurged, totalOutboxPurged);
    }

    private async Task RunLoopAsync(CancellationToken cancellationToken)
    {
        using var timer = new PeriodicTimer(_options.InboxCleanupInterval, _timeProvider);

        while (!cancellationToken.IsCancellationRequested)
        {
            bool tick;
            try
            {
                tick = await timer.WaitForNextTickAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                break;
            }

            if (!tick)
            {
                break;
            }

            try
            {
                _ = await PurgeOnceAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                OutboxRuntimeLog.CleanupLoopError(
                    _logger,
                    typeof(TDbContext).Name,
                    ex.GetType().Name,
                    SensitiveDataRedactor.ScrubSecrets(ex.Message));
            }
        }
    }
}
