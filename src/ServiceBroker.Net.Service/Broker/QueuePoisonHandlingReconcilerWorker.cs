using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Hosted background worker that retries deferred <c>POISON_MESSAGE_HANDLING</c> <c>ALTER QUEUE</c> updates
/// outside provisioning transactions using the live topology snapshot.
/// </summary>
public sealed partial class QueuePoisonHandlingReconcilerWorker : BackgroundService
{
    private readonly ITopologyStateProvider _topologyStateProvider;
    private readonly QueuePoisonHandlingReconciler _reconciler;
    private readonly SqlServerTransportOptions _options;
    private readonly ILogger<QueuePoisonHandlingReconcilerWorker> _logger;
    private readonly TimeProvider _timeProvider;
    private readonly TimeSpan _retryInterval;

    /// <summary>
    /// Initializes a new instance of the <see cref="QueuePoisonHandlingReconcilerWorker"/> class.
    /// </summary>
    internal QueuePoisonHandlingReconcilerWorker(
        ITopologyStateProvider topologyStateProvider,
        QueuePoisonHandlingReconciler reconciler,
        IOptions<SqlServerTransportOptions> options,
        ILogger<QueuePoisonHandlingReconcilerWorker> logger,
        TimeProvider? timeProvider = null,
        TimeSpan? retryInterval = null)
    {
        ArgumentNullException.ThrowIfNull(topologyStateProvider);
        ArgumentNullException.ThrowIfNull(reconciler);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(logger);

        _topologyStateProvider = topologyStateProvider;
        _reconciler = reconciler;
        _options = options.Value;
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _retryInterval = retryInterval is { } interval && interval > TimeSpan.Zero
            ? interval
            : QueuePoisonHandlingReconciler.DefaultBackgroundRetryInterval;
    }

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        bool isAutoCreate = _options.ProvisioningMode == ProvisioningMode.AutoCreate;
        using var timer = new PeriodicTimer(_retryInterval, _timeProvider);
        bool inOutage = false;

        try
        {
            while (await timer.WaitForNextTickAsync(stoppingToken).ConfigureAwait(false))
            {
                bool hasWork = isAutoCreate
                    ? _reconciler.HasPendingWork
                    : _reconciler.HasPendingTemporaryWork;
                if (!hasWork)
                {
                    continue;
                }

                try
                {
                    if (isAutoCreate)
                    {
                        ITopologyModel currentModel = _topologyStateProvider.CurrentModel;
                        await _reconciler.ReconcileModelAsync(
                            existingConnection: null,
                            currentModel,
                            timeBudget: null,
                            isBackgroundPass: true,
                            stoppingToken).ConfigureAwait(false);
                    }
                    else
                    {
                        await _reconciler.ReconcileDeferredTemporaryQueuesOnlyAsync(stoppingToken).ConfigureAwait(false);
                    }

                    if (inOutage)
                    {
                        inOutage = false;
                        LogRecovered(_logger);
                    }
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    break;
                }
                catch (Exception ex) when (ex is not OutOfMemoryException)
                {
                    inOutage = true;
                    LogTransientOutage(_logger, (int)_retryInterval.TotalMilliseconds, ex);
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Normal host shutdown.
        }
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.QueuePoisonReconcilerTransientOutage,
        EventName = "QueuePoisonReconcilerTransientOutage",
        Level = LogLevel.Warning,
        Message = "QueuePoisonHandlingReconcilerWorker encountered a transient SQL outage; retrying in {IntervalMs} ms.")]
    private static partial void LogTransientOutage(ILogger logger, int intervalMs, Exception exception);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.QueuePoisonReconcilerRecovered,
        EventName = "QueuePoisonReconcilerRecovered",
        Level = LogLevel.Information,
        Message = "QueuePoisonHandlingReconcilerWorker recovered SQL connectivity cleanly.")]
    private static partial void LogRecovered(ILogger logger);
}
