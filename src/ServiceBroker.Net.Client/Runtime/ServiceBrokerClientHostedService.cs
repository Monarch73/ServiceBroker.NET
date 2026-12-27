using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Resilience;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Hosted background service managing multi-endpoint <see cref="ConsumeStreamWorker"/> lifecycles,
/// non-blocking startup (<c>FR-024</c>), and coordinated 4-phase graceful shutdown draining (<c>FR-018</c>, <c>NFR-019</c>).
/// </summary>
internal sealed partial class ServiceBrokerClientHostedService : IServiceBrokerHostedService, IDisposable
{
    private static readonly TimeSpan ImmediateRetryWarningThreshold = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan RateLimitConcurrencyWarningThreshold = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan FinalCleanupWaitTimeout = TimeSpan.FromSeconds(2);

    private readonly ClientConfigurationSnapshot _config;
    private readonly IBrokerGrpcTransport _transport;
    private readonly EndpointStreamStateTracker _stateTracker;
    private readonly ILogger<ServiceBrokerClientHostedService> _logger;
    private readonly ILogger<ConsumeStreamWorker> _workerLogger;
    private readonly TimeProvider _timeProvider;
    private readonly DeliveryExecutionCoordinator _deliveryCoordinator;
    private readonly EndpointResilienceRegistry? _resilienceRegistry;
    private readonly IBus? _bus;
    private readonly BrokerObserverHub? _observerHub;
    private readonly IRecurringMessageScheduler? _recurringScheduler;

    private readonly ConcurrentDictionary<string, ConsumeStreamWorker> _workers = new(StringComparer.OrdinalIgnoreCase);
    private CancellationTokenSource? _stopAcceptingCts;
    private CancellationTokenSource? _abortExecutionCts;

    public ServiceBrokerClientHostedService(
        ClientConfigurationSnapshot config,
        IBrokerGrpcTransport transport,
        DeliveryExecutionCoordinator deliveryCoordinator,
        EndpointStreamStateTracker stateTracker,
        ILoggerFactory loggerFactory,
        TimeProvider? timeProvider = null,
        EndpointResilienceRegistry? resilienceRegistry = null,
        IBus? bus = null,
        BrokerObserverHub? observerHub = null,
        IRecurringMessageScheduler? recurringScheduler = null)
    {
        ArgumentNullException.ThrowIfNull(config);
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(deliveryCoordinator);
        ArgumentNullException.ThrowIfNull(stateTracker);
        ArgumentNullException.ThrowIfNull(loggerFactory);

        _config = config;
        _transport = transport;
        _deliveryCoordinator = deliveryCoordinator;
        _stateTracker = stateTracker;
        _logger = loggerFactory.CreateLogger<ServiceBrokerClientHostedService>();
        _workerLogger = loggerFactory.CreateLogger<ConsumeStreamWorker>();
        _timeProvider = timeProvider ?? TimeProvider.System;
        _resilienceRegistry = resilienceRegistry;
        _bus = bus;
        _observerHub = observerHub;
        _recurringScheduler = recurringScheduler;
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        if (_observerHub is not null && _bus is not null)
        {
            await _observerHub.PreStartAsync(_bus, cancellationToken).ConfigureAwait(false);
        }

        try
        {
            if (_config.Options.LogMessagePayloads)
            {
                LogPayloadLoggingEnabledWarning(_logger, _config.Options.ApplicationName);
            }

            if (_config.Options.AllowInsecureCredentials
                && _config.Options.ServiceAddress.IsAbsoluteUri
                && string.Equals(_config.Options.ServiceAddress.Scheme, Uri.UriSchemeHttp, StringComparison.OrdinalIgnoreCase))
            {
                LogInsecureCredentialsWarning(
                    _logger,
                    _config.Options.ApplicationName,
                    SensitiveDataRedactor.SanitizeUri(_config.Options.ServiceAddress));
            }

            // Declare startup recurring schedules BEFORE the 0-endpoint early return so producer-only hosts work.
            await DeclareStartupRecurringSchedulesAsync(cancellationToken).ConfigureAwait(false);

            if (_config.Endpoints.Count == 0)
            {
                LogClientStarted(_logger, _config.Options.ApplicationName, 0);
                if (_observerHub is not null && _bus is not null)
                {
                    await _observerHub.PostStartAsync(_bus, cancellationToken).ConfigureAwait(false);
                }

                return;
            }

            _stopAcceptingCts = new CancellationTokenSource();
            _abortExecutionCts = new CancellationTokenSource();

            try
            {
                foreach (ClientEndpointRegistration endpoint in _config.Endpoints)
                {
                    TimeSpan maxImmediateDelay = endpoint.ImmediateRetryPolicy.ComputeMaxTotalDelay();
                    if (maxImmediateDelay > ImmediateRetryWarningThreshold)
                    {
                        LogLongImmediateRetryDelayWarning(_logger, endpoint.EndpointName, (long)maxImmediateDelay.TotalSeconds);
                    }

                    if (endpoint.RateLimitPolicy is { IsEnabled: true } rateLimitPolicy && endpoint.ConcurrencyLimit > 1)
                    {
                        double permitsPerSecond = rateLimitPolicy.GetPermitsPerSecond();
                        if (permitsPerSecond > 0)
                        {
                            double estimatedBurstWaitSeconds = (endpoint.ConcurrencyLimit - 1) / permitsPerSecond;
                            if (estimatedBurstWaitSeconds > RateLimitConcurrencyWarningThreshold.TotalSeconds)
                            {
                                LogRateLimitConcurrencyWarning(
                                    _logger,
                                    endpoint.EndpointName,
                                    endpoint.ConcurrencyLimit,
                                    permitsPerSecond,
                                    estimatedBurstWaitSeconds);
                            }
                        }
                    }

                    if (endpoint.HasBatchConsumers
                        && endpoint.EffectiveInitialCredits > ServiceBrokerClientDefaults.DefaultMaxClientCreditsPerStream)
                    {
                        LogBatchCreditsExceedDefaultServerLimit(
                            _logger,
                            endpoint.EndpointName,
                            endpoint.EffectiveInitialCredits,
                            ServiceBrokerClientDefaults.DefaultMaxClientCreditsPerStream);
                    }

                    var worker = new ConsumeStreamWorker(
                        endpoint,
                        _transport,
                        _deliveryCoordinator,
                        _stateTracker,
                        _config.Options.ReconnectMinDelay,
                        _config.Options.ReconnectMaxDelay,
                        _timeProvider,
                        _workerLogger,
                        _resilienceRegistry?.GetForEndpoint(endpoint.EndpointName));

                    await worker.ConnectInitialAsync(_abortExecutionCts.Token, cancellationToken).ConfigureAwait(false);
                    _workers[endpoint.EndpointName] = worker;
                    worker.StartSupervisor(_stopAcceptingCts.Token, _abortExecutionCts.Token);
                }
            }
            catch
            {
                await CleanupStartupFailureAsync().ConfigureAwait(false);
                throw;
            }

            LogClientStarted(_logger, _config.Options.ApplicationName, _config.Endpoints.Count);
            if (_observerHub is not null && _bus is not null)
            {
                await _observerHub.PostStartAsync(_bus, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            if (_observerHub is not null && _bus is not null)
            {
                await _observerHub.StartFaultedAsync(_bus, ex, cancellationToken).ConfigureAwait(false);
            }

            throw;
        }
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        if (_observerHub is not null && _bus is not null)
        {
            await _observerHub.PreStopAsync(_bus, cancellationToken).ConfigureAwait(false);
        }

        try
        {
            ConsumeStreamWorker[] workers = [.. _workers.Values];
            if (workers.Length == 0)
            {
                Dispose();
            }
            else
            {
                // 1. Stop accepting new deliveries & cancel any reconnect wait loops immediately (<= 2s idle SLA, NFR-019)
                if (_stopAcceptingCts is not null)
                {
                    await _stopAcceptingCts.CancelAsync().ConfigureAwait(false);
                }

                await Task.WhenAll(workers.Select(static w => w.SendDrainAsync())).ConfigureAwait(false);

                // 2. Allow in-flight consumer executions (including late deliveries before Drain takes effect)
                //    to finish and transmit their ACK up to ShutdownTimeout (FR-018)
                using var drainTimerCts = new CancellationTokenSource(_config.Options.ShutdownTimeout, _timeProvider);
                using var drainTimeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, drainTimerCts.Token);
                await DrainInFlightTasksAsync(workers, drainTimeoutCts.Token).ConfigureAwait(false);

                // 3. Half-close client request streams cleanly so Service processes all queued ACKs & commits SQL txs before closing
                await Task.WhenAll(workers.Select(static w => w.CompleteRequestsAsync())).ConfigureAwait(false);

                Task[] pumpTasks = [.. workers.Where(static w => w.PumpTask is not null).Select(static w => w.AwaitPumpExitAsync())];
                if (pumpTasks.Length > 0)
                {
                    using var closeTimerCts = new CancellationTokenSource(ConsumeStreamWorker.StreamCloseGraceTimeout, _timeProvider);
                    using var closeGraceCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, closeTimerCts.Token);
                    try
                    {
                        await Task.WhenAll(pumpTasks).WaitAsync(closeGraceCts.Token).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                    {
                        if (_abortExecutionCts is not null)
                        {
                            await _abortExecutionCts.CancelAsync().ConfigureAwait(false);
                        }
                    }
                }

                await FinalizeWorkersAsync(workers, cancellationToken).ConfigureAwait(false);
            }

            if (_observerHub is not null && _bus is not null)
            {
                await _observerHub.PostStopAsync(_bus, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            if (_observerHub is not null && _bus is not null)
            {
                await _observerHub.StopFaultedAsync(_bus, ex, cancellationToken).ConfigureAwait(false);
            }

            throw;
        }
    }

    public void Dispose()
    {
        _stopAcceptingCts?.Dispose();
        _stopAcceptingCts = null;
        _abortExecutionCts?.Dispose();
        _abortExecutionCts = null;
    }

    private async Task DeclareStartupRecurringSchedulesAsync(CancellationToken cancellationToken)
    {
        IReadOnlyList<StartupRecurringScheduleDefinition> declarations = _config.RecurringSchedules;
        if (declarations.Count == 0)
        {
            return;
        }

        if (_recurringScheduler is not RecurringMessageScheduler scheduler)
        {
            throw new InvalidOperationException(
                "Startup recurring schedule declarations require the default RecurringMessageScheduler registration.");
        }

        for (int i = 0; i < declarations.Count; i++)
        {
            await scheduler.UpsertStartupDefinitionAsync(declarations[i], cancellationToken).ConfigureAwait(false);
        }

        LogRecurringSchedulesDeclaredOnStartup(_logger, _config.Options.ApplicationName, declarations.Count);
    }

    private async Task DrainInFlightTasksAsync(ConsumeStreamWorker[] workers, CancellationToken drainToken)
    {
        try
        {
            while (true)
            {
                Task[] inFlight = [.. workers.SelectMany(static w => w.SnapshotInFlightTasks())];
                if (inFlight.Length == 0)
                {
                    break;
                }

                await Task.WhenAll(inFlight).WaitAsync(drainToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
            if (_abortExecutionCts is not null)
            {
                await _abortExecutionCts.CancelAsync().ConfigureAwait(false);
            }
        }
    }

    private async Task CleanupStartupFailureAsync()
    {
        if (_stopAcceptingCts is not null)
        {
            await _stopAcceptingCts.CancelAsync().ConfigureAwait(false);
        }

        ConsumeStreamWorker[] workers = [.. _workers.Values];
        await FinalizeWorkersAsync(workers, CancellationToken.None).ConfigureAwait(false);
    }

    private async Task FinalizeWorkersAsync(ConsumeStreamWorker[] workers, CancellationToken cancellationToken)
    {
        if (_abortExecutionCts is not null)
        {
            await _abortExecutionCts.CancelAsync().ConfigureAwait(false);
        }

        Task[] remainingTasks =
        [
            .. workers.Where(static w => w.PumpTask is not null).Select(static w => w.AwaitPumpExitAsync()),
            .. workers.SelectMany(static w => w.SnapshotInFlightTasks()),
        ];

        if (remainingTasks.Length > 0)
        {
            using var finalWaitCts = new CancellationTokenSource(FinalCleanupWaitTimeout, _timeProvider);
            using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, finalWaitCts.Token);
            try
            {
                await Task.WhenAll(remainingTasks).WaitAsync(linkedCts.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Expected when aborted or bounded wait expires for non-cooperative consumer.
            }
        }

        await Task.WhenAll(workers.Select(static w => w.FinalizeAsync())).ConfigureAwait(false);

        await UnregisterTemporaryEndpointsAsync(workers, cancellationToken).ConfigureAwait(false);

        _workers.Clear();
        _stateTracker.Clear();
        Dispose();
    }

    private async Task UnregisterTemporaryEndpointsAsync(ConsumeStreamWorker[] workers, CancellationToken cancellationToken)
    {
        foreach (ConsumeStreamWorker worker in workers)
        {
            if (!worker.Endpoint.IsTemporary)
            {
                continue;
            }

            try
            {
                bool unregistered = await _transport
                    .UnregisterEndpointAsync(worker.Endpoint, cancellationToken)
                    .ConfigureAwait(false);
                if (unregistered)
                {
                    LogTemporaryEndpointUnregistered(_logger, worker.Endpoint.EndpointName);
                }
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                LogTemporaryEndpointUnregisterFailed(_logger, worker.Endpoint.EndpointName, SensitiveDataRedactor.ScrubSecrets(ex.Message));
            }
        }
    }

    [LoggerMessage(
        EventId = 2005,
        Level = LogLevel.Warning,
        Message = "Endpoint '{EndpointName}' immediate retry total max delay ({TotalDelaySeconds}s) exceeds 30s; consider moving longer waits to Tier 2 UseDelayedRedelivery to avoid holding broker SQL transactions open.")]
    private static partial void LogLongImmediateRetryDelayWarning(ILogger logger, string endpointName, long totalDelaySeconds);

    [LoggerMessage(
        EventId = ClientLogEventIds.RateLimitConcurrencyWarning,
        EventName = "RateLimitConcurrencyWarning",
        Level = LogLevel.Warning,
        Message = "Endpoint '{EndpointName}' has ConcurrencyLimit={ConcurrencyLimit} with rate limit {PermitsPerSecond:F2} permits/s (estimated worst-case initial burst wait {EstimatedWaitSeconds:F1}s > 30s). Consider lowering ConcurrencyLimit to avoid holding deliveries waiting in memory.")]
    private static partial void LogRateLimitConcurrencyWarning(
        ILogger logger,
        string endpointName,
        int concurrencyLimit,
        double permitsPerSecond,
        double estimatedWaitSeconds);

    [LoggerMessage(
        EventId = 1001,
        EventName = "BusStarted",
        Level = LogLevel.Information,
        Message = "ServiceBroker.Net.Client '{ApplicationName}' started with {EndpointCount} active receive endpoint(s).")]
    private static partial void LogClientStarted(ILogger logger, string applicationName, int endpointCount);

    [LoggerMessage(
        EventId = 1011,
        EventName = "PayloadLoggingEnabledWarning",
        Level = LogLevel.Warning,
        Message = "ServiceBroker.Net.Client '{ApplicationName}' has LogMessagePayloads enabled; disable this diagnostic option in production to prevent sensitive data leakage (NFR-011).")]
    private static partial void LogPayloadLoggingEnabledWarning(ILogger logger, string applicationName);

    [LoggerMessage(
        EventId = 1012,
        EventName = "InsecureCredentialsWarning",
        Level = LogLevel.Warning,
        Message = "ServiceBroker.Net.Client '{ApplicationName}' has AllowInsecureCredentials enabled against cleartext endpoint '{ServiceAddress}'. Use HTTPS in production to protect credentials in transit.")]
    private static partial void LogInsecureCredentialsWarning(ILogger logger, string applicationName, string serviceAddress);

    [LoggerMessage(
        EventId = ClientLogEventIds.TemporaryEndpointUnregistered,
        EventName = "TemporaryEndpointUnregistered",
        Level = LogLevel.Information,
        Message = "Gracefully unregistered temporary endpoint '{EndpointName}' from ServiceBroker.Net.Service.")]
    private static partial void LogTemporaryEndpointUnregistered(ILogger logger, string endpointName);

    [LoggerMessage(
        EventId = ClientLogEventIds.TemporaryEndpointUnregisterFailed,
        EventName = "TemporaryEndpointUnregisterFailed",
        Level = LogLevel.Warning,
        Message = "Failed to gracefully unregister temporary endpoint '{EndpointName}'; broker reaper will reclaim it after TTL expires: {Reason}")]
    private static partial void LogTemporaryEndpointUnregisterFailed(ILogger logger, string endpointName, string reason);

    [LoggerMessage(
        EventId = ClientLogEventIds.BatchCreditsExceedDefaultServerLimit,
        EventName = "BatchCreditsExceedDefaultServerLimit",
        Level = LogLevel.Warning,
        Message = "Batch endpoint '{EndpointName}' requires {EffectiveInitialCredits} initial credits, exceeding the default server MaxClientCreditsPerStream ({DefaultServerLimit}). Ensure the broker service is configured with at least {EffectiveInitialCredits} credits per stream.")]
    private static partial void LogBatchCreditsExceedDefaultServerLimit(
        ILogger logger,
        string endpointName,
        int effectiveInitialCredits,
        int defaultServerLimit);

    [LoggerMessage(
        EventId = ClientLogEventIds.RecurringSchedulesDeclaredOnStartup,
        EventName = "RecurringSchedulesDeclaredOnStartup",
        Level = LogLevel.Information,
        Message = "ServiceBroker.Net.Client '{ApplicationName}' idempotently declared {ScheduleCount} recurring CRON schedule(s) on startup.")]
    private static partial void LogRecurringSchedulesDeclaredOnStartup(
        ILogger logger,
        string applicationName,
        int scheduleCount);
}
