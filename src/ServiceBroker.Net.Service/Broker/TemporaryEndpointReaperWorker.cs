using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Background reaper that periodically cleans up expired and deferred-drop (<c>Draining</c>) temporary endpoints.
/// </summary>
public sealed partial class TemporaryEndpointReaperWorker : BackgroundService
{
    private readonly ITemporaryEndpointManager _manager;
    private readonly SqlServerTransportOptions _options;
    private readonly ILogger<TemporaryEndpointReaperWorker> _logger;
    private readonly TimeProvider _timeProvider;

    /// <summary>
    /// Initializes a new instance of the <see cref="TemporaryEndpointReaperWorker"/> class.
    /// </summary>
    /// <param name="manager">The temporary endpoint manager executing reaping sweeps.</param>
    /// <param name="options">Broker transport options supplying the reaper interval.</param>
    /// <param name="logger">Logger for structured outage and recovery diagnostics.</param>
    /// <param name="timeProvider">Optional time provider for deterministic testing.</param>
    internal TemporaryEndpointReaperWorker(
        ITemporaryEndpointManager manager,
        IOptions<SqlServerTransportOptions> options,
        ILogger<TemporaryEndpointReaperWorker> logger,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(manager);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(logger);

        _manager = manager;
        _options = options.Value;
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        TimeSpan interval = _options.TemporaryEndpointReaperInterval >= ServiceBrokerServiceDefaults.MinTemporaryEndpointReaperInterval
            ? _options.TemporaryEndpointReaperInterval
            : ServiceBrokerServiceDefaults.DefaultTemporaryEndpointReaperInterval;

        using var timer = new PeriodicTimer(interval, _timeProvider);
        bool inOutage = false;

        try
        {
            while (await timer.WaitForNextTickAsync(stoppingToken).ConfigureAwait(false))
            {
                try
                {
                    await _manager.ReapExpiredAndDrainingAsync(stoppingToken).ConfigureAwait(false);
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
                catch (Exception ex) when (SqlTransientErrorDetector.IsTransient(ex) || SqlTransientErrorDetector.IsSqlException(ex))
                {
                    inOutage = true;
                    LogTransientOutage(_logger, (int)interval.TotalMilliseconds, ex);
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Normal host shutdown.
        }
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.TemporaryEndpointReaperTransientOutage,
        EventName = "TemporaryEndpointReaperTransientOutage",
        Level = LogLevel.Warning,
        Message = "TemporaryEndpointReaperWorker encountered a transient SQL outage; retrying on next tick in {IntervalMs} ms.")]
    private static partial void LogTransientOutage(ILogger logger, int intervalMs, Exception exception);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.TemporaryEndpointReaperRecovered,
        EventName = "TemporaryEndpointReaperRecovered",
        Level = LogLevel.Information,
        Message = "TemporaryEndpointReaperWorker recovered SQL connectivity cleanly.")]
    private static partial void LogRecovered(ILogger logger);
}
