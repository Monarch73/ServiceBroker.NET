using System.Collections.Concurrent;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client.Transport;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Hosted background service managing endpoint registration, bidirectional gRPC <c>ConsumeStream</c> loops,
/// in-flight message tracking, and graceful shutdown draining (<c>FR-018</c>, <c>NFR-019</c>).
/// </summary>
internal sealed partial class ServiceBrokerClientHostedService : IHostedService, IDisposable
{
    private readonly ClientConfigurationSnapshot _config;
    private readonly IBrokerGrpcTransport _transport;
    private readonly MessageDispatcher _dispatcher;
    private readonly ILogger<ServiceBrokerClientHostedService> _logger;

    private readonly List<EndpointStreamSession> _sessions = [];
    private CancellationTokenSource? _stopAcceptingCts;
    private CancellationTokenSource? _abortExecutionCts;

    public ServiceBrokerClientHostedService(
        ClientConfigurationSnapshot config,
        IBrokerGrpcTransport transport,
        MessageDispatcher dispatcher,
        ILogger<ServiceBrokerClientHostedService> logger)
    {
        _config = config;
        _transport = transport;
        _dispatcher = dispatcher;
        _logger = logger;
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        if (_config.Endpoints.Count == 0)
        {
            return;
        }

        _stopAcceptingCts = new CancellationTokenSource();
        _abortExecutionCts = new CancellationTokenSource();

        foreach (ClientEndpointRegistration endpoint in _config.Endpoints)
        {
            await _transport.RegisterEndpointAsync(endpoint, cancellationToken).ConfigureAwait(false);

            IBrokerConsumeStream stream = await _transport
                .OpenConsumeStreamAsync(endpoint, _abortExecutionCts.Token)
                .ConfigureAwait(false);

            var session = new EndpointStreamSession(endpoint, stream);
            session.PumpTask = RunEndpointPumpAsync(session, _stopAcceptingCts.Token, _abortExecutionCts.Token);
            _sessions.Add(session);
        }

        LogClientStarted(_logger, _config.Options.ApplicationName, _config.Endpoints.Count);
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        if (_sessions.Count == 0)
        {
            return;
        }

        // 1. Stop accepting new deliveries and notify Service to cancel idle WAITFOR waits immediately (<= 2s, NFR-019)
        if (_stopAcceptingCts is not null)
        {
            await _stopAcceptingCts.CancelAsync().ConfigureAwait(false);
        }

        await Task.WhenAll(_sessions.Select(static s => SafeSendDrainAsync(s.Stream))).ConfigureAwait(false);

        // 2. Allow in-flight consumer executions to finish and transmit their ACK up to ShutdownTimeout (FR-018)
        Task[] inFlightSnapshots = _sessions.SelectMany(static s => s.InFlightTasks.Values).ToArray();
        if (inFlightSnapshots.Length > 0)
        {
            using var drainTimeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            drainTimeoutCts.CancelAfter(_config.Options.ShutdownTimeout);
            try
            {
                await Task.WhenAll(inFlightSnapshots).WaitAsync(drainTimeoutCts.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // ShutdownTimeout elapsed -> abort remaining hung consumers so Service rolls back SQL tx cleanly
                if (_abortExecutionCts is not null)
                {
                    await _abortExecutionCts.CancelAsync().ConfigureAwait(false);
                }
            }
        }

        // 3. Half-close client request streams cleanly so Service processes all queued ACKs & commits SQL txs before closing
        await Task.WhenAll(_sessions.Select(static s => SafeCompleteRequestsAsync(s.Stream))).ConfigureAwait(false);

        Task[] pumpTasks = _sessions
            .Where(static s => s.PumpTask is not null)
            .Select(static s => s.PumpTask!)
            .ToArray();

        if (pumpTasks.Length > 0)
        {
            using var closeGraceCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            closeGraceCts.CancelAfter(TimeSpan.FromSeconds(5));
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

        if (_abortExecutionCts is not null)
        {
            await _abortExecutionCts.CancelAsync().ConfigureAwait(false);
        }

        foreach (EndpointStreamSession session in _sessions)
        {
            await session.Stream.DisposeAsync().ConfigureAwait(false);
            if (session.PumpTask is not null)
            {
                try
                {
                    await session.PumpTask.ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    // Expected on shutdown.
                }
            }
        }

        _sessions.Clear();
        Dispose();
    }

    public void Dispose()
    {
        _stopAcceptingCts?.Dispose();
        _stopAcceptingCts = null;
        _abortExecutionCts?.Dispose();
        _abortExecutionCts = null;
    }

    private async Task RunEndpointPumpAsync(
        EndpointStreamSession session,
        CancellationToken stopAcceptingToken,
        CancellationToken abortExecutionToken)
    {
        try
        {
            await foreach (ReceivedClientDelivery delivery in session.Stream
                .ReadDeliveriesAsync(abortExecutionToken)
                .ConfigureAwait(false))
            {
                var completion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                session.InFlightTasks[delivery.DeliveryId] = completion.Task;
                _ = ProcessDeliveryTrackedAsync(session, delivery, completion, stopAcceptingToken, abortExecutionToken);
            }
        }
        catch (OperationCanceledException)
        {
            // Normal shutdown.
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogStreamError(_logger, session.Endpoint.EndpointName, ex);
        }
    }

    private async Task ProcessDeliveryTrackedAsync(
        EndpointStreamSession session,
        ReceivedClientDelivery delivery,
        TaskCompletionSource completion,
        CancellationToken stopAcceptingToken,
        CancellationToken abortExecutionToken)
    {
        try
        {
            await ProcessDeliveryAsync(session, delivery, stopAcceptingToken, abortExecutionToken).ConfigureAwait(false);
        }
        finally
        {
            session.InFlightTasks.TryRemove(delivery.DeliveryId, out _);
            completion.TrySetResult();
        }
    }

    private async Task ProcessDeliveryAsync(
        EndpointStreamSession session,
        ReceivedClientDelivery delivery,
        CancellationToken stopAcceptingToken,
        CancellationToken abortExecutionToken)
    {
        try
        {
            DeliverySettlementRequest settlement = await _dispatcher
                .DispatchAsync(session.Endpoint, delivery, abortExecutionToken)
                .ConfigureAwait(false);

            await session.Stream.SendSettlementAsync(settlement, abortExecutionToken).ConfigureAwait(false);

            // Only replenish flow-control credit if not shutting down
            if (!stopAcceptingToken.IsCancellationRequested)
            {
                await session.Stream.GrantCreditsAsync(1, stopAcceptingToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (abortExecutionToken.IsCancellationRequested)
        {
            // Aborted after ShutdownTimeout; Service rolls back SQL tx cleanly.
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            LogDeliveryProcessingError(_logger, session.Endpoint.EndpointName, delivery.DeliveryId, ex);
        }
    }

    private static async Task SafeSendDrainAsync(IBrokerConsumeStream stream)
    {
        try
        {
            await stream.SendDrainAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is OperationCanceledException or InvalidOperationException or IOException)
        {
            // Stream already closed.
        }
    }

    private static async Task SafeCompleteRequestsAsync(IBrokerConsumeStream stream)
    {
        try
        {
            await stream.CompleteRequestsAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is OperationCanceledException or InvalidOperationException or IOException)
        {
            // Stream already closed.
        }
    }

    [LoggerMessage(
        EventId = 1001,
        Level = LogLevel.Information,
        Message = "ServiceBroker.Net.Client '{ApplicationName}' started with {EndpointCount} active receive endpoint(s).")]
    private static partial void LogClientStarted(ILogger logger, string applicationName, int endpointCount);

    [LoggerMessage(
        EventId = 4001,
        Level = LogLevel.Warning,
        Message = "gRPC ConsumeStream for endpoint '{EndpointName}' encountered a transport error.")]
    private static partial void LogStreamError(ILogger logger, string endpointName, Exception exception);

    [LoggerMessage(
        EventId = 3003,
        Level = LogLevel.Error,
        Message = "Failed to settle delivery '{DeliveryId}' on endpoint '{EndpointName}'.")]
    private static partial void LogDeliveryProcessingError(ILogger logger, string endpointName, string deliveryId, Exception exception);

    private sealed class EndpointStreamSession(ClientEndpointRegistration endpoint, IBrokerConsumeStream stream)
    {
        public ClientEndpointRegistration Endpoint { get; } = endpoint;
        public IBrokerConsumeStream Stream { get; } = stream;
        public ConcurrentDictionary<string, Task> InFlightTasks { get; } = new(StringComparer.Ordinal);
        public Task? PumpTask { get; set; }
    }
}
