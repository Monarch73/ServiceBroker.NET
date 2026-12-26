using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Resilience;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Per-stream coordinator owning one <see cref="BatchDeliveryCollector"/> per batch message type URN
/// configured on the endpoint. Never shared across stream reconnects.
/// </summary>
internal sealed partial class StreamBatchCoordinator : IAsyncDisposable
{
    private readonly ClientEndpointRegistration _endpoint;
    private readonly IBrokerConsumeStream _stream;
    private readonly StreamDeliveryTracker _deliveryTracker;
    private readonly DeliveryExecutionCoordinator _deliveryCoordinator;
    private readonly ILogger _logger;
    private readonly CancellationToken _stopAcceptingToken;
    private readonly CancellationToken _streamAbortToken;
    private readonly Dictionary<string, BatchDeliveryCollector> _collectors;

    public StreamBatchCoordinator(
        ClientEndpointRegistration endpoint,
        IBrokerConsumeStream stream,
        StreamDeliveryTracker deliveryTracker,
        DeliveryExecutionCoordinator deliveryCoordinator,
        TimeProvider timeProvider,
        ILogger logger,
        CancellationToken stopAcceptingToken,
        CancellationToken streamAbortToken)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        ArgumentNullException.ThrowIfNull(stream);
        ArgumentNullException.ThrowIfNull(deliveryTracker);
        ArgumentNullException.ThrowIfNull(deliveryCoordinator);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentNullException.ThrowIfNull(logger);

        _endpoint = endpoint;
        _stream = stream;
        _deliveryTracker = deliveryTracker;
        _deliveryCoordinator = deliveryCoordinator;
        _logger = logger;
        _stopAcceptingToken = stopAcceptingToken;
        _streamAbortToken = streamAbortToken;
        _collectors = new Dictionary<string, BatchDeliveryCollector>(StringComparer.Ordinal);

        foreach (ConsumerMessageBinding binding in endpoint.ConsumerBindings)
        {
            if (!binding.IsBatch || binding.BatchOptions is null)
            {
                continue;
            }

            string urn = binding.MessageTypeUrn;
            _collectors[urn] = new BatchDeliveryCollector(
                binding.MessageType,
                binding.BatchOptions,
                timeProvider,
                (messageType, items, mode, abortToken) => FlushItemsAsync(urn, messageType, items, mode, abortToken),
                streamAbortToken);
        }
    }

    public bool TryEnqueue(string messageTypeUrn, BufferedBatchItem item)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(messageTypeUrn);
        ArgumentNullException.ThrowIfNull(item);

        return _collectors.TryGetValue(messageTypeUrn, out BatchDeliveryCollector? collector)
            && collector.TryEnqueue(item);
    }

    public Task FlushAllAsync(
        BatchCompletionMode mode,
        bool closeCollectors = false,
        CancellationToken cancellationToken = default)
    {
        if (_collectors.Count == 0)
        {
            return Task.CompletedTask;
        }

        var tasks = new Task[_collectors.Count];
        int index = 0;
        foreach (BatchDeliveryCollector collector in _collectors.Values)
        {
            tasks[index++] = collector.FlushAsync(mode, closeCollectors, cancellationToken);
        }

        return Task.WhenAll(tasks);
    }

    public Task AbortAsync()
    {
        if (_collectors.Count == 0)
        {
            return Task.CompletedTask;
        }

        var tasks = new Task[_collectors.Count];
        int index = 0;
        foreach (BatchDeliveryCollector collector in _collectors.Values)
        {
            tasks[index++] = collector.AbortAsync();
        }

        return Task.WhenAll(tasks);
    }

    public async ValueTask DisposeAsync()
    {
        foreach (BatchDeliveryCollector collector in _collectors.Values)
        {
            await collector.DisposeAsync().ConfigureAwait(false);
        }
    }

    private Task FlushItemsAsync(
        string messageTypeUrn,
        Type messageType,
        IReadOnlyList<BufferedBatchItem> items,
        BatchCompletionMode mode,
        CancellationToken abortToken)
    {
        LogBatchFlushed(_logger, _endpoint.EndpointName, messageTypeUrn, items.Count, mode);
        return _deliveryCoordinator.ExecuteBatchAsync(
            _endpoint,
            _stream,
            _deliveryTracker,
            messageType,
            items,
            mode,
            _stopAcceptingToken,
            abortToken);
    }

    [LoggerMessage(
        EventId = ClientLogEventIds.BatchFlushed,
        EventName = "BatchFlushed",
        Level = LogLevel.Debug,
        Message = "Flushing batch of {BatchSize} '{MessageTypeUrn}' message(s) on endpoint '{EndpointName}' ({CompletionMode}).")]
    private static partial void LogBatchFlushed(
        ILogger logger,
        string endpointName,
        string messageTypeUrn,
        int batchSize,
        BatchCompletionMode completionMode);
}
