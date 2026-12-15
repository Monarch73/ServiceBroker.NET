using System.Globalization;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Tier 2 native SQL Server <c>BEGIN CONVERSATION TIMER</c> delayed redelivery scheduler
/// (<c>FR-037</c>, <c>ADR-008</c>, <c>OQ-04</c>: local target qualifier <c>'CURRENT DATABASE'</c>).
/// Schedules durable delayed redeliveries inside the active <c>RECEIVE</c> transaction (after savepoint rollback)
/// so the conversation group lock releases immediately with zero table polling.
/// </summary>
public sealed partial class DelayedRetryScheduler
{
    private const int MinDelaySeconds = 1;
    private const string CurrentDatabaseBrokerInstance = "CURRENT DATABASE";

    private readonly IDelayedRetryStore _store;
    private readonly IServiceBrokerTransport _transport;
    private readonly IMessageSerializer _serializer;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<DelayedRetryScheduler>? _logger;
    private long _scheduledCount;

    /// <summary>
    /// Initializes a new instance of the <see cref="DelayedRetryScheduler"/> class.
    /// </summary>
    public DelayedRetryScheduler(
        IDelayedRetryStore store,
        IServiceBrokerTransport transport,
        IMessageSerializer serializer,
        ILogger<DelayedRetryScheduler>? logger = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(serializer);

        _store = store;
        _transport = transport;
        _serializer = serializer;
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>Gets the cumulative count of delayed redeliveries scheduled via native <c>BEGIN CONVERSATION TIMER</c>.</summary>
    public long ScheduledCount => Volatile.Read(ref _scheduledCount);

    /// <summary>
    /// Schedules a crash-durable delayed redelivery for <paramref name="endpoint"/> on <paramref name="transaction"/>.
    /// </summary>
    public async Task<Guid> ScheduleAsync(
        ITopologyModel model,
        EndpointTopologyModel endpoint,
        IBrokerTransactionContext transaction,
        MessageEnvelope originalEnvelope,
        int delaySeconds,
        int immediateRetryAttempts,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(model);
        ArgumentNullException.ThrowIfNull(endpoint);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(originalEnvelope);

        int clampedDelaySeconds = Math.Max(MinDelaySeconds, delaySeconds);
        int currentRedelivery = 0;
        if (originalEnvelope.Headers.TryGetValue(ServiceBrokerHeaders.RedeliveryCount, out string? existingRaw)
            && int.TryParse(existingRaw, NumberStyles.Integer, CultureInfo.InvariantCulture, out int parsed)
            && parsed >= 0)
        {
            currentRedelivery = parsed;
        }

        int nextRedelivery = currentRedelivery + 1;
        var updatedHeaders = new Dictionary<string, string>(originalEnvelope.Headers, StringComparer.OrdinalIgnoreCase)
        {
            [ServiceBrokerHeaders.RedeliveryCount] = nextRedelivery.ToString(CultureInfo.InvariantCulture),
            [ServiceBrokerHeaders.RetryCount] = immediateRetryAttempts.ToString(CultureInfo.InvariantCulture),
        };

        originalEnvelope.Headers.TryGetValue(ServiceBrokerHeaders.PartitionKey, out string? partitionKey);
        if (string.IsNullOrWhiteSpace(partitionKey))
        {
            partitionKey = null;
        }

        MessageEnvelope updatedEnvelope = originalEnvelope with { Headers = updatedHeaders };
        ReadOnlyMemory<byte> updatedBytes = _serializer.SerializeEnvelope(updatedEnvelope);

        // Open self-dialog on retry service targeting 'CURRENT DATABASE' (OQ-04, ADR-008)
        Guid timerHandle = await _transport.BeginDialogAsync(
            transaction,
            model.RetryServiceUri,
            model.RetryServiceUri,
            model.RetryContractUri,
            brokerInstanceSpecifier: CurrentDatabaseBrokerInstance,
            cancellationToken: cancellationToken).ConfigureAwait(false);

        DateTimeOffset now = _timeProvider.GetUtcNow();
        DateTimeOffset dueAt = now.AddSeconds(clampedDelaySeconds);
        await _store.InsertAsync(
            transaction,
            model.SchemaName,
            timerHandle,
            endpoint.ServiceUri,
            partitionKey,
            updatedBytes,
            now.UtcDateTime,
            dueAt.UtcDateTime,
            nextRedelivery,
            cancellationToken).ConfigureAwait(false);

        await _transport.BeginConversationTimerAsync(
            transaction,
            timerHandle,
            clampedDelaySeconds,
            cancellationToken).ConfigureAwait(false);

        Interlocked.Increment(ref _scheduledCount);
        ServiceBrokerMetrics.RecordMessageRetried(endpoint.EndpointName, ServiceBrokerDiagnostics.RetryTiers.Delayed);
        if (_logger is not null)
        {
            LogDelayedRedeliveryScheduled(_logger, endpoint.EndpointName, originalEnvelope.MessageId, nextRedelivery, clampedDelaySeconds);
        }

        return timerHandle;
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.DelayedRedeliveryScheduled,
        EventName = "DelayedRedeliveryScheduled",
        Level = LogLevel.Warning,
        Message = "Scheduled native DialogTimer delayed redelivery #{RedeliveryAttempt} for message {MessageId} on endpoint '{EndpointName}' in {DelaySeconds}s.")]
    private static partial void LogDelayedRedeliveryScheduled(ILogger logger, string endpointName, Guid messageId, int redeliveryAttempt, int delaySeconds);
}
