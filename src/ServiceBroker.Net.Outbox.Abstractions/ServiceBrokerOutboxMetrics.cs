using System.Diagnostics.Metrics;
using ServiceBroker.Net.Diagnostics;

namespace ServiceBroker.Net.Outbox;

/// <summary>
/// OpenTelemetry counters for transactional outbox and consumer inbox operations,
/// attached directly to <see cref="ServiceBrokerMetrics.Meter"/>.
/// </summary>
public static class ServiceBrokerOutboxMetrics
{
    /// <summary>Instrument name for outbox messages enqueued.</summary>
    public const string OutboxEnqueuedName = "servicebroker.outbox.enqueued";

    /// <summary>Instrument name for outbox messages delivered to the broker.</summary>
    public const string OutboxDeliveredName = "servicebroker.outbox.delivered";

    /// <summary>Instrument name for failed outbox delivery attempts.</summary>
    public const string OutboxDeliveryFailuresName = "servicebroker.outbox.delivery_failures";

    /// <summary>Instrument name for consumer inbox messages processed and committed.</summary>
    public const string InboxProcessedName = "servicebroker.inbox.processed";

    /// <summary>Instrument name for duplicate consumer deliveries skipped by the inbox.</summary>
    public const string InboxDuplicatesSkippedName = "servicebroker.inbox.duplicates_skipped";

    /// <summary>Instrument name for expired consumer inbox records purged.</summary>
    public const string InboxPurgedName = "servicebroker.inbox.purged";

    /// <summary>Instrument name for delivered outbox messages purged.</summary>
    public const string OutboxPurgedName = "servicebroker.outbox.purged";

    private static readonly Counter<long> OutboxEnqueuedCounter = ServiceBrokerMetrics.Meter.CreateCounter<long>(
        OutboxEnqueuedName,
        unit: "{message}",
        description: "Total outgoing messages staged in the transactional outbox.");

    private static readonly Counter<long> OutboxDeliveredCounter = ServiceBrokerMetrics.Meter.CreateCounter<long>(
        OutboxDeliveredName,
        unit: "{message}",
        description: "Total transactional outbox messages delivered to the broker.");

    private static readonly Counter<long> OutboxDeliveryFailuresCounter = ServiceBrokerMetrics.Meter.CreateCounter<long>(
        OutboxDeliveryFailuresName,
        unit: "{message}",
        description: "Total failed transactional outbox delivery attempts.");

    private static readonly Counter<long> InboxProcessedCounter = ServiceBrokerMetrics.Meter.CreateCounter<long>(
        InboxProcessedName,
        unit: "{message}",
        description: "Total consumer messages processed and committed with inbox deduplication.");

    private static readonly Counter<long> InboxDuplicatesSkippedCounter = ServiceBrokerMetrics.Meter.CreateCounter<long>(
        InboxDuplicatesSkippedName,
        unit: "{message}",
        description: "Total duplicate consumer deliveries skipped by the inbox.");

    private static readonly Counter<long> InboxPurgedCounter = ServiceBrokerMetrics.Meter.CreateCounter<long>(
        InboxPurgedName,
        unit: "{row}",
        description: "Total expired consumer inbox rows purged by cleanup sweeps.");

    private static readonly Counter<long> OutboxPurgedCounter = ServiceBrokerMetrics.Meter.CreateCounter<long>(
        OutboxPurgedName,
        unit: "{row}",
        description: "Total delivered outbox rows purged by cleanup sweeps.");

    /// <summary>Records one or more messages enqueued in the transactional outbox.</summary>
    /// <param name="operationKind">The operation kind (<see cref="OutboxOperationKind.Send"/> or <see cref="OutboxOperationKind.Publish"/>).</param>
    /// <param name="count">The number of messages enqueued.</param>
    public static void RecordOutboxEnqueued(OutboxOperationKind operationKind, long count = 1) =>
        OutboxEnqueuedCounter.Add(
            count,
            new KeyValuePair<string, object?>("servicebroker.outbox.operation", operationKind.ToString()));

    /// <summary>Records one or more outbox messages delivered to the broker.</summary>
    /// <param name="operationKind">The operation kind (<see cref="OutboxOperationKind.Send"/> or <see cref="OutboxOperationKind.Publish"/>).</param>
    /// <param name="count">The number of messages delivered.</param>
    public static void RecordOutboxDelivered(OutboxOperationKind operationKind, long count = 1) =>
        OutboxDeliveredCounter.Add(
            count,
            new KeyValuePair<string, object?>("servicebroker.outbox.operation", operationKind.ToString()));

    /// <summary>Records one or more failed outbox delivery attempts.</summary>
    /// <param name="operationKind">The operation kind (<see cref="OutboxOperationKind.Send"/> or <see cref="OutboxOperationKind.Publish"/>).</param>
    /// <param name="count">The number of failed delivery attempts.</param>
    public static void RecordOutboxDeliveryFailure(OutboxOperationKind operationKind, long count = 1) =>
        OutboxDeliveryFailuresCounter.Add(
            count,
            new KeyValuePair<string, object?>("servicebroker.outbox.operation", operationKind.ToString()));

    /// <summary>Records a consumer message processed and committed with inbox deduplication.</summary>
    /// <param name="endpointName">The receive endpoint name.</param>
    public static void RecordInboxProcessed(string endpointName) =>
        InboxProcessedCounter.Add(
            1,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.MessagingDestinationName, endpointName));

    /// <summary>Records a duplicate consumer delivery skipped by the inbox.</summary>
    /// <param name="endpointName">The receive endpoint name.</param>
    public static void RecordInboxDuplicateSkipped(string endpointName) =>
        InboxDuplicatesSkippedCounter.Add(
            1,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.MessagingDestinationName, endpointName));

    /// <summary>Records expired consumer inbox rows purged by cleanup sweeps.</summary>
    /// <param name="count">The number of purged rows.</param>
    public static void RecordInboxPurged(long count)
    {
        if (count > 0)
        {
            InboxPurgedCounter.Add(count);
        }
    }

    /// <summary>Records delivered outbox rows purged by cleanup sweeps.</summary>
    /// <param name="count">The number of purged rows.</param>
    public static void RecordOutboxPurged(long count)
    {
        if (count > 0)
        {
            OutboxPurgedCounter.Add(count);
        }
    }
}
