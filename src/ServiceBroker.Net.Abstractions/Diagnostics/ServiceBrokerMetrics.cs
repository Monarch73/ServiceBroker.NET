using System.Diagnostics;
using System.Diagnostics.Metrics;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Diagnostics;

/// <summary>
/// Shared OpenTelemetry <see cref="System.Diagnostics.Metrics.Meter"/> instruments for both
/// <c>ServiceBroker.Net.Client</c> and <c>ServiceBroker.Net.Service</c> (<c>FR-040</c>, <c>FR-025</c>, <c>FR-039</c>).
/// </summary>
public static class ServiceBrokerMetrics
{
    /// <summary>The canonical OpenTelemetry <see cref="System.Diagnostics.Metrics.Meter"/> name.</summary>
    public const string MeterName = "ServiceBroker.Net";

    /// <summary>The shared <see cref="System.Diagnostics.Metrics.Meter"/> instance.</summary>
    public static readonly Meter Meter = new(MeterName, "2.0.0");

    private static readonly Counter<long> MessagesSentCounter = Meter.CreateCounter<long>(
        "servicebroker.messages.sent",
        unit: "{message}",
        description: "Total messages sent point-to-point.");

    private static readonly Counter<long> MessagesPublishedCounter = Meter.CreateCounter<long>(
        "servicebroker.messages.published",
        unit: "{message}",
        description: "Total events published.");

    private static readonly Counter<long> MessagesScheduledCounter = Meter.CreateCounter<long>(
        "servicebroker.messages.scheduled",
        unit: "{message}",
        description: "Total messages scheduled for future delivery.");

    private static readonly Counter<long> ScheduledMessagesDispatchedCounter = Meter.CreateCounter<long>(
        "servicebroker.messages.schedule_dispatched",
        unit: "{message}",
        description: "Total scheduled messages dispatched upon timer expiration.");

    private static readonly Counter<long> ScheduledMessagesCancelledCounter = Meter.CreateCounter<long>(
        "servicebroker.messages.schedule_cancelled",
        unit: "{message}",
        description: "Total pending scheduled messages cancelled prior to dispatch.");

    private static readonly Counter<long> PublishUnsubscribedCounter = Meter.CreateCounter<long>(
        "servicebroker.publish.unsubscribed",
        unit: "{message}",
        description: "Total events published with zero active subscribers (FR-025).");

    private static readonly Counter<long> PublishAlternateRoutedCounter = Meter.CreateCounter<long>(
        "servicebroker.publish.alternate_routed",
        unit: "{message}",
        description: "Total unroutable published events routed to a configured alternate endpoint.");

    private static readonly Counter<long> MessagesReceivedCounter = Meter.CreateCounter<long>(
        "servicebroker.messages.received",
        unit: "{message}",
        description: "Total messages received from SQL Service Broker or gRPC stream.");

    private static readonly Counter<long> MessagesConsumedCounter = Meter.CreateCounter<long>(
        "servicebroker.messages.consumed",
        unit: "{message}",
        description: "Total messages settled by client consumers.");

    private static readonly Counter<long> MessagesRetriedCounter = Meter.CreateCounter<long>(
        "servicebroker.messages.retried",
        unit: "{message}",
        description: "Total immediate and delayed retry attempts scheduled.");

    private static readonly Counter<long> MessagesDeadLetteredCounter = Meter.CreateCounter<long>(
        "servicebroker.messages.dead_lettered",
        unit: "{message}",
        description: "Total messages routed to native SQL Service Broker dead-letter queues.");

    private static readonly Counter<long> QueueDisabledCounter = Meter.CreateCounter<long>(
        "servicebroker.queue.disabled",
        unit: "{event}",
        description: "Total SQL error 9617 / disabled queue detections (FR-039).");

    private static readonly Counter<long> DialogErrorsCounter = Meter.CreateCounter<long>(
        "servicebroker.dialog.errors",
        unit: "{event}",
        description: "Total Service Broker Error system messages handled (SPEC-08 §6).");

    private static readonly Counter<long> PoisonQuarantinedCounter = Meter.CreateCounter<long>(
        "servicebroker.poison.quarantined",
        unit: "{message}",
        description: "Total messages quarantined to DLQ by PoisonMessageGuard (FR-039).");

    private static readonly Counter<long> LeasesExpiredCounter = Meter.CreateCounter<long>(
        "servicebroker.leases.expired",
        unit: "{event}",
        description: "Total delivery leases expired without settlement (FR-046).");

    private static readonly UpDownCounter<long> ActiveGrpcStreamsCounter = Meter.CreateUpDownCounter<long>(
        "servicebroker.grpc.streams.active",
        unit: "{stream}",
        description: "Current number of active bidirectional gRPC ConsumeStream sessions.");

    private static readonly UpDownCounter<long> ActiveSqlWorkersCounter = Meter.CreateUpDownCounter<long>(
        "servicebroker.sql.workers.active",
        unit: "{worker}",
        description: "Current number of active SQL Server WAITFOR (RECEIVE) workers.");

    private static readonly Histogram<double> ProcessDurationMsHistogram = Meter.CreateHistogram<double>(
        "servicebroker.message.process.duration",
        unit: "ms",
        description: "Client consumer message processing duration in milliseconds.");

    private static readonly Histogram<int> BatchSizeHistogram = Meter.CreateHistogram<int>(
        "servicebroker.batch.size",
        unit: "{message}",
        description: "Number of messages processed per client batch consumer invocation.");

    private static readonly Histogram<double> BatchProcessDurationMsHistogram = Meter.CreateHistogram<double>(
        "servicebroker.batch.process.duration",
        unit: "ms",
        description: "Client batch consumer processing duration in milliseconds.");

    private static readonly Histogram<int> SqlReceiveBatchSizeHistogram = Meter.CreateHistogram<int>(
        "servicebroker.sql.receive.batch_size",
        unit: "{message}",
        description: "Number of messages returned per non-empty SQL RECEIVE batch.");

    private static readonly Counter<long> AuthAttemptsCounter = Meter.CreateCounter<long>(
        "servicebroker.auth.attempts",
        unit: "{attempt}",
        description: "Total gRPC client authentication attempts grouped by scheme and outcome.");

    private static readonly Counter<long> AuthzDeniedCounter = Meter.CreateCounter<long>(
        "servicebroker.authz.denied",
        unit: "{event}",
        description: "Total gRPC authorization denials grouped by ACL operation and scheme.");

    private static readonly Counter<long> KillSwitchTransitionsCounter = Meter.CreateCounter<long>(
        "servicebroker.kill_switch.transitions",
        unit: "{transition}",
        description: "Total kill switch state transitions grouped by endpoint and target state.");

    private static readonly Counter<long> CircuitBreakerTransitionsCounter = Meter.CreateCounter<long>(
        "servicebroker.circuit_breaker.transitions",
        unit: "{transition}",
        description: "Total circuit breaker state transitions grouped by endpoint and target state.");

    private static readonly Counter<long> CircuitBreakerRejectedCounter = Meter.CreateCounter<long>(
        "servicebroker.circuit_breaker.rejected",
        unit: "{message}",
        description: "Total message deliveries rejected immediately while a circuit breaker is open.");

    private static readonly Histogram<double> RateLimitWaitDurationMsHistogram = Meter.CreateHistogram<double>(
        "servicebroker.rate_limit.wait.duration",
        unit: "ms",
        description: "Duration spent waiting for a rate-limit permit in milliseconds.");

    private static readonly Counter<long> FaultsPublishedCounter = Meter.CreateCounter<long>(
        "servicebroker.faults.published",
        unit: "{fault}",
        description: "Total Fault<T> events published after terminal consumer failures.");

    private static readonly Counter<long> ObserverErrorsCounter = Meter.CreateCounter<long>(
        "servicebroker.observers.errors",
        unit: "{error}",
        description: "Total isolated exceptions thrown by lifecycle observers.");

    private static readonly UpDownCounter<long> TemporaryEndpointsActiveCounter = Meter.CreateUpDownCounter<long>(
        "servicebroker.temporary_endpoints.active",
        unit: "{endpoint}",
        description: "Current number of active temporary fan-out endpoints.");

    private static readonly Counter<long> TemporaryEndpointsCreatedCounter = Meter.CreateCounter<long>(
        "servicebroker.temporary_endpoints.created",
        unit: "{endpoint}",
        description: "Total temporary fan-out endpoints created.");

    private static readonly Counter<long> TemporaryEndpointsRemovedCounter = Meter.CreateCounter<long>(
        "servicebroker.temporary_endpoints.removed",
        unit: "{endpoint}",
        description: "Total temporary fan-out endpoints removed, grouped by bounded teardown reason.");

    private static readonly Counter<long> TemporaryEndpointsReapDeferredCounter = Meter.CreateCounter<long>(
        "servicebroker.temporary_endpoints.reap_deferred",
        unit: "{event}",
        description: "Total temporary endpoint drop attempts deferred due to SQL lock contention.");

    private static readonly Counter<long> RecurringSchedulesUpsertedCounter = Meter.CreateCounter<long>(
        "servicebroker.recurring.upserted",
        unit: "{schedule}",
        description: "Total recurring CRON schedule upsert operations.");

    private static readonly Counter<long> RecurringSchedulesFiredCounter = Meter.CreateCounter<long>(
        "servicebroker.recurring.fired",
        unit: "{message}",
        description: "Total recurring CRON schedule firings grouped by destination and bounded trigger kind.");

    private static readonly Counter<long> RecurringSchedulesMisfiresSkippedCounter = Meter.CreateCounter<long>(
        "servicebroker.recurring.misfires_skipped",
        unit: "{event}",
        description: "Total recurring CRON misfires skipped according to SkipMissed policy.");

    private static readonly Counter<long> RecurringSchedulesPausedCounter = Meter.CreateCounter<long>(
        "servicebroker.recurring.paused",
        unit: "{schedule}",
        description: "Total recurring CRON schedule pause operations.");

    private static readonly Counter<long> RecurringSchedulesResumedCounter = Meter.CreateCounter<long>(
        "servicebroker.recurring.resumed",
        unit: "{schedule}",
        description: "Total recurring CRON schedule resume operations.");

    private static readonly Counter<long> RecurringSchedulesDeletedCounter = Meter.CreateCounter<long>(
        "servicebroker.recurring.deleted",
        unit: "{schedule}",
        description: "Total recurring CRON schedule delete operations.");

    private static readonly Counter<long> TSqlMessagesReceivedCounter = Meter.CreateCounter<long>(
        "servicebroker.tsql.messages.received",
        unit: "{message}",
        description: "Total messages received from the native T-SQL enqueue bridge.");

    private static readonly Counter<long> TSqlDialogsRotatedCounter = Meter.CreateCounter<long>(
        "servicebroker.tsql.dialogs.rotated",
        unit: "{dialog}",
        description: "Total expired T-SQL initiator dialog pool entries rotated asynchronously.");

    private static readonly Counter<long> TSqlDialogsCleanedCounter = Meter.CreateCounter<long>(
        "servicebroker.tsql.dialogs.cleaned",
        unit: "{dialog}",
        description: "Total EndDialog and Error system messages drained from the T-SQL initiator queue.");

    /// <summary>Records one or more point-to-point sent messages.</summary>
    public static void RecordMessageSent(string destinationEndpoint, string component, long count = 1) =>
        MessagesSentCounter.Add(
            count,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.MessagingDestinationName, destinationEndpoint),
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.ServiceBrokerComponent, component));

    /// <summary>Records one or more published events.</summary>
    public static void RecordMessagePublished(string messageType, string component, long count = 1) =>
        MessagesPublishedCounter.Add(
            count,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.ServiceBrokerMessageType, messageType),
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.ServiceBrokerComponent, component));

    /// <summary>Records a message scheduled for future delivery.</summary>
    public static void RecordMessageScheduled(string destinationOrMessageType, string component) =>
        MessagesScheduledCounter.Add(
            1,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.MessagingDestinationName, destinationOrMessageType),
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.ServiceBrokerComponent, component));

    /// <summary>Records a scheduled message dispatched after its timer fired.</summary>
    public static void RecordScheduledMessageDispatched(string destinationOrMessageType) =>
        ScheduledMessagesDispatchedCounter.Add(
            1,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.MessagingDestinationName, destinationOrMessageType));

    /// <summary>Records a pending scheduled message cancelled before dispatch.</summary>
    public static void RecordScheduledMessageCancelled(string component) =>
        ScheduledMessagesCancelledCounter.Add(
            1,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.ServiceBrokerComponent, component));

    /// <summary>Records an event published with zero registered subscribers (<c>FR-025</c>).</summary>
    public static void RecordPublishUnsubscribed(string messageType) =>
        PublishUnsubscribedCounter.Add(
            1,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.ServiceBrokerMessageType, messageType));

    /// <summary>
    /// Records an unroutable published event routed to an alternate endpoint. Never pass a routing key as a tag value.
    /// </summary>
    /// <param name="alternateEndpoint">The configured alternate endpoint name.</param>
    /// <param name="messageType">The logical message type URN.</param>
    public static void RecordPublishAlternateRouted(string alternateEndpoint, string messageType) =>
        PublishAlternateRoutedCounter.Add(
            1,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.MessagingDestinationName, alternateEndpoint),
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.ServiceBrokerMessageType, messageType));

    /// <summary>Records messages received from SQL Server or over a gRPC stream.</summary>
    public static void RecordMessageReceived(string endpointName, string component, long count = 1) =>
        MessagesReceivedCounter.Add(
            count,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.MessagingDestinationName, endpointName),
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.ServiceBrokerComponent, component));

    /// <summary>Records a settled consumer delivery together with its outcome and processing duration.</summary>
    public static void RecordMessageConsumed(string endpointName, string outcome, double durationMs)
    {
        var tags = new TagList
        {
            { ServiceBrokerDiagnostics.Tags.MessagingDestinationName, endpointName },
            { ServiceBrokerDiagnostics.Tags.ServiceBrokerOutcome, outcome },
            { ServiceBrokerDiagnostics.Tags.ServiceBrokerComponent, ServiceBrokerDiagnostics.Components.Client },
        };
        MessagesConsumedCounter.Add(1, tags);
        ProcessDurationMsHistogram.Record(durationMs, tags);
    }

    /// <summary>
    /// Records a settled client batch consumer invocation together with its completion mode, outcome, size, and processing duration.
    /// </summary>
    /// <param name="destinationName">The cardinality-safe destination name (use <see cref="ServiceBrokerDiagnostics.GetMetricDestinationName"/> for temporary endpoints).</param>
    /// <param name="completionMode">The bounded batch completion mode (see <see cref="ServiceBrokerDiagnostics.BatchCompletionModes"/>).</param>
    /// <param name="outcome">The bounded settlement outcome (see <see cref="ServiceBrokerDiagnostics.Outcomes"/>).</param>
    /// <param name="batchSize">The number of messages included in the batch invocation.</param>
    /// <param name="durationMs">The batch processing duration in milliseconds.</param>
    public static void RecordBatchConsumed(
        string destinationName,
        string completionMode,
        string outcome,
        int batchSize,
        double durationMs)
    {
        var tags = new TagList
        {
            { ServiceBrokerDiagnostics.Tags.MessagingDestinationName, destinationName },
            { ServiceBrokerDiagnostics.Tags.ServiceBrokerBatchCompletionMode, completionMode },
            { ServiceBrokerDiagnostics.Tags.ServiceBrokerOutcome, outcome },
            { ServiceBrokerDiagnostics.Tags.ServiceBrokerComponent, ServiceBrokerDiagnostics.Components.Client },
        };
        BatchSizeHistogram.Record(batchSize, tags);
        BatchProcessDurationMsHistogram.Record(durationMs, tags);
    }

    /// <summary>Records an immediate or delayed retry attempt.</summary>
    public static void RecordMessageRetried(string endpointName, string retryTier) =>
        MessagesRetriedCounter.Add(
            1,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.MessagingDestinationName, endpointName),
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.ServiceBrokerRetryTier, retryTier));

    /// <summary>Records a message routed to a native dead-letter queue.</summary>
    public static void RecordMessageDeadLettered(string endpointName, DeadLetterReason reason) =>
        MessagesDeadLetteredCounter.Add(
            1,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.MessagingDestinationName, endpointName),
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.ServiceBrokerDlqReason, reason.ToString()));

    /// <summary>Records a SQL error <c>9617</c> / disabled queue detection (<c>FR-039</c>).</summary>
    public static void RecordQueueDisabled(string endpointName) =>
        QueueDisabledCounter.Add(
            1,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.MessagingDestinationName, endpointName));

    /// <summary>Records a SQL Service Broker <c>Error</c> system message (<c>SPEC-08</c> §6).</summary>
    public static void RecordDialogError(string queueName) =>
        DialogErrorsCounter.Add(
            1,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.MessagingDestinationName, queueName));

    /// <summary>Records a poison message quarantined to native DLQ by <c>PoisonMessageGuard</c>.</summary>
    public static void RecordPoisonQuarantined(string endpointName) =>
        PoisonQuarantinedCounter.Add(
            1,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.MessagingDestinationName, endpointName));

    /// <summary>Records a delivery lease expiration rollback.</summary>
    public static void RecordLeaseExpired(string endpointName) =>
        LeasesExpiredCounter.Add(
            1,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.MessagingDestinationName, endpointName));

    /// <summary>Adjusts the active gRPC <c>ConsumeStream</c> count (+1 on connect, -1 on disconnect).</summary>
    public static void AdjustActiveGrpcStreams(string endpointName, string component, long delta) =>
        ActiveGrpcStreamsCounter.Add(
            delta,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.MessagingDestinationName, endpointName),
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.ServiceBrokerComponent, component));

    /// <summary>Adjusts the active SQL receive worker count (+1 on worker start, -1 on worker exit).</summary>
    public static void AdjustActiveSqlWorkers(string endpointName, long delta) =>
        ActiveSqlWorkersCounter.Add(
            delta,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.MessagingDestinationName, endpointName));

    /// <summary>Records the size of a non-empty SQL <c>RECEIVE</c> batch.</summary>
    public static void RecordSqlReceiveBatchSize(string endpointName, int batchSize) =>
        SqlReceiveBatchSizeHistogram.Record(
            batchSize,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.MessagingDestinationName, endpointName));

    /// <summary>
    /// Records a gRPC client authentication attempt using bounded-cardinality scheme and outcome tags only.
    /// Never pass raw principal identifiers, tokens, or dynamic targets.
    /// </summary>
    /// <param name="scheme">The authentication scheme name.</param>
    /// <param name="outcome">The bounded authentication outcome (for example <c>"succeeded"</c> or <c>"failed"</c>).</param>
    public static void RecordAuthenticationAttempt(string scheme, string outcome) =>
        AuthAttemptsCounter.Add(
            1,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.ServiceBrokerAuthScheme, scheme),
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.ServiceBrokerAuthOutcome, outcome));

    /// <summary>
    /// Records a gRPC client authorization denial using bounded-cardinality operation and scheme tags only.
    /// Never pass raw principal identifiers, ACL rules, or dynamic targets.
    /// </summary>
    /// <param name="operation">The ACL operation identifier that was denied.</param>
    /// <param name="scheme">The authentication scheme name.</param>
    public static void RecordAuthorizationDenied(string operation, string scheme) =>
        AuthzDeniedCounter.Add(
            1,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.ServiceBrokerAclOperation, operation),
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.ServiceBrokerAuthScheme, scheme));

    /// <summary>
    /// Records a kill switch state transition using bounded-cardinality endpoint and state tags.
    /// </summary>
    /// <param name="endpointName">The receive endpoint name.</param>
    /// <param name="state">The target resilience state (see <see cref="ServiceBrokerDiagnostics.ResilienceStates"/>).</param>
    public static void RecordKillSwitchStateTransition(string endpointName, string state) =>
        KillSwitchTransitionsCounter.Add(
            1,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.MessagingDestinationName, endpointName),
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.ServiceBrokerResilienceState, state));

    /// <summary>
    /// Records a circuit breaker state transition using bounded-cardinality endpoint and state tags.
    /// </summary>
    /// <param name="endpointName">The receive endpoint name.</param>
    /// <param name="state">The target resilience state (see <see cref="ServiceBrokerDiagnostics.ResilienceStates"/>).</param>
    public static void RecordCircuitBreakerStateTransition(string endpointName, string state) =>
        CircuitBreakerTransitionsCounter.Add(
            1,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.MessagingDestinationName, endpointName),
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.ServiceBrokerResilienceState, state));

    /// <summary>
    /// Records a message delivery rejected immediately because the endpoint circuit breaker is open.
    /// </summary>
    /// <param name="endpointName">The receive endpoint name.</param>
    public static void RecordCircuitBreakerRejected(string endpointName) =>
        CircuitBreakerRejectedCounter.Add(
            1,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.MessagingDestinationName, endpointName));

    /// <summary>
    /// Records the time spent waiting to acquire a rate-limit permit on a receive endpoint.
    /// </summary>
    /// <param name="endpointName">The receive endpoint name.</param>
    /// <param name="waitDurationMs">The wait duration in milliseconds.</param>
    public static void RecordRateLimitWait(string endpointName, double waitDurationMs) =>
        RateLimitWaitDurationMsHistogram.Record(
            waitDurationMs,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.MessagingDestinationName, endpointName));

    /// <summary>
    /// Records one or more published <c>Fault&lt;T&gt;</c> events.
    /// </summary>
    /// <param name="endpointName">The receive endpoint name where the terminal failure occurred.</param>
    /// <param name="component">The emitting component (see <see cref="ServiceBrokerDiagnostics.Components"/>).</param>
    /// <param name="count">Number of fault events published (default 1).</param>
    public static void RecordFaultPublished(string endpointName, string component, long count = 1) =>
        FaultsPublishedCounter.Add(
            count,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.MessagingDestinationName, endpointName),
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.ServiceBrokerComponent, component));

    /// <summary>
    /// Records an isolated exception thrown by a lifecycle observer using a bounded-cardinality observer kind tag.
    /// </summary>
    /// <param name="observerKind">The observer kind (see <see cref="ServiceBrokerDiagnostics.ObserverKinds"/>).</param>
    public static void RecordObserverError(string observerKind) =>
        ObserverErrorsCounter.Add(
            1,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.ServiceBrokerObserverKind, observerKind));

    /// <summary>
    /// Adjusts the gauge of active temporary fan-out endpoints (+1 on creation, -1 on removal).
    /// </summary>
    /// <param name="delta">The signed change in active temporary endpoint count.</param>
    public static void AdjustActiveTemporaryEndpoints(long delta) =>
        TemporaryEndpointsActiveCounter.Add(delta);

    /// <summary>
    /// Records creation of a temporary fan-out endpoint.
    /// </summary>
    public static void RecordTemporaryEndpointCreated() =>
        TemporaryEndpointsCreatedCounter.Add(1);

    /// <summary>
    /// Records removal of a temporary fan-out endpoint using a bounded teardown reason tag.
    /// </summary>
    /// <param name="reason">The bounded teardown reason (see <see cref="ServiceBrokerDiagnostics.TemporaryTeardownReasons"/>).</param>
    public static void RecordTemporaryEndpointRemoved(string reason) =>
        TemporaryEndpointsRemovedCounter.Add(
            1,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.ServiceBrokerTemporaryTeardownReason, reason));

    /// <summary>
    /// Records a temporary endpoint SQL drop attempt deferred due to lock contention or in-use state.
    /// </summary>
    public static void RecordTemporaryEndpointReapDeferred() =>
        TemporaryEndpointsReapDeferredCounter.Add(1);

    /// <summary>
    /// Records a recurring CRON schedule upsert using a bounded-cardinality component tag only.
    /// </summary>
    /// <param name="component">The emitting component (see <see cref="ServiceBrokerDiagnostics.Components"/>).</param>
    public static void RecordRecurringScheduleUpserted(string component) =>
        RecurringSchedulesUpsertedCounter.Add(
            1,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.ServiceBrokerComponent, component));

    /// <summary>
    /// Records a recurring CRON schedule firing using bounded-cardinality destination and trigger kind tags only.
    /// Never pass an unbounded schedule key as a metric tag.
    /// </summary>
    /// <param name="destinationOrMessageType">The target endpoint name or primary message type URN.</param>
    /// <param name="triggerKind">The bounded trigger kind (see <see cref="ServiceBrokerDiagnostics.RecurringTriggerKinds"/>).</param>
    public static void RecordRecurringScheduleFired(string destinationOrMessageType, string triggerKind) =>
        RecurringSchedulesFiredCounter.Add(
            1,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.MessagingDestinationName, destinationOrMessageType),
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.ServiceBrokerRecurringTriggerKind, triggerKind));

    /// <summary>
    /// Records a recurring CRON misfire skipped under <c>SkipMissed</c> policy using a bounded destination tag only.
    /// </summary>
    /// <param name="destinationOrMessageType">The target endpoint name or primary message type URN.</param>
    public static void RecordRecurringScheduleMisfireSkipped(string destinationOrMessageType) =>
        RecurringSchedulesMisfiresSkippedCounter.Add(
            1,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.MessagingDestinationName, destinationOrMessageType));

    /// <summary>
    /// Records a recurring CRON schedule pause operation using a bounded-cardinality component tag only.
    /// </summary>
    /// <param name="component">The emitting component (see <see cref="ServiceBrokerDiagnostics.Components"/>).</param>
    public static void RecordRecurringSchedulePaused(string component) =>
        RecurringSchedulesPausedCounter.Add(
            1,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.ServiceBrokerComponent, component));

    /// <summary>
    /// Records a recurring CRON schedule resume operation using a bounded-cardinality component tag only.
    /// </summary>
    /// <param name="component">The emitting component (see <see cref="ServiceBrokerDiagnostics.Components"/>).</param>
    public static void RecordRecurringScheduleResumed(string component) =>
        RecurringSchedulesResumedCounter.Add(
            1,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.ServiceBrokerComponent, component));

    /// <summary>
    /// Records a recurring CRON schedule delete operation using a bounded-cardinality component tag only.
    /// </summary>
    /// <param name="component">The emitting component (see <see cref="ServiceBrokerDiagnostics.Components"/>).</param>
    public static void RecordRecurringScheduleDeleted(string component) =>
        RecurringSchedulesDeletedCounter.Add(
            1,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.ServiceBrokerComponent, component));

    /// <summary>
    /// Records one or more messages received from the native T-SQL enqueue bridge.
    /// </summary>
    /// <param name="destinationEndpoint">The cardinality-safe destination endpoint name (use <see cref="ServiceBrokerDiagnostics.GetMetricDestinationName"/> for temporary endpoints).</param>
    /// <param name="count">Number of T-SQL-originated messages received (default 1).</param>
    public static void RecordTSqlMessageReceived(string destinationEndpoint, long count = 1) =>
        TSqlMessagesReceivedCounter.Add(
            count,
            new KeyValuePair<string, object?>(ServiceBrokerDiagnostics.Tags.MessagingDestinationName, destinationEndpoint));

    /// <summary>
    /// Records one or more expired T-SQL initiator dialog pool entries rotated asynchronously.
    /// </summary>
    /// <param name="count">Number of dialogs rotated (default 1).</param>
    public static void RecordTSqlDialogRotated(long count = 1) =>
        TSqlDialogsRotatedCounter.Add(count);

    /// <summary>
    /// Records one or more <c>EndDialog</c> or <c>Error</c> system messages drained from the T-SQL initiator queue.
    /// </summary>
    /// <param name="count">Number of dialogs cleaned (default 1).</param>
    public static void RecordTSqlDialogCleaned(long count = 1) =>
        TSqlDialogsCleanedCounter.Add(count);
}
