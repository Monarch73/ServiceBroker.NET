namespace ServiceBroker.Net.Protocol;

/// <summary>
/// Reserved system and W3C tracing header keys defined by <c>SPEC-05</c> Section 4.
/// </summary>
public static class ServiceBrokerHeaders
{
    /// <summary>Reserved header key prefix owned by ServiceBroker.NET system headers.</summary>
    public const string ReservedPrefix = "sb-";

    /// <summary>W3C Trace Context parent span header.</summary>
    public const string TraceParent = "traceparent";

    /// <summary>W3C Trace Context vendor state header.</summary>
    public const string TraceState = "tracestate";

    /// <summary>Partition key used for deterministic dialog-slot FIFO ordering.</summary>
    public const string PartitionKey = "sb-partition-key";

    /// <summary>Originating enqueue bridge identifier (for example <c>tsql</c>).</summary>
    public const string Source = "sb-source";

    /// <summary>Optional routing key metadata propagated with point-to-point or published messages.</summary>
    public const string RoutingKey = "sb-routing-key";

    /// <summary>Reason why a published message was routed to an alternate endpoint (see <see cref="AlternateReasons"/>).</summary>
    public const string AlternateReason = "sb-alternate-reason";

    /// <summary>Name of the alternate endpoint that received an unroutable published message.</summary>
    public const string AlternateEndpoint = "sb-alternate-endpoint";

    /// <summary>
    /// Integer count of how many times a message chain has been routed to an alternate endpoint,
    /// propagated across downstream sends, publishes, batches, schedules, requests, responses, and outbox dispatches
    /// to break direct and multi-hop alternate-routing loops.
    /// </summary>
    public const string AlternateHops = "sb-alternate-hops";

    /// <summary>ISO-8601 UTC timestamp indicating when a scheduled message is due to be enqueued.</summary>
    public const string ScheduledEnqueueTime = "sb-scheduled-enqueue-time";

    /// <summary>Unique logical identifier of the recurring CRON schedule that emitted this message.</summary>
    public const string RecurringScheduleKey = "sb-recurring-schedule-key";

    /// <summary>ISO-8601 UTC timestamp of the recurring schedule firing that emitted this message.</summary>
    public const string RecurringFireTimeUtc = "sb-recurring-fire-time-utc";

    /// <summary>Integer count of delayed redeliveries attempted.</summary>
    public const string RedeliveryCount = "sb-redelivery-count";

    /// <summary>Original receive endpoint name before dead-letter routing.</summary>
    public const string OriginalEndpoint = "sb-original-endpoint";

    /// <summary>Original message identifier preserved across DLQ and replay.</summary>
    public const string OriginalMessageId = "sb-original-message-id";

    /// <summary>ISO-8601 UTC timestamp recorded when a DLQ message is replayed.</summary>
    public const string ReplayedAt = "sb-replayed-at";

    /// <summary>Integer count of times a message has been replayed from a dead-letter queue.</summary>
    public const string DeadLetterReplayCount = "sb-dlq-replay-count";

    /// <summary>Exception type name recorded on terminal fault or DLQ.</summary>
    public const string FaultExceptionType = "sb-fault-exception-type";

    /// <summary>Sanitized exception message (max 2048 chars).</summary>
    public const string FaultMessage = "sb-fault-message";

    /// <summary>Optional exception stack trace (omitted by default in production).</summary>
    public const string FaultStackTrace = "sb-fault-stacktrace";

    /// <summary>ISO-8601 UTC timestamp of terminal failure.</summary>
    public const string FaultTimestamp = "sb-fault-timestamp";

    /// <summary>Machine or container name that faulted the message.</summary>
    public const string FaultHost = "sb-fault-host";

    /// <summary>Total immediate + delayed retry attempts executed.</summary>
    public const string RetryCount = "sb-retry-count";

    /// <summary>Optional message kind hint: <c>command</c>, <c>event</c>, <c>request</c>, <c>response</c>, or <c>fault</c>.</summary>
    public const string MessageKind = "sb-message-kind";

    /// <summary>Canonical values for the <see cref="MessageKind"/> header.</summary>
    public static class MessageKinds
    {
        /// <summary>Point-to-point command message kind.</summary>
        public const string Command = "command";

        /// <summary>Publish-subscribe event message kind.</summary>
        public const string Event = "event";

        /// <summary>Request-response request message kind.</summary>
        public const string Request = "request";

        /// <summary>Request-response reply message kind.</summary>
        public const string Response = "response";

        /// <summary>Request-response terminal fault message kind.</summary>
        public const string Fault = "fault";
    }

    /// <summary>Canonical values for the <see cref="Source"/> header.</summary>
    public static class Sources
    {
        /// <summary>Message enqueued from the native T-SQL stored procedure bridge.</summary>
        public const string TSql = "tsql";
    }

    /// <summary>Canonical values for the <see cref="AlternateReason"/> header.</summary>
    public static class AlternateReasons
    {
        /// <summary>No subscription binding matched the published message.</summary>
        public const string NoMatchingSubscribers = "no-matching-subscribers";
    }
}
