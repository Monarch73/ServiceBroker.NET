using System.Diagnostics;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Diagnostics;

/// <summary>
/// Shared OpenTelemetry <see cref="ActivitySource"/>, Messaging Semantic Convention tags, and W3C Trace Context
/// propagation helpers for both <c>ServiceBroker.Net.Client</c> and <c>ServiceBroker.Net.Service</c>
/// (<c>FR-040</c>, <c>NFR-011</c>, <c>NFR-014</c>).
/// </summary>
public static class ServiceBrokerDiagnostics
{
    /// <summary>The canonical OpenTelemetry <see cref="System.Diagnostics.ActivitySource"/> name.</summary>
    public const string ActivitySourceName = "ServiceBroker.Net";

    /// <summary>The OpenTelemetry <c>messaging.system</c> semantic attribute value.</summary>
    public const string MessagingSystem = "mssql.service_broker";

    /// <summary>
    /// Bounded-cardinality destination label emitted on all OpenTelemetry metrics for temporary fan-out endpoints.
    /// </summary>
    public const string TemporaryEndpointMetricLabel = "tmp:*";

    /// <summary>The shared <see cref="System.Diagnostics.ActivitySource"/> used by Client and Service components.</summary>
    public static readonly ActivitySource ActivitySource = new(ActivitySourceName, "2.0.0");

    private const int MaxBatchActivityLinks = 128;

    /// <summary>
    /// Returns the cardinality-safe <c>messaging.destination.name</c> value for metrics.
    /// Temporary endpoints always collapse to <see cref="TemporaryEndpointMetricLabel"/> (<c>"tmp:*"</c>).
    /// </summary>
    /// <param name="endpointName">The logical receive endpoint name.</param>
    /// <param name="isTemporary"><see langword="true"/> if the endpoint is temporary/ephemeral; otherwise <see langword="false"/>.</param>
    /// <returns><see cref="TemporaryEndpointMetricLabel"/> for temporary endpoints, or <paramref name="endpointName"/> for durable endpoints.</returns>
    public static string GetMetricDestinationName(string endpointName, bool isTemporary) =>
        isTemporary ? TemporaryEndpointMetricLabel : endpointName;

    /// <summary>OpenTelemetry Messaging Semantic Convention and ServiceBroker.NET tag names.</summary>
    public static class Tags
    {
        /// <summary>Messaging system identifier (<c>"mssql.service_broker"</c>).</summary>
        public const string MessagingSystem = "messaging.system";

        /// <summary>Operation type (<c>"send"</c>, <c>"publish"</c>, <c>"receive"</c>, <c>"process"</c>, <c>"request"</c>).</summary>
        public const string MessagingOperationType = "messaging.operation.type";

        /// <summary>Operation name (<c>"send"</c>, <c>"publish"</c>, <c>"receive"</c>, <c>"process"</c>, <c>"request"</c>).</summary>
        public const string MessagingOperationName = "messaging.operation.name";

        /// <summary>Target endpoint or queue destination name.</summary>
        public const string MessagingDestinationName = "messaging.destination.name";

        /// <summary>Envelope message identifier (UUIDv7).</summary>
        public const string MessagingMessageId = "messaging.message.id";

        /// <summary>Logical conversation identifier or SQL conversation handle.</summary>
        public const string MessagingConversationId = "messaging.message.conversation_id";

        /// <summary>Serialized envelope size in bytes (never the payload content itself, <c>NFR-011</c>).</summary>
        public const string MessagingMessageBodySize = "messaging.message.body.size";

        /// <summary>Number of messages in a batch receive or send operation.</summary>
        public const string MessagingBatchMessageCount = "messaging.batch.message_count";

        /// <summary>Logical URN message type identifier.</summary>
        public const string ServiceBrokerMessageType = "servicebroker.message_type";

        /// <summary>Workflow correlation identifier.</summary>
        public const string ServiceBrokerCorrelationId = "servicebroker.correlation_id";

        /// <summary>Emitting component (<c>"client"</c> or <c>"service"</c>).</summary>
        public const string ServiceBrokerComponent = "servicebroker.component";

        /// <summary>Current immediate retry attempt number.</summary>
        public const string ServiceBrokerRetryAttempt = "servicebroker.retry_attempt";

        /// <summary>Current delayed redelivery attempt number.</summary>
        public const string ServiceBrokerRedeliveryAttempt = "servicebroker.redelivery_attempt";

        /// <summary>Dead-letter reason when a message is routed to native DLQ.</summary>
        public const string ServiceBrokerDlqReason = "servicebroker.dlq.reason";

        /// <summary>Outcome classification (<c>"ack"</c>, <c>"nack"</c>, <c>"fault"</c>, <c>"dead_letter"</c>, <c>"delayed_redelivery"</c>).</summary>
        public const string ServiceBrokerOutcome = "servicebroker.outcome";

        /// <summary>Retry tier classification (<c>"immediate"</c> or <c>"delayed"</c>).</summary>
        public const string ServiceBrokerRetryTier = "servicebroker.retry_tier";

        /// <summary>Unique cancellation token identifier (UUIDv7) of a scheduled message.</summary>
        public const string ServiceBrokerScheduleTokenId = "servicebroker.schedule.token_id";

        /// <summary>Authentication scheme used on a gRPC call or stream (bounded cardinality).</summary>
        public const string ServiceBrokerAuthScheme = "servicebroker.auth.scheme";

        /// <summary>Authentication attempt outcome classification (bounded cardinality).</summary>
        public const string ServiceBrokerAuthOutcome = "servicebroker.auth.outcome";

        /// <summary>Authorization ACL operation evaluated for a gRPC call or downstream settlement (bounded cardinality).</summary>
        public const string ServiceBrokerAclOperation = "servicebroker.acl.operation";

        /// <summary>Current resilience state for a kill switch or circuit breaker (bounded cardinality).</summary>
        public const string ServiceBrokerResilienceState = "servicebroker.resilience.state";

        /// <summary>Lifecycle observer kind identifier (bounded cardinality).</summary>
        public const string ServiceBrokerObserverKind = "servicebroker.observer.kind";

        /// <summary>Bounded teardown reason for temporary endpoint removal metrics.</summary>
        public const string ServiceBrokerTemporaryTeardownReason = "servicebroker.temporary.reason";

        /// <summary>Bounded reason why a client batch consumer invocation was flushed.</summary>
        public const string ServiceBrokerBatchCompletionMode = "servicebroker.batch.completion_mode";

        /// <summary>Unique logical identifier of a recurring CRON schedule (tracing tag only; never attach to metrics).</summary>
        public const string ServiceBrokerRecurringScheduleKey = "servicebroker.recurring.schedule_key";

        /// <summary>Bounded trigger kind classification for a recurring schedule firing.</summary>
        public const string ServiceBrokerRecurringTriggerKind = "servicebroker.recurring.trigger_kind";

        /// <summary>Routing key of a published message (tracing tag only; never attach to metrics).</summary>
        public const string ServiceBrokerRoutingKey = "servicebroker.routing_key";

        /// <summary>Alternate endpoint that received an unroutable published message (tracing tag only; never attach to metrics).</summary>
        public const string ServiceBrokerAlternateEndpoint = "servicebroker.alternate_endpoint";
    }

    /// <summary>Bounded trigger kind values for <see cref="Tags.ServiceBrokerRecurringTriggerKind"/>.</summary>
    public static class RecurringTriggerKinds
    {
        /// <summary>Fired on schedule by the native SQL conversation timer.</summary>
        public const string Timer = "timer";

        /// <summary>Fired immediately by an operator or client trigger-now request.</summary>
        public const string Manual = "manual";

        /// <summary>Fired once as a catch-up execution after exceeding the misfire grace period.</summary>
        public const string MisfireCatchup = "misfire_catchup";
    }

    /// <summary>Bounded completion mode values for <see cref="Tags.ServiceBrokerBatchCompletionMode"/>.</summary>
    public static class BatchCompletionModes
    {
        /// <summary>The batch reached its configured message limit.</summary>
        public const string MessageLimit = "message_limit";

        /// <summary>The batch collection time limit elapsed.</summary>
        public const string TimeLimit = "time_limit";

        /// <summary>The host or broker stream initiated graceful shutdown or draining.</summary>
        public const string Shutdown = "shutdown";
    }

    /// <summary>Bounded teardown reason values for <see cref="Tags.ServiceBrokerTemporaryTeardownReason"/>.</summary>
    public static class TemporaryTeardownReasons
    {
        /// <summary>Temporary endpoint was gracefully unregistered by its owning client.</summary>
        public const string Unregistered = "unregistered";

        /// <summary>Expired or orphaned temporary endpoint was reaped by the broker.</summary>
        public const string Reaped = "reaped";
    }

    /// <summary>Bounded lifecycle observer kind values for <see cref="Tags.ServiceBrokerObserverKind"/>.</summary>
    public static class ObserverKinds
    {
        /// <summary>Bus lifecycle observer (<c>IBusObserver</c>).</summary>
        public const string Bus = "bus";

        /// <summary>Receive pipeline observer (<c>IReceiveObserver</c>).</summary>
        public const string Receive = "receive";

        /// <summary>Consumer execution observer (<c>IConsumeObserver</c>).</summary>
        public const string Consume = "consume";

        /// <summary>Outgoing send observer (<c>ISendObserver</c>).</summary>
        public const string Send = "send";

        /// <summary>Outgoing publish observer (<c>IPublishObserver</c>).</summary>
        public const string Publish = "publish";
    }

    /// <summary>Bounded resilience state values for <see cref="Tags.ServiceBrokerResilienceState"/>.</summary>
    public static class ResilienceStates
    {
        /// <summary>Normal operating state allowing full message throughput.</summary>
        public const string Closed = "closed";

        /// <summary>Tripped state blocking or fast-failing message deliveries.</summary>
        public const string Open = "open";

        /// <summary>Recovery probing state allowing a single probe delivery.</summary>
        public const string HalfOpen = "half_open";
    }

    /// <summary>Component identifier values for <see cref="Tags.ServiceBrokerComponent"/>.</summary>
    public static class Components
    {
        /// <summary>Client library component.</summary>
        public const string Client = "client";

        /// <summary>Broker service host component.</summary>
        public const string Service = "service";
    }

    /// <summary>Operation type and name values for <see cref="Tags.MessagingOperationType"/> and <see cref="Tags.MessagingOperationName"/>.</summary>
    public static class Operations
    {
        /// <summary>Point-to-point send operation.</summary>
        public const string Send = "send";

        /// <summary>Publish-subscribe event broadcast operation.</summary>
        public const string Publish = "publish";

        /// <summary>Request-response operation.</summary>
        public const string Request = "request";

        /// <summary>Message receive operation.</summary>
        public const string Receive = "receive";

        /// <summary>Consumer message processing operation.</summary>
        public const string Process = "process";

        /// <summary>Message scheduling operation.</summary>
        public const string Schedule = "schedule";

        /// <summary>Scheduled message cancellation operation.</summary>
        public const string CancelSchedule = "cancel_schedule";

        /// <summary>Recurring CRON schedule upsert operation.</summary>
        public const string UpsertRecurringSchedule = "upsert_recurring_schedule";

        /// <summary>Recurring CRON schedule pause operation.</summary>
        public const string PauseRecurringSchedule = "pause_recurring_schedule";

        /// <summary>Recurring CRON schedule resume operation.</summary>
        public const string ResumeRecurringSchedule = "resume_recurring_schedule";

        /// <summary>Recurring CRON schedule manual trigger operation.</summary>
        public const string TriggerRecurringSchedule = "trigger_recurring_schedule";

        /// <summary>Recurring CRON schedule delete operation.</summary>
        public const string DeleteRecurringSchedule = "delete_recurring_schedule";

        /// <summary>Recurring CRON schedule firing operation.</summary>
        public const string FireRecurringSchedule = "fire_recurring_schedule";
    }

    /// <summary>Retry tier values for <see cref="Tags.ServiceBrokerRetryTier"/>.</summary>
    public static class RetryTiers
    {
        /// <summary>In-memory immediate retry tier.</summary>
        public const string Immediate = "immediate";

        /// <summary>Delayed conversation-timer redelivery tier.</summary>
        public const string Delayed = "delayed";
    }

    /// <summary>Message settlement outcome values for <see cref="Tags.ServiceBrokerOutcome"/>.</summary>
    public static class Outcomes
    {
        /// <summary>Message acknowledged and completed successfully.</summary>
        public const string Ack = "ack";

        /// <summary>Message routed to a dead-letter queue.</summary>
        public const string DeadLetter = "dead_letter";

        /// <summary>Expired message routed to a dead-letter queue.</summary>
        public const string ExpiredDeadLetter = "expired_dead_letter";

        /// <summary>Expired message discarded without dead-lettering.</summary>
        public const string ExpiredDiscard = "expired_discard";

        /// <summary>Message discarded without dead-lettering.</summary>
        public const string Discard = "discard";

        /// <summary>Message faulted during processing.</summary>
        public const string Fault = "fault";

        /// <summary>Message scheduled for delayed redelivery.</summary>
        public const string DelayedRedelivery = "delayed_redelivery";
    }

    /// <summary>
    /// Starts a <see cref="ActivityKind.Producer"/> span for an outgoing send, publish, or request operation in <c>Client</c>.
    /// </summary>
    public static Activity? StartClientProduceActivity(
        string operationType,
        string destinationName,
        Guid messageId,
        string messageType,
        Guid? correlationId = null,
        Guid? conversationId = null,
        int? bodySizeBytes = null)
    {
        Activity? activity = ActivitySource.StartActivity(
            $"{operationType} {destinationName}",
            ActivityKind.Producer);

        if (activity is null)
        {
            return null;
        }

        if (activity.IsAllDataRequested)
        {
            PopulateCommonTags(activity, operationType, destinationName, messageId, messageType, correlationId, conversationId, bodySizeBytes, Components.Client);
        }

        return activity;
    }

    /// <summary>
    /// Starts a <see cref="ActivityKind.Server"/> span inside <c>ServiceBroker.Net.Service</c> when handling an inbound
    /// gRPC <c>Send</c>, <c>Publish</c>, or <c>Request</c> RPC, parented to the propagated W3C trace context.
    /// </summary>
    public static Activity? StartServiceIngestActivity(
        string operationType,
        string destinationName,
        MessageEnvelope envelope,
        ActivityContext? parentContext,
        int bodySizeBytes)
    {
        ArgumentNullException.ThrowIfNull(envelope);

        ActivityContext resolvedParent = parentContext ?? (TryExtractTraceContext(envelope.Headers, out ActivityContext extracted) ? extracted : default);

        Activity? activity = resolvedParent != default
            ? ActivitySource.StartActivity($"{operationType} {destinationName}", ActivityKind.Server, resolvedParent)
            : ActivitySource.StartActivity($"{operationType} {destinationName}", ActivityKind.Server);

        if (activity is null)
        {
            return null;
        }

        if (activity.IsAllDataRequested)
        {
            PopulateCommonTags(
                activity,
                operationType,
                destinationName,
                envelope.MessageId,
                envelope.MessageType,
                envelope.CorrelationId,
                envelope.ConversationId,
                bodySizeBytes,
                Components.Service);
        }

        return activity;
    }

    /// <summary>
    /// Starts a <see cref="ActivityKind.Consumer"/> span inside <c>ServiceBroker.Net.Service</c> when a message is
    /// dequeued from native SQL Server Service Broker and streamed to a connected client.
    /// </summary>
    public static Activity? StartServiceReceiveActivity(
        string endpointName,
        MessageEnvelope? envelope,
        Guid conversationHandle,
        int bodySizeBytes)
    {
        ActivityContext parentContext = envelope is not null && TryExtractTraceContext(envelope.Headers, out ActivityContext extracted)
            ? extracted
            : default;

        Activity? activity = parentContext != default
            ? ActivitySource.StartActivity($"{Operations.Receive} {endpointName}", ActivityKind.Consumer, parentContext)
            : ActivitySource.StartActivity($"{Operations.Receive} {endpointName}", ActivityKind.Consumer);

        if (activity is null)
        {
            return null;
        }

        if (activity.IsAllDataRequested)
        {
            PopulateCommonTags(
                activity,
                Operations.Receive,
                endpointName,
                envelope?.MessageId ?? Guid.Empty,
                envelope?.MessageType ?? "unknown",
                envelope?.CorrelationId,
                envelope?.ConversationId ?? conversationHandle,
                bodySizeBytes,
                Components.Service);
        }

        return activity;
    }

    /// <summary>
    /// Starts a <see cref="ActivityKind.Consumer"/> span inside <c>ServiceBroker.Net.Client</c> covering consumer pipeline execution,
    /// linked via W3C <c>traceparent</c>/<c>tracestate</c> carried in the message envelope headers.
    /// </summary>
    public static Activity? StartClientConsumeActivity(
        string endpointName,
        MessageEnvelope envelope,
        ServiceBrokerReceiveInfo brokerInfo,
        int bodySizeBytes)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        ArgumentNullException.ThrowIfNull(brokerInfo);

        ActivityContext parentContext = TryExtractTraceContext(envelope.Headers, out ActivityContext extracted)
            ? extracted
            : default;

        Activity? activity = parentContext != default
            ? ActivitySource.StartActivity($"{Operations.Process} {endpointName}", ActivityKind.Consumer, parentContext)
            : ActivitySource.StartActivity($"{Operations.Process} {endpointName}", ActivityKind.Consumer);

        if (activity is null)
        {
            return null;
        }

        if (activity.IsAllDataRequested)
        {
            PopulateCommonTags(
                activity,
                Operations.Process,
                endpointName,
                envelope.MessageId,
                envelope.MessageType,
                envelope.CorrelationId,
                envelope.ConversationId ?? brokerInfo.ConversationHandle,
                bodySizeBytes,
                Components.Client);
            activity.SetTag(Tags.ServiceBrokerRedeliveryAttempt, brokerInfo.RedeliveryAttempt);
        }

        return activity;
    }

    /// <summary>
    /// Starts a <see cref="ActivityKind.Consumer"/> span inside <c>ServiceBroker.Net.Client</c> covering a batch consumer
    /// invocation, attaching up to 128 remote <see cref="ActivityLink"/> references parsed from item envelope trace headers.
    /// </summary>
    /// <param name="endpointName">The receive endpoint name.</param>
    /// <param name="messageType">The logical URN of the batch item message contract.</param>
    /// <param name="completionMode">The bounded batch completion mode (see <see cref="BatchCompletionModes"/>).</param>
    /// <param name="itemEnvelopes">The envelopes of messages included in the batch.</param>
    /// <param name="totalBodySizeBytes">The combined serialized envelope size in bytes across all items.</param>
    /// <returns>The started <see cref="Activity"/>, or <see langword="null"/> if no listener is sampling.</returns>
    public static Activity? StartClientBatchConsumeActivity(
        string endpointName,
        string messageType,
        string completionMode,
        IReadOnlyList<MessageEnvelope> itemEnvelopes,
        long totalBodySizeBytes)
    {
        ArgumentNullException.ThrowIfNull(itemEnvelopes);

        List<ActivityLink>? links = null;
        if (ActivitySource.HasListeners())
        {
            for (int i = 0; i < itemEnvelopes.Count; i++)
            {
                if (links is { Count: >= MaxBatchActivityLinks })
                {
                    break;
                }

                MessageEnvelope envelope = itemEnvelopes[i];
                if (!TryExtractTraceContext(envelope.Headers, out ActivityContext linkContext))
                {
                    continue;
                }

                ActivityTagsCollection? linkTags = envelope.MessageId != Guid.Empty
                    ? new ActivityTagsCollection
                    {
                        { Tags.MessagingMessageId, envelope.MessageId.ToString("D") },
                    }
                    : null;

                links ??= new List<ActivityLink>(Math.Min(itemEnvelopes.Count, 16));
                links.Add(new ActivityLink(linkContext, linkTags));
            }
        }

        Activity? activity = ActivitySource.StartActivity(
            $"{Operations.Process} {endpointName}",
            ActivityKind.Consumer,
            parentContext: default,
            tags: null,
            links: links);

        if (activity is null)
        {
            return null;
        }

        if (activity.IsAllDataRequested)
        {
            activity.SetTag(Tags.MessagingSystem, MessagingSystem);
            activity.SetTag(Tags.MessagingOperationType, Operations.Process);
            activity.SetTag(Tags.MessagingOperationName, Operations.Process);
            activity.SetTag(Tags.MessagingDestinationName, endpointName);
            activity.SetTag(Tags.ServiceBrokerComponent, Components.Client);
            activity.SetTag(Tags.ServiceBrokerMessageType, messageType);
            activity.SetTag(Tags.MessagingBatchMessageCount, itemEnvelopes.Count);
            activity.SetTag(Tags.ServiceBrokerBatchCompletionMode, completionMode);
            activity.SetTag(Tags.MessagingMessageBodySize, totalBodySizeBytes);
        }

        return activity;
    }

    /// <summary>
    /// Injects W3C <c>traceparent</c> and <c>tracestate</c> from <paramref name="activity"/> (or <see cref="Activity.Current"/>)
    /// into the outgoing message header dictionary.
    /// </summary>
    public static void InjectTraceContext(IDictionary<string, string> headers, Activity? activity = null)
    {
        ArgumentNullException.ThrowIfNull(headers);

        Activity? source = activity ?? Activity.Current;
        if (source is null || string.IsNullOrEmpty(source.Id))
        {
            return;
        }

        headers[ServiceBrokerHeaders.TraceParent] = source.Id;
        if (!string.IsNullOrEmpty(source.TraceStateString))
        {
            headers[ServiceBrokerHeaders.TraceState] = source.TraceStateString;
        }
    }

    /// <summary>
    /// Extracts a remote W3C <see cref="ActivityContext"/> from message headers when a valid <c>traceparent</c> header is present.
    /// </summary>
    public static bool TryExtractTraceContext(IReadOnlyDictionary<string, string>? headers, out ActivityContext context)
    {
        if (headers is not null
            && headers.TryGetValue(ServiceBrokerHeaders.TraceParent, out string? traceParent)
            && !string.IsNullOrWhiteSpace(traceParent))
        {
            headers.TryGetValue(ServiceBrokerHeaders.TraceState, out string? traceState);
            if (ActivityContext.TryParse(traceParent, traceState, isRemote: true, out context))
            {
                return true;
            }
        }

        context = default;
        return false;
    }

    /// <summary>
    /// Extracts a remote W3C <see cref="ActivityContext"/> from explicit <paramref name="traceParent"/> and optional <paramref name="traceState"/> strings.
    /// </summary>
    public static bool TryParseTraceContext(string? traceParent, string? traceState, out ActivityContext context)
    {
        if (!string.IsNullOrWhiteSpace(traceParent)
            && ActivityContext.TryParse(traceParent, traceState, isRemote: true, out context))
        {
            return true;
        }

        context = default;
        return false;
    }

    /// <summary>
    /// Records an exception on <paramref name="activity"/> using sanitized metadata only (zero secrets or payloads, <c>NFR-011</c>).
    /// </summary>
    public static void RecordException(Activity? activity, Exception exception)
    {
        if (activity is null || exception is null)
        {
            return;
        }

        string safeMessage = SensitiveDataRedactor.ScrubSecrets(exception.Message);
        activity.SetStatus(ActivityStatusCode.Error, safeMessage);
        if (activity.IsAllDataRequested)
        {
            activity.AddEvent(new ActivityEvent(
                "exception",
                tags: new ActivityTagsCollection
                {
                    { "exception.type", exception.GetType().FullName ?? exception.GetType().Name },
                    { "exception.message", safeMessage },
                }));
        }
    }

    private static void PopulateCommonTags(
        Activity activity,
        string operationType,
        string destinationName,
        Guid messageId,
        string messageType,
        Guid? correlationId,
        Guid? conversationId,
        int? bodySizeBytes,
        string component)
    {
        activity.SetTag(Tags.MessagingSystem, MessagingSystem);
        activity.SetTag(Tags.MessagingOperationType, operationType);
        activity.SetTag(Tags.MessagingOperationName, operationType);
        activity.SetTag(Tags.MessagingDestinationName, destinationName);
        activity.SetTag(Tags.ServiceBrokerComponent, component);
        activity.SetTag(Tags.ServiceBrokerMessageType, messageType);

        if (messageId != Guid.Empty)
        {
            activity.SetTag(Tags.MessagingMessageId, messageId.ToString("D"));
        }

        if (correlationId.HasValue && correlationId.Value != Guid.Empty)
        {
            activity.SetTag(Tags.ServiceBrokerCorrelationId, correlationId.Value.ToString("D"));
        }

        if (conversationId.HasValue && conversationId.Value != Guid.Empty)
        {
            activity.SetTag(Tags.MessagingConversationId, conversationId.Value.ToString("D"));
        }

        if (bodySizeBytes.HasValue)
        {
            activity.SetTag(Tags.MessagingMessageBodySize, bodySizeBytes.Value);
        }
    }
}
