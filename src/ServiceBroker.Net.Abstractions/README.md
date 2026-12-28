# ServiceBroker.Net.Abstractions

Shared contracts, messaging abstractions, wire envelope models, diagnostic primitives, and management DTOs for [**ServiceBroker.NET**](https://github.com/Monarch73/ServiceBroker.NET).

Reference `ServiceBroker.Net.Abstractions` directly in **domain contract / shared DTO libraries** so message schemas stay decoupled from gRPC, Protobuf, and SQL Server transport dependencies.

## Installation

```bash
# For shared message contract libraries (zero transport dependencies):
dotnet add package ServiceBroker.Net.Abstractions

# For publisher, sender, and consumer applications (pulls Abstractions automatically):
dotnet add package ServiceBroker.Net.Client
```

## What's Included

Types are organized into focused, folder-aligned domain namespaces:

- **`ServiceBroker.Net.Messaging`:** Messaging contracts (`IBus : IMessageScheduler`, `IMessageScheduler`, `ScheduledMessageHandle`, `IRecurringMessageScheduler`, `CronExpression`, `RecurringScheduleOptions`, `RecurringMisfirePolicy`, `RecurringScheduleOrigin`, `RecurringScheduleHandle`, `RecurringScheduleKeyValidator`, `IPublishEndpoint`, `ISendEndpointProvider`, `ISendEndpoint`, `IConsumer<TMessage>`, `ConsumeContext : IMessageScheduler`, `ConsumeContext<TMessage>`, `IRequestClient<TRequest>`, `Response<TResponse>`), recurring CRON scheduling contracts, fault event contracts, and lifecycle observer interfaces:
  - **Recurring CRON scheduling contracts:**
    - `IRecurringMessageScheduler`: `UpsertRecurringSendAsync`, `UpsertRecurringPublishAsync`, `PauseRecurringAsync`, `ResumeRecurringAsync`, `TriggerRecurringNowAsync`, `DeleteRecurringAsync`.
    - `CronExpression`: zero-dependency immutable parser (`MaxExpressionLength = 128`, `MaxSearchYears = 100`) supporting 5-field standard CRON, 6-field CRON (leading seconds), `@yearly`/`@annually`/`@monthly`/`@weekly`/`@daily`/`@midnight`/`@hourly` macros, named months/days-of-week, POSIX DOM/DOW OR semantics, and DST-safe `GetNextOccurrence(DateTimeOffset, TimeZoneInfo)` (spring-forward shift to transition instant; fall-back single fire on first chronological occurrence).
    - `RecurringScheduleOptions` (`TimeZoneId = "UTC"`, `MisfirePolicy`, `PartitionKey`, `TimeToLive`, `RoutingKey`, `Headers`), `RecurringMisfirePolicy` (`SkipMissed = 0`, `FireOnceIfMissed = 1`), `RecurringScheduleOrigin` (`Grpc = 0`, `Manual = 1`), `RecurringScheduleHandle(ScheduleKey, NextFireTimeUtc, IsPaused)`, and `RecurringScheduleKeyValidator` (`^[a-zA-Z0-9][a-zA-Z0-9._:\-]{0,127}$`).
  - **Batch consumer contracts:**
    - `Batch<TMessage>` (concrete `sealed class : IReadOnlyList<ConsumeContext<TMessage>>`, `where TMessage : class`) representing an immutable, ordered batch delivered to `IConsumer<Batch<TMessage>>`. Exposes `FirstMessageReceived`, `LastMessageReceived`, `Mode`, `Count`, indexer `this[int]`, and `GetEnumerator()`, and validates non-null, non-empty item lists with defensive copying for direct unit-test construction.
    - `BatchCompletionMode` enum identifying why a batch flushed: `MessageLimit = 0`, `TimeLimit = 1`, or `Shutdown = 2`.
    - `BatchOptions` configuring client-side batch collection thresholds and concurrency: `MessageLimit = 100`, `TimeLimit = TimeSpan.FromSeconds(1)`, `ConcurrencyLimit = 1`, plus `Clone()`.
  - **Fault event contracts:** `Fault` (non-generic base record with `[MessageType("urn:message:servicebroker.net:fault:v1")]`, `FaultId`, `FaultedMessageId`, `Timestamp`, `FaultedMessageTypes`, `Exceptions`, `Host`), `Fault<TMessage> : Fault` (`where TMessage : class`, adding `required TMessage Message`), `FaultExceptionInfo(ExceptionType, Message, StackTrace, Source)`, and `FaultHostInfo(MachineName, ApplicationName, ClientInstanceId, EndpointName)`.
  - **Lifecycle observers & context:** `ReceiveContext` (`EndpointName`, `BrokerInfo`, `Body`, `Envelope`, `ExpectsResponse`, `ReceivedAt`, `Elapsed`, `CancellationToken`), C# 14 `ConsumeContextRoutingExtensions` (`extension(ConsumeContext)` adding `ConsumeContext.RoutingKey` without breaking interface compatibility), plus five async observer interfaces with default no-op implementations (`=> Task.CompletedTask;`): `IBusObserver`, `IReceiveObserver`, `IConsumeObserver`, `ISendObserver`, and `IPublishObserver`. `IBus` exposes dynamic runtime connection methods (`ConnectBusObserver`, `ConnectReceiveObserver`, `ConnectConsumeObserver`, `ConnectSendObserver`, `ConnectPublishObserver`) returning idempotent, thread-safe `IDisposable` handles.
- **`ServiceBroker.Net.Protocol`:** Canonical wire & DLQ models (`MessageEnvelope` including `RoutingKey`, `DeadLetterEnvelope`, `DeadLetterReason`, `FaultMetadata`, `SendContext` with `DateTimeOffset? ScheduledEnqueueTime`, optional `Guid? ScheduleTokenId` for caller-supplied schedule tokens such as saga timeouts, `string? RoutingKey`, and `string? DestinationEndpoint`, `PublishContext<TMessage>`, `ServiceBrokerHeaders` including `Source = "sb-source"` with `Sources.TSql = "tsql"`, `RoutingKey = "sb-routing-key"`, `AlternateReason = "sb-alternate-reason"` with `AlternateReasons.NoMatchingSubscribers = "no-matching-subscribers"`, `AlternateEndpoint = "sb-alternate-endpoint"`, `ScheduledEnqueueTime = "sb-scheduled-enqueue-time"`, `RecurringScheduleKey = "sb-recurring-schedule-key"`, `RecurringFireTimeUtc = "sb-recurring-fire-time-utc"`, `DeadLetterReplayCount = "sb-dlq-replay-count"`, `MessageKind = "sb-message-kind"` with `MessageKinds.Fault = "fault"`, `OriginalMessageId = "sb-original-message-id"`, and `OriginalEndpoint = "sb-original-endpoint"`), **topic wildcard & header routing primitives** (`HeaderMatchMode`, `RoutingKeyValidator`, `SubscriptionBindingKey`, `SubscriptionBinding`, and zero-allocation linear-time `SubscriptionRouteMatcher`), URN message identity (`[MessageType("urn:message:...")]`), and deterministic fault URN helpers on `DefaultMessageTypeNameFormatter`:
  - `FaultUrnPrefix = "urn:fault:"`, `FormatFaultUrn(string)`, `IsFaultUrn(string?)`, and `IsFaultMessageType(Type)`.
  - Formats `Fault<TMessage>` as `urn:fault:{innerUrn}`. When the prefixed URN exceeds `MaxUrnLength` (`256`), deterministically truncates the prefix and appends a `:` + 32-character lowercase SHA-256 hex hash of the inner URN. Rejects nested `Fault<Fault>` / `Fault<Fault<T>>` and non-fault types spoofing `urn:fault:` with `ServiceBrokerConfigurationException`.
  - **Batch wrapper guard (`DefaultMessageTypeNameFormatter.IsClosedGenericBatchType(Type)`):** Identifies closed generic `Batch<TMessage>` wrappers. Both `DefaultMessageTypeNameFormatter.FormatMessageType` and `MessageTypeRegistry.Register` reject `Batch<TMessage>` as a wire contract and reject nested `Batch<Batch<TMessage>>` with `ServiceBrokerConfigurationException`, while permitting `IConsumer<Batch<Fault<T>>>` and polymorphic `IConsumer<Batch<TBase>>` (registering the inner type `TMessage`).
- **`ServiceBroker.Net.Diagnostics`:** OpenTelemetry `ActivitySource` (`ServiceBroker.Net`), `System.Diagnostics.Metrics` instrument definitions, and secret redaction:
  - Topic, header & alternate routing telemetry: trace-only tags (`Tags.ServiceBrokerRoutingKey`, `Tags.ServiceBrokerAlternateEndpoint`) and bounded counter `servicebroker.publish.alternate_routed` (`RecordPublishAlternateRouted`, unit `{message}`, tagged by `messaging.destination.name` and `servicebroker.message_type`).
  - Scheduling operations (`Operations.Schedule`, `Operations.CancelSchedule`), `Tags.ServiceBrokerScheduleTokenId`, and metrics (`servicebroker.messages.scheduled`, `servicebroker.messages.schedule_dispatched`, `servicebroker.messages.schedule_cancelled`).
  - Recurring CRON scheduling telemetry: operations (`UpsertRecurringSchedule`, `PauseRecurringSchedule`, `ResumeRecurringSchedule`, `TriggerRecurringSchedule`, `DeleteRecurringSchedule`, `FireRecurringSchedule`), `Tags.ServiceBrokerRecurringScheduleKey` (tracing only; never attach to metrics), `Tags.ServiceBrokerRecurringTriggerKind` with bounded `RecurringTriggerKinds` (`Timer = "timer"`, `Manual = "manual"`, `MisfireCatchup = "misfire_catchup"`), and bounded counters:
    - `servicebroker.recurring.upserted` (`RecordRecurringScheduleUpserted`, unit `{schedule}`)
    - `servicebroker.recurring.fired` (`RecordRecurringScheduleFired`, unit `{message}`)
    - `servicebroker.recurring.misfires_skipped` (`RecordRecurringScheduleMisfireSkipped`, unit `{event}`)
    - `servicebroker.recurring.paused` (`RecordRecurringSchedulePaused`, unit `{schedule}`)
    - `servicebroker.recurring.resumed` (`RecordRecurringScheduleResumed`, unit `{schedule}`)
    - `servicebroker.recurring.deleted` (`RecordRecurringScheduleDeleted`, unit `{schedule}`)
  - Native T-SQL enqueue bridge counters:
    - `servicebroker.tsql.messages.received` (`RecordTSqlMessageReceived`, unit `{message}`, tagged by cardinality-safe `messaging.destination.name`)
    - `servicebroker.tsql.dialogs.rotated` (`RecordTSqlDialogRotated`, unit `{dialog}`)
    - `servicebroker.tsql.dialogs.cleaned` (`RecordTSqlDialogCleaned`, unit `{dialog}`)
  - Authentication/authorization bounded-cardinality tags (`Tags.ServiceBrokerAuthScheme`, `Tags.ServiceBrokerAuthOutcome`, `Tags.ServiceBrokerAclOperation`) and counters (`servicebroker.auth.attempts`, `servicebroker.authz.denied`).
  - Resilience state tag (`Tags.ServiceBrokerResilienceState = "servicebroker.resilience.state"`), bounded state constants (`ResilienceStates.Closed = "closed"`, `ResilienceStates.Open = "open"`, `ResilienceStates.HalfOpen = "half_open"`), and `ServiceBrokerMetrics` instruments:
    - `servicebroker.kill_switch.transitions` (`RecordKillSwitchStateTransition`, unit `{transition}`)
    - `servicebroker.circuit_breaker.transitions` (`RecordCircuitBreakerStateTransition`, unit `{transition}`)
    - `servicebroker.circuit_breaker.rejected` (`RecordCircuitBreakerRejected`, unit `{message}`)
    - `servicebroker.rate_limit.wait.duration` (`RecordRateLimitWait`, unit `ms`)
  - Fault publishing & lifecycle observer telemetry: `Tags.ServiceBrokerObserverKind = "servicebroker.observer.kind"`, bounded `ObserverKinds` constants (`Bus = "bus"`, `Receive = "receive"`, `Consume = "consume"`, `Send = "send"`, `Publish = "publish"`), and counters:
    - `servicebroker.faults.published` (`RecordFaultPublished`, unit `{fault}`)
    - `servicebroker.observers.errors` (`RecordObserverError`, unit `{error}`)
  - Temporary / ephemeral fan-out endpoint telemetry: `TemporaryEndpointMetricLabel = "tmp:*"`, `GetMetricDestinationName(string endpointName, bool isTemporary)`, `Tags.ServiceBrokerTemporaryTeardownReason = "servicebroker.temporary.reason"`, bounded `TemporaryTeardownReasons` constants (`Unregistered = "unregistered"`, `Reaped = "reaped"`), and instruments:
    - `servicebroker.temporary_endpoints.active` (`AdjustActiveTemporaryEndpoints`, `UpDownCounter<long>`, unit `{endpoint}`)
    - `servicebroker.temporary_endpoints.created` (`RecordTemporaryEndpointCreated`, `Counter<long>`, unit `{endpoint}`)
    - `servicebroker.temporary_endpoints.removed` (`RecordTemporaryEndpointRemoved`, `Counter<long>`, unit `{endpoint}`, tagged by `servicebroker.temporary.reason`)
    - `servicebroker.temporary_endpoints.reap_deferred` (`RecordTemporaryEndpointReapDeferred`, `Counter<long>`, unit `{event}`)
  - Batch consumer tracing & metrics:
    - `ServiceBrokerDiagnostics.StartClientBatchConsumeActivity(endpointName, messageType, completionMode, itemEnvelopes, totalBodySizeBytes)`: starts an `ActivityKind.Consumer` span (`process {endpoint}`) attaching up to **`128`** remote `ActivityLink` references extracted from item envelope W3C `traceparent` headers (tagging links with `messaging.message.id` when non-empty), tagged with `messaging.batch.message_count` and `servicebroker.batch.completion_mode`.
    - `Tags.ServiceBrokerBatchCompletionMode = "servicebroker.batch.completion_mode"` and bounded `BatchCompletionModes` constants (`MessageLimit = "message_limit"`, `TimeLimit = "time_limit"`, `Shutdown = "shutdown"`).
    - `ServiceBrokerMetrics.RecordBatchConsumed(destinationName, completionMode, outcome, batchSize, durationMs)` recording (with cardinality-safe destination names via `GetMetricDestinationName` so temporary endpoints collapse to `"tmp:*"`):
      - `servicebroker.batch.size` (`Histogram<int>`, unit `{message}`)
      - `servicebroker.batch.process.duration` (`Histogram<double>`, unit `ms`)
  - `SensitiveDataRedactor.IsSensitiveHeaderName(string?)` and enhanced `ScrubSecrets(string?)` scrubbing for `x-sb-api-key`, `x-api-key`, `authorization`, colon/equals/JSON header secrets, and `Bearer`/`Basic` tokens (including dotted JWTs).
- **`ServiceBroker.Net.Management`:** Typed Management REST API & diagnostics DTOs for `ServiceBroker.Net.Service`, including:
  - Auth & capability discovery: `ManagementAuthMeDto`, `ManagementCapabilitiesDto` (`GET /api/v1/auth/me` auth state, resolved roles, effective RBAC/operational capability flags including `CanCancelScheduled`, `CanManageRecurringSchedules`, and `CanInspectPayloads`, and optional OIDC navigation URLs).
  - Selective DLQ inspection, replay & purge: `DeadLetterQueueEntryKey(Guid ConversationHandle, long MessageSequenceNumber)` (targets individual corrupt/unparseable entries without a `MessageId`), `DeadLetterPeekResponse` (`ScannedCount`, `HasMore`), `DeadLetterReplayRequest` (`MessageIds`, `MessageType`, `Reason`, `OlderThanUtc`, `NewerThanUtc`, `TargetEndpoint`, `OriginalEndpoint`), `DeadLetterReplayResponse` (`ScannedCount`, `SkippedCount`, `TargetEndpoint`), `DeadLetterPurgeRequest` (`MessageIds`, `MessageType`, `Reason`, `OlderThanUtc`, `NewerThanUtc`, `OriginalEndpoint`, `QueueEntryKeys`), and `DeadLetterPurgeResponse` (`ScannedCount`, `SkippedCount`).
  - Recurring CRON scheduling DTOs: `RecurringScheduleDto` (including `Origin`, `PayloadRedacted`, `RoutingKey`), `RecurringSchedulesResponse`, `RecurringScheduleActionResponse`, `TriggerRecurringScheduleResponse`, `DeleteRecurringScheduleResponse`, `CreateManualRecurringScheduleRequest`, and `UpdateManualRecurringScheduleRequest` (nullable `Headers`/`Payload` for redaction-safe partial `PUT`, trailing `RoutingKey`).
  - Subscription routing & alternate endpoint DTOs: `SubscriptionDto` (with `BindingKey`, `RoutingKeyPattern`, `HeaderFilters`, `MatchAllHeaders`), `DeleteSubscriptionRequest` (optional `BindingKey` for single-binding retirement), and `PipelineOverviewDto` (`AlternateEndpoint`).
  - Scheduling & live diagnostics: `ScheduledMessageDto`, `ScheduledMessagesResponse`, `CancelScheduledMessageResponse`, `ScheduledMessageOperationKind`, `ScheduledMessageStatus`, `ConnectedClientStreamDto` (with optional trailing `PrincipalId` and `AuthenticationScheme`), `EndpointDiagnosticsDto` (with optional trailing `DeadLetterEndpoint`, `IsTemporary = false`, `ExpiresAtUtc = null`, `OwnerInstanceId = null`, and `HasDeadLetterQueue = true`), `PipelineOverviewDto` (with `SchedulerQueueDepth`, `PendingScheduledMessageCount`, `ActiveRecurringScheduleCount`, and trailing `TSqlInitiatorQueueDepth`), and `TopologyScriptResponse` (with trailing `SqlProducerRole` for least-privilege T-SQL producer `EXECUTE`-only grants).
- **`ServiceBroker.Net.Security`:** Transport-agnostic client credential primitives (`IClientCredentialsProvider`) and canonical lowercase HTTP/2 metadata header constants (`BrokerSecurityHeaders`: `ApiKeyHeaderName = "x-sb-api-key"`, `ManagementApiKeyHeaderName = "x-api-key"`, `AuthorizationHeaderName = "authorization"`, `BearerSchemePrefix = "Bearer "`).
- **`ServiceBroker.Net.Exceptions`:** Domain exceptions (`RequestTimeoutException`, `RequestFaultException`, `MessageSerializationException`, `CircuitBreakerOpenException` with `EndpointName` and `RetryAfter`, `BrokerAuthenticationException`, `BrokerAuthorizationException`, `TemporaryEndpointLimitExceededException` with `EndpointName` and `MaxTemporaryEndpoints`, `ServiceBrokerException`).

## Defining Message Contracts

```csharp
using ServiceBroker.Net.Protocol;

namespace MyCompany.Orders.Contracts;

[MessageType("urn:message:orders:submit-order:v1")]
public sealed record SubmitOrder(string OrderId, string CustomerId, decimal TotalAmount);

[MessageType("urn:message:orders:order-submitted:v1")]
public sealed record OrderSubmitted(string OrderId, decimal TotalAmount, DateTimeOffset SubmittedAt);
```

## Documentation & Resources

- **Abstractions Package:** [`ServiceBroker.Net.Abstractions`](https://www.nuget.org/packages/ServiceBroker.Net.Abstractions) — Shared contracts, messaging abstractions, wire envelope models, diagnostic primitives, and management DTOs.
- **Client SDK Package:** [`ServiceBroker.Net.Client`](https://www.nuget.org/packages/ServiceBroker.Net.Client)
- **Testing Harness Package:** [`ServiceBroker.Net.Testing`](https://www.nuget.org/packages/ServiceBroker.Net.Testing)
- **Outbox Abstractions Package:** [`ServiceBroker.Net.Outbox.Abstractions`](https://www.nuget.org/packages/ServiceBroker.Net.Outbox.Abstractions) — Provider-agnostic transactional outbox & consumer inbox contracts, options, and metrics.
- **Sagas Package:** [`ServiceBroker.Net.Sagas`](https://www.nuget.org/packages/ServiceBroker.Net.Sagas) — Strongly typed, compile-time-generic saga and state machine engine.
- **EF Core Outbox/Inbox Package:** [`ServiceBroker.Net.EntityFrameworkCore`](https://www.nuget.org/packages/ServiceBroker.Net.EntityFrameworkCore) — Bring-your-own-driver EF Core transactional outbox & consumer inbox integration.
- **Repository & Quickstart:** [github.com/Monarch73/ServiceBroker.NET](https://github.com/Monarch73/ServiceBroker.NET)
- **Technical Specification:** [docs/spec](https://github.com/Monarch73/ServiceBroker.NET/tree/main/docs/spec)
- **License:** [MIT](https://github.com/Monarch73/ServiceBroker.NET/blob/main/LICENSE)
