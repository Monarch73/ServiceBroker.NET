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

- **`ServiceBroker.Net.Messaging`:** Messaging contracts (`IBus : IMessageScheduler`, `IMessageScheduler`, `ScheduledMessageHandle`, `IPublishEndpoint`, `ISendEndpointProvider`, `ISendEndpoint`, `IConsumer<TMessage>`, `ConsumeContext : IMessageScheduler`, `ConsumeContext<TMessage>`, `IRequestClient<TRequest>`, `Response<TResponse>`).
- **`ServiceBroker.Net.Protocol`:** Canonical wire & DLQ models (`MessageEnvelope`, `DeadLetterEnvelope`, `DeadLetterReason`, `FaultMetadata`, `SendContext` with `DateTimeOffset? ScheduledEnqueueTime`, `PublishContext<TMessage>`, `ServiceBrokerHeaders` including `ScheduledEnqueueTime = "sb-scheduled-enqueue-time"` and `DeadLetterReplayCount = "sb-dlq-replay-count"`) and URN message identity (`[MessageType("urn:message:...")]`).
- **`ServiceBroker.Net.Diagnostics`:** OpenTelemetry `ActivitySource` (`ServiceBroker.Net`), `System.Diagnostics.Metrics` instrument definitions, and secret redaction:
  - Scheduling operations (`Operations.Schedule`, `Operations.CancelSchedule`), `Tags.ServiceBrokerScheduleTokenId`, and metrics (`servicebroker.messages.scheduled`, `servicebroker.messages.schedule_dispatched`, `servicebroker.messages.schedule_cancelled`).
  - Authentication/authorization bounded-cardinality tags (`Tags.ServiceBrokerAuthScheme`, `Tags.ServiceBrokerAuthOutcome`, `Tags.ServiceBrokerAclOperation`) and counters (`servicebroker.auth.attempts`, `servicebroker.authz.denied`).
  - Resilience state tag (`Tags.ServiceBrokerResilienceState = "servicebroker.resilience.state"`), bounded state constants (`ResilienceStates.Closed = "closed"`, `ResilienceStates.Open = "open"`, `ResilienceStates.HalfOpen = "half_open"`), and `ServiceBrokerMetrics` instruments:
    - `servicebroker.kill_switch.transitions` (`RecordKillSwitchStateTransition`, unit `{transition}`)
    - `servicebroker.circuit_breaker.transitions` (`RecordCircuitBreakerStateTransition`, unit `{transition}`)
    - `servicebroker.circuit_breaker.rejected` (`RecordCircuitBreakerRejected`, unit `{message}`)
    - `servicebroker.rate_limit.wait.duration` (`RecordRateLimitWait`, unit `ms`)
  - `SensitiveDataRedactor.IsSensitiveHeaderName(string?)` and enhanced `ScrubSecrets(string?)` scrubbing for `x-sb-api-key`, `x-api-key`, `authorization`, colon/equals/JSON header secrets, and `Bearer`/`Basic` tokens (including dotted JWTs).
- **`ServiceBroker.Net.Management`:** Typed Management REST API & diagnostics DTOs for `ServiceBroker.Net.Service`, including:
  - Auth & capability discovery: `ManagementAuthMeDto`, `ManagementCapabilitiesDto` (`GET /api/v1/auth/me` auth state, resolved roles, effective RBAC/operational capability flags including `CanCancelScheduled` and `CanInspectPayloads`, and optional OIDC navigation URLs).
  - Selective DLQ inspection, replay & purge: `DeadLetterQueueEntryKey(Guid ConversationHandle, long MessageSequenceNumber)` (targets individual corrupt/unparseable entries without a `MessageId`), `DeadLetterPeekResponse` (`ScannedCount`, `HasMore`), `DeadLetterReplayRequest` (`MessageIds`, `MessageType`, `Reason`, `OlderThanUtc`, `NewerThanUtc`, `TargetEndpoint`, `OriginalEndpoint`), `DeadLetterReplayResponse` (`ScannedCount`, `SkippedCount`, `TargetEndpoint`), `DeadLetterPurgeRequest` (`MessageIds`, `MessageType`, `Reason`, `OlderThanUtc`, `NewerThanUtc`, `OriginalEndpoint`, `QueueEntryKeys`), and `DeadLetterPurgeResponse` (`ScannedCount`, `SkippedCount`).
  - Scheduling & live diagnostics: `ScheduledMessageDto`, `ScheduledMessagesResponse`, `CancelScheduledMessageResponse`, `ScheduledMessageOperationKind`, `ScheduledMessageStatus`, `ConnectedClientStreamDto` (with optional trailing `PrincipalId` and `AuthenticationScheme`), `EndpointDiagnosticsDto` (with optional trailing `DeadLetterEndpoint`), and `PipelineOverviewDto` (with positional `SchedulerQueueDepth` and `PendingScheduledMessageCount` right after `BusQueueDepth`).
- **`ServiceBroker.Net.Security`:** Transport-agnostic client credential primitives (`IClientCredentialsProvider`) and canonical lowercase HTTP/2 metadata header constants (`BrokerSecurityHeaders`: `ApiKeyHeaderName = "x-sb-api-key"`, `ManagementApiKeyHeaderName = "x-api-key"`, `AuthorizationHeaderName = "authorization"`, `BearerSchemePrefix = "Bearer "`).
- **`ServiceBroker.Net.Exceptions`:** Domain exceptions (`RequestTimeoutException`, `RequestFaultException`, `MessageSerializationException`, `CircuitBreakerOpenException` with `EndpointName` and `RetryAfter`, `BrokerAuthenticationException`, `BrokerAuthorizationException`, `ServiceBrokerException`).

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

- **Client SDK Package:** [`ServiceBroker.Net.Client`](https://www.nuget.org/packages/ServiceBroker.Net.Client)
- **Testing Harness Package:** [`ServiceBroker.Net.Testing`](https://www.nuget.org/packages/ServiceBroker.Net.Testing)
- **Outbox Abstractions Package (upcoming NuGet):** [`ServiceBroker.Net.Outbox.Abstractions`](../ServiceBroker.Net.Outbox.Abstractions/README.md) — Provider-agnostic transactional outbox & consumer inbox contracts, options, and metrics.
- **EF Core Outbox/Inbox Package (upcoming NuGet):** [`ServiceBroker.Net.EntityFrameworkCore`](../ServiceBroker.Net.EntityFrameworkCore/README.md) — Bring-your-own-driver EF Core transactional outbox & consumer inbox integration.
- **Repository & Quickstart:** [github.com/Monarch73/ServiceBroker.NET](https://github.com/Monarch73/ServiceBroker.NET)
- **Technical Specification:** [docs/spec](https://github.com/Monarch73/ServiceBroker.NET/tree/main/docs/spec)
- **License:** [MIT](https://github.com/Monarch73/ServiceBroker.NET/blob/main/LICENSE)
