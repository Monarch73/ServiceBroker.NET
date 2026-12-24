# Wave 1 — Public Contracts (`ServiceBroker.Net.Abstractions`) & Additive Protobuf (`broker.proto`)

## Goal

Add all new public scheduling contracts, management DTOs, diagnostic constants/metrics, and additive gRPC Protobuf definitions so downstream waves build cleanly without placeholder stubs.

> **Staging Note (Clean Interface Evolution):**
> - `PipelineOverviewDto` primary constructor evolution (`SchedulerQueueDepth`, `PendingScheduledMessageCount`) occurs in **Wave 2** alongside `PipelineDiagnosticsService` and its existing test call sites.
> - `IBus : IMessageScheduler` and `ConsumeContext : IMessageScheduler` inheritance occurs in **Wave 3** alongside `ClientBus`, `ClientConsumeContext<TMessage>`, and test stubs.
>
> Staging those two changes alongside their implementations keeps every wave compiling and passing with zero temporary `NotImplementedException` stubs.

---

## Part A — `ServiceBroker.Net.Abstractions` (1 top-level type per file, file-scoped namespace, full XML docs)

### New Public Messaging Contracts (`namespace ServiceBroker.Net.Messaging;`)
1. `src/ServiceBroker.Net.Abstractions/Messaging/ScheduledMessageHandle.cs`
   ```csharp
   namespace ServiceBroker.Net.Messaging;

   /// <summary>
   /// Handle returned when scheduling a message for future delivery, carrying the cancellation <see cref="TokenId"/>.
   /// </summary>
   /// <param name="TokenId">Unique cancellation token identifier (UUIDv7) for <see cref="IMessageScheduler.CancelScheduledAsync"/>.</param>
   /// <param name="MessageId">Unique envelope message identifier (UUIDv7) of the scheduled message.</param>
   /// <param name="ScheduledEnqueueTimeUtc">Normalized UTC timestamp when the message is scheduled to be enqueued.</param>
   public sealed record ScheduledMessageHandle(
       Guid TokenId,
       Guid MessageId,
       DateTimeOffset ScheduledEnqueueTimeUtc);
   ```
2. `src/ServiceBroker.Net.Abstractions/Messaging/IMessageScheduler.cs`
   ```csharp
   using ServiceBroker.Net.Protocol;

   namespace ServiceBroker.Net.Messaging;

   /// <summary>
   /// Schedules durable point-to-point commands and multicast events for future delivery via native SQL Server
   /// Service Broker <c>BEGIN CONVERSATION TIMER</c> and cancels pending scheduled messages.
   /// </summary>
   public interface IMessageScheduler
   {
       Task<ScheduledMessageHandle> ScheduleSendAsync<TMessage>(
           string endpointName,
           DateTimeOffset scheduledEnqueueTime,
           TMessage message,
           Action<SendContext<TMessage>>? configure = null,
           CancellationToken cancellationToken = default)
           where TMessage : class;

       Task<ScheduledMessageHandle> ScheduleSendAsync<TMessage>(
           string endpointName,
           TimeSpan delay,
           TMessage message,
           Action<SendContext<TMessage>>? configure = null,
           CancellationToken cancellationToken = default)
           where TMessage : class;

       Task<ScheduledMessageHandle> SchedulePublishAsync<TMessage>(
           DateTimeOffset scheduledEnqueueTime,
           TMessage message,
           Action<PublishContext<TMessage>>? configure = null,
           CancellationToken cancellationToken = default)
           where TMessage : class;

       Task<ScheduledMessageHandle> SchedulePublishAsync<TMessage>(
           TimeSpan delay,
           TMessage message,
           Action<PublishContext<TMessage>>? configure = null,
           CancellationToken cancellationToken = default)
           where TMessage : class;

       Task<bool> CancelScheduledAsync(
           Guid tokenId,
           CancellationToken cancellationToken = default);
   }
   ```

### Protocol Updates (`namespace ServiceBroker.Net.Protocol;`)
3. `src/ServiceBroker.Net.Abstractions/Protocol/SendContext.cs` (edit):
   - Add `public DateTimeOffset? ScheduledEnqueueTime { get; set; }` with XML docs explaining UTC normalization and immediate dispatch when `null` or `<= nowUtc`.
4. `src/ServiceBroker.Net.Abstractions/Protocol/ServiceBrokerHeaders.cs` (edit):
   - Add `public const string ScheduledEnqueueTime = "sb-scheduled-enqueue-time";` with XML doc.

### New Management DTOs (`namespace ServiceBroker.Net.Management;`)
5. `src/ServiceBroker.Net.Abstractions/Management/ScheduledMessageOperationKind.cs`
   - `public enum ScheduledMessageOperationKind { Send = 0, Publish = 1 }`
6. `src/ServiceBroker.Net.Abstractions/Management/ScheduledMessageStatus.cs`
   - `public enum ScheduledMessageStatus { Pending = 0, Dispatched = 1, Cancelled = 2 }`
7. `src/ServiceBroker.Net.Abstractions/Management/ScheduledMessageDto.cs`
   - `public sealed record ScheduledMessageDto(Guid TokenId, Guid? MessageId, ScheduledMessageOperationKind OperationKind, string? TargetEndpoint, string? PartitionKey, string? PrimaryMessageType, IReadOnlyList<string> MessageTypes, DateTimeOffset ScheduledEnqueueTimeUtc, ScheduledMessageStatus Status, DateTimeOffset CreatedAtUtc, DateTimeOffset? DispatchedAtUtc, IReadOnlyDictionary<string, string>? Headers, JsonElement? Payload, bool PayloadRedacted);`
8. `src/ServiceBroker.Net.Abstractions/Management/ScheduledMessagesResponse.cs`
   - `public sealed record ScheduledMessagesResponse(bool PayloadInspectionEnabled, int Count, long TotalPendingCount, IReadOnlyList<ScheduledMessageDto> Messages);`
9. `src/ServiceBroker.Net.Abstractions/Management/CancelScheduledMessageResponse.cs`
   - `public sealed record CancelScheduledMessageResponse(Guid TokenId, bool Cancelled);`

### Additive Diagnostics & Metrics (`namespace ServiceBroker.Net.Diagnostics;`)
10. `src/ServiceBroker.Net.Abstractions/Diagnostics/ServiceBrokerDiagnostics.cs` (edit):
    - `Tags`: add `public const string ServiceBrokerScheduleTokenId = "servicebroker.schedule.token_id";`
    - `Operations`: add `public const string Schedule = "schedule";` and `public const string CancelSchedule = "cancel_schedule";`
11. `src/ServiceBroker.Net.Abstractions/Diagnostics/ServiceBrokerMetrics.cs` (edit):
    - Add counters on `Meter`:
      - `servicebroker.messages.scheduled` (`RecordMessageScheduled(string destinationOrMessageType, string component)`)
      - `servicebroker.messages.schedule_dispatched` (`RecordScheduledMessageDispatched(string destinationOrMessageType)`)
      - `servicebroker.messages.schedule_cancelled` (`RecordScheduledMessageCancelled(string component)`)

---

## Part B — Additive Protobuf (`protos/servicebroker/v1/broker.proto`)

Normalize `protos/servicebroker/v1/broker.proto` to LF line endings (`\n`) consistent with `.editorconfig`. Add strictly additive definitions:
- On `service BrokerService`:
  - `rpc ScheduleMessage (ScheduleMessageRequest) returns (ScheduleMessageResponse);`
  - `rpc CancelScheduledMessage (CancelScheduledMessageRequest) returns (CancelScheduledMessageResponse);`
- On `message DeliveryAck`:
  - `repeated ScheduledOutgoingMessage downstream_schedules = 5;`
- New messages & enum:
  - `enum ScheduledOperationKind { SCHEDULED_OPERATION_KIND_UNSPECIFIED = 0; SCHEDULED_OPERATION_KIND_SEND = 1; SCHEDULED_OPERATION_KIND_PUBLISH = 2; }`
  - `message ScheduledOutgoingMessage { string token_id = 1; ScheduledOperationKind operation_kind = 2; OutgoingMessage message = 3; int64 scheduled_enqueue_unix_ms = 4; }`
  - `message ScheduleMessageRequest { ScheduledOutgoingMessage scheduled_message = 1; }`
  - `message ScheduleMessageResponse { string token_id = 1; string message_id = 2; int64 scheduled_enqueue_unix_ms = 3; }`
  - `message CancelScheduledMessageRequest { string token_id = 1; }`
  - `message CancelScheduledMessageResponse { bool cancelled = 1; }`

---

## Part C — Wave 1 Unit Tests

Add `src/ServiceBroker.Net.Tests/Unit/MessageSchedulingContractsTests.cs`:
- Verify `SendContext.ScheduledEnqueueTime` defaults to `null` and is inherited by `SendContext<T>` and `PublishContext<T>`.
- Verify `ServiceBrokerHeaders.ScheduledEnqueueTime` value and `ServiceBrokerDiagnostics` tag/operation constants.
- Verify `ScheduledMessageHandle`, `ScheduledMessageDto`, `ScheduledMessagesResponse`, `CancelScheduledMessageResponse`, and `ServiceBrokerMetrics` recording calls (marked `[DoNotParallelize]` if attaching a `MeterListener`).

---

## Wave 1 Gate

1. Confirm `dotnet --version` starts with `10.`.
2. Run `dotnet format --verify-no-changes --no-restore`.
3. Run `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
4. Run `dotnet pack src/ServiceBroker.Net.Abstractions/ServiceBroker.Net.Abstractions.csproj --configuration Release` (verifies `<EnablePackageValidation>true</EnablePackageValidation>`).
5. Run `dotnet test --no-build --filter TestCategory=Unit`.
