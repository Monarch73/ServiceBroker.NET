# Wave 1: Service `IConsumeDeliverySession` Boundary & Nested Type Extraction

- **Execution Order:** Wave 1 of 5 (Sequential).
- **Subagent:** `dotnet-implementer` (`Workspace: "inherit"`).
- **Goal:** Eliminate all `Grpc.Core`, `Google.Protobuf`, and `ServiceBroker.Net.Protocol.V1` coupling from `src/ServiceBroker.Net.Service/Broker/` and promote `EndpointReceiveCoordinator`'s four nested types into standalone top-level files (`RCS1060`).
- **Prerequisites:** Read [`README.md`](./README.md) and inspect:
  - [`EndpointReceiveCoordinator.cs`](../../../src/ServiceBroker.Net.Service/Broker/EndpointReceiveCoordinator.cs)
  - [`BrokerGrpcService.cs`](../../../src/ServiceBroker.Net.Service/Grpc/BrokerGrpcService.cs)
  - [`ServiceEngineMajorUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ServiceEngineMajorUnitTests.cs)
  - [`ServiceTransportAndStoresUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ServiceTransportAndStoresUnitTests.cs)

---

## Step 1: Create Transport-Agnostic Consume Session Contracts & Models (`Service/Broker/`)

Create each top-level `internal` type in its own `.cs` file under `src/ServiceBroker.Net.Service/Broker/` with `namespace ServiceBroker.Net.Service.Broker;` and LF endings (`RCS1060`, `IDE0130`, `IDE0161`):

1. **`ConsumeSessionInit.cs`**
   - `internal sealed record ConsumeSessionInit(string EndpointName, int InitialCredits, int ReceiveBatchSize, string ClientInstanceId, string ApplicationName);`
2. **`ConsumeClientEventKind.cs`**
   - `internal enum ConsumeClientEventKind { Credits = 1, Ack = 2, Nack = 3, Heartbeat = 4, Drain = 5 }`
3. **`DownstreamSendItem.cs`**
   - `internal sealed record DownstreamSendItem(string EndpointName, string? PartitionKey, ReadOnlyMemory<byte> EnvelopeJsonUtf8);`
4. **`DownstreamPublishItem.cs`**
   - `internal sealed record DownstreamPublishItem(IReadOnlyList<string> MessageTypes, string? PartitionKey, ReadOnlyMemory<byte> EnvelopeJsonUtf8);`
5. **`DeliveryAckPayload.cs`**
   - `internal sealed record DeliveryAckPayload(string DeliveryId, IReadOnlyList<DownstreamSendItem> DownstreamSends, IReadOnlyList<DownstreamPublishItem> DownstreamPublishes, ReadOnlyMemory<byte> ResponseEnvelopeJsonUtf8);`
6. **`DeliveryNackAction.cs`**
   - `internal enum DeliveryNackAction { DeadLetter = 0, DelayedRedelivery = 1, RequestFault = 2, Discard = 3 }`
7. **`DeliveryNackPayload.cs`**
   - `internal sealed record DeliveryNackPayload(string DeliveryId, DeliveryNackAction Action, string ExceptionType, string FaultMessage, string FaultErrorCode, int DelaySeconds, int RetryAttempts, int DeadLetterReason, string StackTrace, string ClientHostName);`
8. **`DeliveredBrokerMessage.cs`**
   - Transport-agnostic outbound delivery payload carrying: `string DeliveryId`, `Guid ConversationHandle`, `Guid ConversationGroupId`, `long MessageSequenceNumber`, `ReadOnlyMemory<byte> EnvelopeJsonUtf8` (mapped zero-copy from `ReceivedBrokerMessage.MessageBody`), `string ServiceName`, `string ContractName`, `int RetryAttempt`, `int RedeliveryAttempt`, `DateTimeOffset LeaseExpiresAt`, `bool ExpectsResponse`.
9. **`ConsumeClientEvent.cs`**
   - `internal sealed record ConsumeClientEvent(ConsumeClientEventKind Kind, int AdditionalCredits = 0, string DeliveryId = "", DeliveryAckPayload? Ack = null, DeliveryNackPayload? Nack = null);`
10. **`IConsumeDeliverySession.cs`**
    - `internal interface IConsumeDeliverySession : IDisposable` with:
      - `ConsumeSessionInit Init { get; }`
      - `IAsyncEnumerable<ConsumeClientEvent> ReadClientEventsAsync(CancellationToken cancellationToken);`
      - `Task SendDeliveryAsync(DeliveredBrokerMessage delivery, CancellationToken cancellationToken);`
      - `Task SendLeaseExtendedAsync(string deliveryId, DateTimeOffset newLeaseExpiresAt, CancellationToken cancellationToken);`
      - `Task TrySendDrainingAsync(string reason, CancellationToken cancellationToken);`

---

## Step 2: Promote Nested Types Out of `EndpointReceiveCoordinator.cs` (`Service/Broker/`)

Extract each nested type to its own file under `src/ServiceBroker.Net.Service/Broker/`:

1. **`SettlementKind.cs`**: `internal enum SettlementKind { Ack, Nack, Abandoned, LeaseExpired }`
2. **`DeliverySettlement.cs`**: `internal sealed record DeliverySettlement(SettlementKind Kind, DeliveryAckPayload? Ack = null, DeliveryNackPayload? Nack = null);`
3. **`CreditWindow.cs`**: `internal sealed class CreditWindow : IDisposable`
   - Preserve exact semaphore + `_outstanding` clamping logic (`WaitAsync`, `TryWaitZero`, `MarkDelivered`, `GrantFromClient`, `TryReclaimOne`, `ReturnUnused`, `CurrentAvailable`, `OutstandingCount`, `Dispose`).
   - *(Do NOT alter `_outstanding` clamp behavior — add a brief inline comment noting that wire `GrantCredits` has no `delivery_id`, so decrementing reclaimed debt without correlation would risk starving credits if a timed-out client never sends `GrantCredits`.)*
4. **`PendingDelivery.cs`**: `internal sealed class PendingDelivery(DateTimeOffset leaseExpiresAt, DateTimeOffset maxLeaseExpiry)`
   - Update `TrySetAck(DeliveryAckPayload ack)` and `TrySetNack(DeliveryNackPayload nack)` to accept domain payloads instead of Protobuf `DeliveryAck` / `DeliveryNack`.
   - Preserve exact lock-protected `TryExtendLease` and `WaitForSettlementAsync` lease-recheck / cancellation / expiration behavior.

---

## Step 3: Create `GrpcConsumeStreamSession.cs` (`Service/Grpc/`)

Create `src/ServiceBroker.Net.Service/Grpc/GrpcConsumeStreamSession.cs` (`namespace ServiceBroker.Net.Service.Grpc;`):

1. Implement `internal sealed class GrpcConsumeStreamSession : IConsumeDeliverySession`:
   - Static factory `AcceptAsync(IAsyncStreamReader<ConsumeClientFrame> requestStream, IServerStreamWriter<ConsumeServerFrame> responseStream, CancellationToken cancellationToken)`:
     - Reads first frame via `await requestStream.MoveNext(cancellationToken).ConfigureAwait(false)`. Returns `null` if `MoveNext` returns `false`.
     - Validates `firstFrame.FrameCase == ConsumeClientFrame.FrameOneofCase.Init && firstFrame.Init is not null`; otherwise throws `new RpcException(new Status(StatusCode.InvalidArgument, "First ConsumeStream frame must be ConsumeStreamInit."))`.
     - Maps `ConsumeStreamInit` into `ConsumeSessionInit` and constructs `GrpcConsumeStreamSession` owning `_requestStream`, `_responseStream`, and `_writeLock = new SemaphoreSlim(1, 1)`.
   - `ReadClientEventsAsync(CancellationToken)`: reads subsequent `ConsumeClientFrame` frames and translates `Credits`, `Ack`, `Nack`, `Heartbeat`, and `Drain` into `ConsumeClientEvent` (ignoring `Init`/unknown cases cleanly). Map `Protocol.V1.NackAction` -> `DeliveryNackAction`, `OutgoingMessage` -> `DownstreamSendItem` / `DownstreamPublishItem`, and `ByteString.Memory`.
   - `SendDeliveryAsync(DeliveredBrokerMessage, CancellationToken)`: maps `DeliveredBrokerMessage` -> `DeliveredMessage` (using `UnsafeByteOperations.UnsafeWrap(delivery.EnvelopeJsonUtf8)`) inside `ConsumeServerFrame { Delivery = ... }` and writes via `_writeLock`.
   - `SendLeaseExtendedAsync(string deliveryId, DateTimeOffset newLeaseExpiresAt, CancellationToken)`: builds `ConsumeServerFrame { LeaseExtended = ... }` and writes via `_writeLock`. **Bug fix:** catch `Exception ex when ex is OperationCanceledException or InvalidOperationException or IOException or RpcException or ObjectDisposedException` when writing on a concurrently closing stream (instead of letting `readerTask` fault with an unmapped `InvalidOperationException` -> `StatusCode.Unknown`).
   - `TrySendDrainingAsync(string reason, CancellationToken)`: writes `ConsumeServerFrame { Draining = new ServerDraining { Reason = reason } }` under `_writeLock`, catching `OperationCanceledException or InvalidOperationException or IOException or RpcException or ObjectDisposedException`.
   - `Dispose()`: disposes `_writeLock`.

---

## Step 4: Wire `BrokerGrpcService.cs` & Decouple `EndpointReceiveCoordinator.cs`

1. Update [`BrokerGrpcService.cs`](../../../src/ServiceBroker.Net.Service/Grpc/BrokerGrpcService.cs) `ConsumeStream`:
   ```csharp
   try
   {
       using GrpcConsumeStreamSession? session = await GrpcConsumeStreamSession
           .AcceptAsync(requestStream, responseStream, context.CancellationToken)
           .ConfigureAwait(false);
       if (session is null)
       {
           return;
       }

       await _receiveCoordinator
           .RunStreamSessionAsync(session, context.CancellationToken)
           .ConfigureAwait(false);
   }
   catch (Exception ex) when (TryMapToRpcException(ex, out RpcException? rpcEx))
   {
       throw rpcEx;
   }
   ```
   *(Disposing `session` in `ConsumeStream`'s `using` block guarantees `_writeLock` stays alive until `RunStreamSessionAsync`'s `finally` awaits any in-flight `drainingNotifyTask`.)*
2. Update [`EndpointReceiveCoordinator.cs`](../../../src/ServiceBroker.Net.Service/Broker/EndpointReceiveCoordinator.cs):
   - Remove `using Google.Protobuf;`, `using Grpc.Core;`, and `using ServiceBroker.Net.Protocol.V1;`.
   - Change `RunStreamSessionAsync` signature to `internal async Task RunStreamSessionAsync(IConsumeDeliverySession session, CancellationToken callCancellationToken)`.
   - Replace direct `requestStream` / `responseStream` / `ConsumeServerFrame` / `ConsumeClientFrame` / `WriteFrameAsync` / `TrySendDrainingAsync` / `RpcException` usage with `session` methods.
   - Remove the 4 nested types from the bottom of `EndpointReceiveCoordinator.cs`.
   - Ensure `RunReceiveWorkerLoopAsync` compiles cleanly against `DeliveredBrokerMessage`, `DeliveryAckPayload`, `DeliveryNackPayload`, and `DeliveryNackAction` (full worker/settlement decomposition happens in Wave 2).

---

## Step 5: Update Unit Tests & Add Grpc/Protobuf Architecture Guard

1. Update [`ServiceEngineMajorUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ServiceEngineMajorUnitTests.cs) (`L80`–`L152`): replace `EndpointReceiveCoordinator.CreditWindow`, `EndpointReceiveCoordinator.PendingDelivery`, `EndpointReceiveCoordinator.DeliverySettlement`, `EndpointReceiveCoordinator.SettlementKind` with direct references to top-level `CreditWindow`, `PendingDelivery`, `DeliverySettlement`, `SettlementKind`, `DeliveryAckPayload`, `DeliveryNackPayload`, `DeliveryNackAction`.
2. Update [`ServiceTransportAndStoresUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/ServiceTransportAndStoresUnitTests.cs): add `BrokerDirectory_ContainsZeroGrpcOrProtobufReferences()` scanning `src/ServiceBroker.Net.Service/Broker/**/*.cs` and failing if any file contains `Grpc.Core`, `Google.Protobuf`, `ServiceBroker.Net.Protocol.V1`, `RpcException`, `IAsyncStreamReader`, `IServerStreamWriter`, or `ServerCallContext`.

---

## Step 6: Wave 1 Verification Gate

Run (using `dotnet restore /p:NuGetAudit=false` if needed, then `--no-restore`):
1. `dotnet format --verify-no-changes --no-restore` -> exit `0`.
2. `dotnet build --no-restore` -> `0 Warning(s), 0 Error(s)`.
3. `dotnet test --no-build --filter "TestCategory=Unit" --verbosity normal` -> all unit tests pass (including `BrokerDirectory_ContainsZeroGrpcOrProtobufReferences`).
