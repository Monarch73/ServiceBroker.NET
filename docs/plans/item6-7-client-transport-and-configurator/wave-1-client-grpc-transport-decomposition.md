# Wave 1: Client `GrpcBrokerTransport` Decomposition (`GrpcProtoMapper` & `GrpcBrokerConsumeStream`)

- **Execution Order:** Wave 1 of 3 (Sequential).
- **Subagent:** `dotnet-implementer` (`Workspace: "inherit"`).
- **Goal:** Resolve Client Major #6 (`todo3.md` / `todo4.md` Client Major #2) by promoting `GrpcBrokerConsumeStream` into its own file (`RCS1060`), extracting Protobuf <-> DTO translations into `GrpcProtoMapper.cs` (eliminating hardcoded `Environment.MachineName` inside stream serialization), and consolidating all 6x duplicated unary `RpcException` catch blocks in [`GrpcBrokerTransport.cs`](../../../src/ServiceBroker.Net.Client/Transport/GrpcBrokerTransport.cs) without hot-path allocations.
- **Prerequisites:** Read [`README.md`](./README.md) and inspect:
  - [`GrpcBrokerTransport.cs`](../../../src/ServiceBroker.Net.Client/Transport/GrpcBrokerTransport.cs)
  - [`IBrokerGrpcTransport.cs`](../../../src/ServiceBroker.Net.Client/Transport/IBrokerGrpcTransport.cs)
  - [`IBrokerConsumeStream.cs`](../../../src/ServiceBroker.Net.Client/Transport/IBrokerConsumeStream.cs)
  - [`Review2ClientFixesUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/Review2ClientFixesUnitTests.cs) (`L922–952`)

---

## Step 1: Create `GrpcProtoMapper.cs` (`Client/Transport/`)

Create `src/ServiceBroker.Net.Client/Transport/GrpcProtoMapper.cs` (`internal static class`, `namespace ServiceBroker.Net.Client.Transport;`, LF endings, `RCS1060`):

Move all Protobuf <-> client-DTO translations cleanly into static helpers while preserving zero-copy `UnsafeByteOperations.UnsafeWrap` and `ByteString.Memory`:

1. `ToProtoOutgoing(OutgoingTransportMessage message)`:
   - Maps `EndpointName`, `PartitionKey`, `UnsafeByteOperations.UnsafeWrap(message.EnvelopeJsonUtf8)`, and `MessageTypes`.
2. `ToRegisterEndpointRequest(ServiceBrokerClientOptions options, ClientEndpointRegistration endpoint, int receiveWaitTimeoutMs)`:
   - Maps client/endpoint registration fields and distinct `SubscribedMessageTypes`.
3. `ToConsumeStreamInitFrame(ServiceBrokerClientOptions options, ClientEndpointRegistration endpoint)`:
   - Maps `ConsumeClientFrame { Init = new ConsumeStreamInit { ... } }`.
4. `ToBrokerRequestMessage(string? destinationEndpoint, ReadOnlyMemory<byte> requestEnvelopeJsonUtf8, int timeoutMs)` and `ToTransportResponse(BrokerResponseMessage response)`.
5. `ToSettlementFrame(DeliverySettlementRequest settlement, string clientHostName)`:
   - Handles both `IsAck == true` (`DeliveryAck` with `DownstreamSends`, `DownstreamPublishes`, and optional `ResponseEnvelopeBytes` via `UnsafeWrap`) and `IsAck == false` (`DeliveryNack` using `clientHostName` passed explicitly rather than calling `Environment.MachineName` inline + `MapNackAction(ClientNackAction)`).
6. Control frames: `ToGrantCreditsFrame(int additionalCredits)`, `ToHeartbeatFrame(string deliveryId)`, `ToDrainFrame()`.
7. `TryToConsumeServerEvent(ConsumeServerFrame frame, out ConsumeServerEvent serverEvent)`:
   - Translates `Delivery` (`DeliveredMessage` -> `ReceivedClientDelivery` + `ServiceBrokerReceiveInfo`), `Draining` (`ServerDraining`), and `LeaseExtended` (`LeaseExtended`); returns `false` on `FrameOneofCase.None` or null oneof payload.

---

## Step 2: Promote `GrpcBrokerConsumeStream.cs` (`Client/Transport/`)

Create `src/ServiceBroker.Net.Client/Transport/GrpcBrokerConsumeStream.cs` (`internal sealed class`, `namespace ServiceBroker.Net.Client.Transport;`, LF endings, `RCS1060`):

1. Constants at top of class (`PascalCase`):
   - `private static readonly TimeSpan DisposeWriteLockTimeout = TimeSpan.FromMilliseconds(250);`
2. Constructor:
   - Keep `public GrpcBrokerConsumeStream(AsyncDuplexStreamingCall<ConsumeClientFrame, ConsumeServerFrame> call, string? clientHostName = null)` OR provide a primary constructor/chained 1-arg constructor `public GrpcBrokerConsumeStream(AsyncDuplexStreamingCall<ConsumeClientFrame, ConsumeServerFrame> call) : this(call, Environment.MachineName)` + 2-arg overload taking `string clientHostName` so existing single-parameter reflection tests (`GetConstructors()[0].GetParameters()[0]` expecting `AsyncDuplexStreamingCall<,>` and `Activator.CreateInstance(..., call)`) continue working without friction!
   - When constructing from `GrpcBrokerTransport.OpenConsumeStreamAsync`, pass `clientHostName: _clientHostName` (initialized once in `GrpcBrokerTransport` as `Environment.MachineName` or passed in).
3. Delegate Protobuf serialization/deserialization cleanly to `GrpcProtoMapper` (`ReadEventsAsync`, `SendSettlementAsync`, `GrantCreditsAsync`, `SendHeartbeatAsync`, `SendDrainAsync`).
4. **Preserve every concurrency & disposal invariant:**
   - `_writeLock` MUST NOT be disposed in `DisposeAsync()` (`DisposeWriteLockTimeout` 250ms bounded wait).
   - `_disposeCts` cancellation, `ObjectDisposedException(nameof(GrpcBrokerConsumeStream))`, `_requestsCompleted` guard throwing `InvalidOperationException("ConsumeStream request stream has already been completed.")`, and `CompleteRequestsAsync` swallow/cancellation semantics remain intact.

---

## Step 3: Slim `GrpcBrokerTransport.cs` & Consolidate Unary RPC Boilerplate

Update [`GrpcBrokerTransport.cs`](../../../src/ServiceBroker.Net.Client/Transport/GrpcBrokerTransport.cs):

1. Remove the nested `GrpcBrokerConsumeStream` class and inline Protobuf mapping helpers (`ToProtoOutgoing` can either be removed or kept only if needed — prefer updating `GrpcProtoMapper.ToProtoOutgoing` and removing duplicate mapping code from `GrpcBrokerTransport`).
2. Keep constructor `public GrpcBrokerTransport(ServiceBrokerClientOptions options, TimeProvider? timeProvider = null)` (preserving `ConfigureGrpcChannel` and `SocketsHttpHandler` precedence, `ComputeTimeoutMs`, `ComputeGrpcDeadline`, `CreateTraceMetadata`, `TranslateRpcException`, `Dispose`, `DisposeAsync`).
3. Add private zero-allocation unary execution helpers using explicit `TState` + `static` delegate parameters so NO display-class closure or eager failure string interpolation allocates on the RPC success path:
   - `ExecuteUnaryRpcAsync<TState>(TState state, Func<BrokerService.BrokerServiceClient, TState, Metadata?, CancellationToken, Task> rpcCall, Func<TState, string> errorContextFactory, CancellationToken cancellationToken, bool includeTraceMetadata = true)`
   - `ExecuteUnaryRpcAsync<TState, TResult>(TState state, Func<BrokerService.BrokerServiceClient, TState, Metadata?, CancellationToken, Task<TResult>> rpcCall, Func<TState, string> errorContextFactory, CancellationToken cancellationToken, bool includeTraceMetadata = true, Func<RpcException, TState, Exception?>? specialRpcExceptionMapper = null)` (note: `RequestAsync` uses `specialRpcExceptionMapper` to translate `StatusCode.DeadlineExceeded && !ct.IsCancellationRequested` -> `RequestTimeoutException(requestMessageId, timeout)`).
   - Verify all 6 unary RPC methods (`RegisterEndpointAsync` with `includeTraceMetadata: false`, `SendAsync`, `SendBatchAsync`, `PublishAsync`, `PublishBatchAsync`, `RequestAsync`) go through these consolidated helpers with zero duplicated `try/catch (RpcException)` blocks!
4. Keep `OpenConsumeStreamAsync` passing `GrpcProtoMapper.ToConsumeStreamInitFrame(_options, endpoint)` and returning `new GrpcBrokerConsumeStream(call, _clientHostName)`.

---

## Step 4: Update `Review2ClientFixesUnitTests.cs` & Add Unit Tests

1. Update [`Review2ClientFixesUnitTests.cs`](../../../src/ServiceBroker.Net.Tests/Unit/Review2ClientFixesUnitTests.cs) (`L922–952`):
   - Replace `typeof(GrpcBrokerTransport.GrpcBrokerConsumeStream)` -> `typeof(GrpcBrokerConsumeStream)` and return type `GrpcBrokerConsumeStream`.
2. Create `src/ServiceBroker.Net.Tests/Unit/ClientTransportAndConfiguratorSplitUnitTests.cs` covering Wave 1:
   - `GrpcProtoMapper`: round-trip fidelity of `ToProtoOutgoing` (zero-copy segment check), `ToRegisterEndpointRequest`, `ToConsumeStreamInitFrame`, `ToBrokerRequestMessage`/`ToTransportResponse`, `ToSettlementFrame` (ACK sends/publishes/response + NACK all 4 actions with explicit `clientHostName`), `ToGrantCreditsFrame`, `ToHeartbeatFrame`, `ToDrainFrame`, and `TryToConsumeServerEvent` (`Delivery` with valid & invalid GUIDs, `Draining`, `LeaseExtended`, `FrameOneofCase.None`).
   - `GrpcBrokerConsumeStream`: custom `clientHostName` propagation into serialized NACK frame alongside 1-arg default constructor compatibility.
   - `GrpcBrokerTransport`: consolidated unary RPC error translation (`Unavailable`/`DeadlineExceeded`/`InvalidArgument`/arbitrary `RpcException`, plus `RequestAsync` `DeadlineExceeded -> RequestTimeoutException` vs caller cancellation -> `OperationCanceledException`).

---

## Step 5: Wave 1 Verification Gate

Run (after `dotnet restore /p:NuGetAudit=false` if needed):
1. `dotnet format --verify-no-changes --no-restore` -> exit `0`.
2. `dotnet build --no-restore` -> `0 Warning(s), 0 Error(s)`.
3. `dotnet test --no-build --filter "TestCategory=Unit" --verbosity normal` -> all unit tests pass (including `Review2ClientFixesUnitTests`, `ClientAndProtocolMajorUnitTests`, and `ClientTransportAndConfiguratorSplitUnitTests`).
