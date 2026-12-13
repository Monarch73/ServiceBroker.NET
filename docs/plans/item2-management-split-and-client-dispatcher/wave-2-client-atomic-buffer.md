# Wave 2: `ServiceBroker.Net.Client` `AtomicOutgoingBuffer` & `BufferedSendEndpoint`

- **Execution Order:** Wave 2 of 4 (runs **sequentially after Wave 1**, before Wave 3).
- **Subagent:** 1× `dotnet-implementer` (`Workspace: "inherit"`).
- **Prerequisites:** Wave 1 must be green. Read [`README.md`](./README.md) and [`.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md).

---

## Goal & Package Validation Guarantee

Encapsulate the 4-parameter outgoing buffer clump (`bufferedSends`, `bufferedPublishes`, `responseSlot`, `bufferLock`) and `EnforceBufferedBatchLimit` inside `AtomicOutgoingBuffer`, fold `BufferedResponseSlot` into `AtomicOutgoingBuffer`, promote `BufferedSendEndpoint` to its own top-level file (`RCS1060`), and eliminate the duplicated `.Clear()` blocks.

All affected types are `internal` (or `private` nested); `<EnablePackageValidation>true</EnablePackageValidation>` passes with zero breaking public API changes.

---

## Part 1: New `Runtime/` Types & Cleanup

1. **Create `src/ServiceBroker.Net.Client/Runtime/AtomicOutgoingBuffer.cs`** (`internal sealed class AtomicOutgoingBuffer`)
   - Fields:
     - `private readonly Lock _lock = new();`
     - `private readonly int _maxBatchPayloadBytes;` (constructor validates via `ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBatchPayloadBytes)`)
     - `private List<OutgoingTransportMessage>? _sends;` *(lazy allocation—zero list/slot allocations when consumer emits no downstream messages)*
     - `private List<OutgoingTransportMessage>? _publishes;`
     - `private ReadOnlyMemory<byte>? _responseEnvelopeBytes;`
     - `private long _totalBufferedBytes;`
   - Methods:
     - `public void AddSend(OutgoingTransportMessage message)` — under `lock (_lock)`, checks `EnsureWithinLimit(message.EnvelopeJsonUtf8.Length)`, appends to `_sends`, updates `_totalBufferedBytes`.
     - `public void AddPublish(OutgoingTransportMessage message)` — under `lock (_lock)`, checks `EnsureWithinLimit(message.EnvelopeJsonUtf8.Length)`, appends to `_publishes`, updates `_totalBufferedBytes`.
     - `public void EnsureCanRespond()` — under `lock (_lock)`, throws `InvalidOperationException("RespondAsync has already been called for this request delivery.")` if `_responseEnvelopeBytes.HasValue` (called *before* running send filters).
     - `public void SetResponse(ReadOnlyMemory<byte> envelopeBytes)` — under `lock (_lock)`:
       - **FIRST** checks `if (_responseEnvelopeBytes.HasValue)` -> throws `InvalidOperationException` (prevents concurrent double-reply race from misreporting `MessageTooLargeException`).
       - **THEN** calls `EnsureWithinLimit(envelopeBytes.Length)` (throws `MessageTooLargeException` without mutating state if exceeded).
       - Sets `_responseEnvelopeBytes = envelopeBytes` and `_totalBufferedBytes += envelopeBytes.Length`.
     - `public void Clear()` — under `lock (_lock)`, clears `_sends` and `_publishes`, resets `_responseEnvelopeBytes = null` and `_totalBufferedBytes = 0`.
     - `public DeliverySettlementRequest CreateAckSettlement(string deliveryId)` — under `lock (_lock)`, returns:
       - `new DeliverySettlementRequest(deliveryId, IsAck: true, DownstreamSends: _sends is { Count: > 0 } ? [.. _sends] : [], DownstreamPublishes: _publishes is { Count: > 0 } ? [.. _publishes] : [], ResponseEnvelopeBytes: _responseEnvelopeBytes)`
       - *(Non-null immutable arrays `[]` when empty; safe from post-ACK mutation.)*
     - Thread-safe inspection helpers for tests: `SnapshotSends()`, `SnapshotPublishes()`, `ResponseEnvelopeBytes`, `TotalBufferedBytes`.
   - `private void EnsureWithinLimit(int additionalBytes)` — uses `long projectedTotal = _totalBufferedBytes + additionalBytes;` and clamps `int` argument passed to `MessageTooLargeException` at `int.MaxValue`.

2. **Create `src/ServiceBroker.Net.Client/Runtime/BufferedSendEndpoint.cs`** (`internal sealed class BufferedSendEndpoint : ISendEndpoint`)
   - Promoted from nested `ClientConsumeContext<TMessage>.BufferedSendEndpoint` (`ClientConsumeContextOfT.cs:253-332`).
   - Shrinks constructor from 11 parameters to 8 (replacing the 4 buffer params with `AtomicOutgoingBuffer outgoingBuffer`).
   - Calls `outgoingBuffer.AddSend(...)`.

3. **Delete `src/ServiceBroker.Net.Client/Runtime/BufferedResponseSlot.cs`**.

4. **Update `src/ServiceBroker.Net.Client/Runtime/ClientConsumeContextOfT.cs`:**
   - Shrink constructor from 14 parameters to 11 (replacing `bufferedSends`, `bufferedPublishes`, `responseSlot`, `bufferLock` with `AtomicOutgoingBuffer outgoingBuffer`).
   - Delete `EnforceBufferedBatchLimit` and nested `BufferedSendEndpoint`.
   - Delegate `PublishInternalAsync` -> `_outgoingBuffer.AddPublish`, `RespondInternalAsync` -> `_outgoingBuffer.EnsureCanRespond()` + `_outgoingBuffer.SetResponse`, and `GetSendEndpointAsync` -> `new BufferedSendEndpoint(...)`.

5. **Minimally wire `AtomicOutgoingBuffer` in `src/ServiceBroker.Net.Client/Runtime/MessageDispatcher.cs`:**
   - Instantiate `var outgoingBuffer = new AtomicOutgoingBuffer(_config.Options.MaxBatchPayloadBytes);` per attempt, pass to `DispatchTypedDelegate` / `DispatchTypedAsync`, replace both `.Clear()` blocks (`L234-236, L242-244`) with `outgoingBuffer.Clear()`, and return `outgoingBuffer.CreateAckSettlement(delivery.DeliveryId)`.
   - *(Full `DispatchAsync` decomposition and `DeliveryFailureSettlementFactory` happen cleanly in Wave 3.)*

---

## Part 2: Update Affected Tests & Add `ClientDispatcherAndBufferUnitTests.cs` (Part 1)

1. **Update the 3 existing unit test files calling `new ClientConsumeContext<T>(...)` directly (5 calls):**
   - `Unit/ClientAndProtocolMajorUnitTests.cs` (`L301-330`)
   - `Unit/ClientDuplicationAndConstantsUnitTests.cs` (`L146-159, L334-380`)
   - `Unit/Review2ClientFixesUnitTests.cs` (`L450-520`)

2. **Create `src/ServiceBroker.Net.Tests/Unit/ClientDispatcherAndBufferUnitTests.cs` (`AtomicOutgoingBuffer` tests):**
   - Constructor guard (`<= 0` throws `ArgumentOutOfRangeException`).
   - Exact limit boundary (`total == maxBatchPayloadBytes` succeeds; `+1` byte throws `MessageTooLargeException` without mutating sends, publishes, response, or `TotalBufferedBytes`).
   - `Clear()` resets sends, publishes, `ResponseEnvelopeBytes`, and `TotalBufferedBytes`.
   - Double `SetResponse` throws `InvalidOperationException` even when combined bytes would exceed `maxBatchPayloadBytes`.
   - `CreateAckSettlement` returns non-null immutable snapshots isolated from subsequent `Clear()` / mutations.
   - Concurrent `AddSend` / `AddPublish` / `SetResponse` safety under `Task.WhenAll`.

---

## Verification Gate (End of Wave 2)

1. `dotnet format --verify-no-changes --no-restore`
2. `dotnet build --no-restore` (zero warnings, `<EnablePackageValidation>true</EnablePackageValidation>` passes)
3. `dotnet test --no-build --filter "TestCategory=Unit"` (all unit tests pass, including `ClientDispatcherAndBufferUnitTests`)
