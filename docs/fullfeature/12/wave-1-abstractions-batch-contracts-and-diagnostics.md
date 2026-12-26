# Wave 1 — Abstractions Batch Contracts, Guards & Diagnostics

## Goal

Add all Feature #12 public contracts and diagnostics primitives to `ServiceBroker.Net.Abstractions` — `BatchCompletionMode`, `BatchOptions`, concrete `Batch<TMessage>`, formatter/registry guards rejecting `Batch<T>` as a wire contract and rejecting nested `Batch<Batch<T>>`, and OpenTelemetry batch span links + histograms — with zero edits to `Client` or `Service` so Wave 1 builds and packs cleanly in isolation.

---

## 1. New Files in `ServiceBroker.Net.Abstractions` (3)

1. **`src/ServiceBroker.Net.Abstractions/Messaging/BatchCompletionMode.cs`**
   ```csharp
   namespace ServiceBroker.Net.Messaging;

   /// <summary>
   /// Indicates why a <see cref="Batch{TMessage}"/> was flushed for consumer execution.
   /// </summary>
   public enum BatchCompletionMode
   {
       /// <summary>The batch reached <see cref="BatchOptions.MessageLimit"/>.</summary>
       MessageLimit = 0,

       /// <summary>The batch collection window <see cref="BatchOptions.TimeLimit"/> elapsed.</summary>
       TimeLimit = 1,

       /// <summary>The host or broker stream initiated graceful shutdown or draining.</summary>
       Shutdown = 2,
   }
   ```

2. **`src/ServiceBroker.Net.Abstractions/Messaging/BatchOptions.cs`**
   ```csharp
   namespace ServiceBroker.Net.Messaging;

   /// <summary>
   /// Configures client-side batch collection thresholds and concurrency for <c>IConsumer&lt;Batch&lt;TMessage&gt;&gt;</c>.
   /// </summary>
   public sealed class BatchOptions
   {
       /// <summary>Maximum number of messages collected into a single batch invocation. Defaults to <c>100</c>.</summary>
       public int MessageLimit { get; set; } = 100;

       /// <summary>Maximum duration to wait after the first buffered message before flushing a partial batch. Defaults to 1 second.</summary>
       public TimeSpan TimeLimit { get; set; } = TimeSpan.FromSeconds(1);

       /// <summary>Maximum number of concurrent <c>IConsumer&lt;Batch&lt;TMessage&gt;&gt;</c> invocations. Defaults to <c>1</c>.</summary>
       public int ConcurrencyLimit { get; set; } = 1;

       /// <summary>Creates a shallow copy of this options instance.</summary>
       public BatchOptions Clone() => new()
       {
           MessageLimit = MessageLimit,
           TimeLimit = TimeLimit,
           ConcurrencyLimit = ConcurrencyLimit,
       };
   }
   ```

3. **`src/ServiceBroker.Net.Abstractions/Messaging/BatchOfT.cs`**
   - `public sealed class Batch<TMessage> : IReadOnlyList<ConsumeContext<TMessage>> where TMessage : class`
   - Constructor validates non-null, non-empty `items`, defensively copies to an immutable array (`[.. items]`), and exposes `FirstMessageReceived`, `LastMessageReceived`, `Mode`, `Count`, `this[int index]`, `GetEnumerator()`, and `IEnumerable.GetEnumerator()`.
   - Add a concise, trademark-free `[SuppressMessage("Naming", "CA1710:Identifiers should have correct suffix", Justification = "...")]` only if `CA1710` fires under `TreatWarningsAsErrors=true`.

---

## 2. Modified Files in `ServiceBroker.Net.Abstractions` (4)

1. **`src/ServiceBroker.Net.Abstractions/Protocol/DefaultMessageTypeNameFormatter.cs`**
   - Add `public static bool IsClosedGenericBatchType(Type type)` checking `type.IsGenericType && type.GetGenericTypeDefinition() == typeof(Batch<>)`.
   - In `FormatMessageType(Type)`, reject `Batch<T>` (and nested `Batch<Batch<T>>`) with a clear `ServiceBrokerConfigurationException` explaining that `Batch<T>` is a client-side collection wrapper, not a wire message contract.
2. **`src/ServiceBroker.Net.Abstractions/Protocol/MessageTypeRegistry.cs`**
   - In `Register(Type)`, reject `Batch<T>` with `ServiceBrokerConfigurationException` using `DefaultMessageTypeNameFormatter.IsClosedGenericBatchType(type)`.
   - Ensure `Fault<T>` (Feature #09) and polymorphic interface types remain registerable as inner types of `IConsumer<Batch<...>>`.
3. **`src/ServiceBroker.Net.Abstractions/Diagnostics/ServiceBrokerDiagnostics.cs`**
   - Add `Tags.ServiceBrokerBatchCompletionMode = "servicebroker.batch.completion_mode";`.
   - Add `BatchCompletionModes` constants (`MessageLimit = "message_limit"`, `TimeLimit = "time_limit"`, `Shutdown = "shutdown"`).
   - Add `StartClientBatchConsumeActivity(string endpointName, string messageType, string completionMode, IReadOnlyList<MessageEnvelope> itemEnvelopes, long totalBodySizeBytes)` creating a `process {endpointName}` (`ActivityKind.Consumer`) span with up to `128` `ActivityLink`s parsed from each item's `traceparent`/`tracestate` headers (tagging each link with `messaging.message.id` when non-empty) and setting `messaging.batch.message_count`, `servicebroker.batch.completion_mode`, `messaging.message.body.size`, and `servicebroker.message_type`.
4. **`src/ServiceBroker.Net.Abstractions/Diagnostics/ServiceBrokerMetrics.cs`**
   - Add bounded-cardinality histograms:
     - `servicebroker.batch.size` (`Histogram<int>`, unit `"{message}"`)
     - `servicebroker.batch.process.duration` (`Histogram<double>`, unit `"ms"`)
   - Add `RecordBatchConsumed(string destinationName, string completionMode, string outcome, int batchSize, double durationMs)` tagging `messaging.destination.name`, `servicebroker.batch.completion_mode`, `servicebroker.outcome`, and `servicebroker.component = "client"`.

---

## 3. Unit Tests (1 New)

Create **`src/ServiceBroker.Net.Tests/Unit/BatchAbstractionsTests.cs`** covering:
- `Batch<TMessage>` construction, defensive copy immutability, ordering, indexer, enumeration, `FirstMessageReceived`/`LastMessageReceived`/`Mode`, and null/empty rejection.
- `BatchOptions` defaults (`100`, `1s`, `1`) and `Clone()` independence.
- `DefaultMessageTypeNameFormatter.IsClosedGenericBatchType` (closed `Batch<T>`, non-batch, `Fault<T>`).
- `DefaultMessageTypeNameFormatter.FormatMessageType` and `MessageTypeRegistry.Register` reject `Batch<T>` and `Batch<Batch<T>>` with `ServiceBrokerConfigurationException`.
- `ServiceBrokerDiagnostics.StartClientBatchConsumeActivity` attaches `ActivityLink`s (verifying the `128`-link cap) and sets batch tags.
- `ServiceBrokerMetrics.RecordBatchConsumed` emits both histograms with bounded tags (using `MeterListener`).

---

## 4. Verification Gate

1. Confirm `dotnet --version` starts with `10.`.
2. `dotnet format --verify-no-changes --no-restore`
3. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)` — subagents compile with `-m:1 -p:UseSharedCompilation=false --no-restore`).
4. `dotnet pack src/ServiceBroker.Net.Abstractions/ServiceBroker.Net.Abstractions.csproj --no-build -o artifacts/pack-wave1` (delete immediately after verification).
5. `dotnet test --no-build --blame-hang-timeout 30s --filter TestCategory=Unit`.
