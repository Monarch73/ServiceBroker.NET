# Wave 1 — Public Contracts, Protobuf & Linear-Time Route Matcher

- **Parent Plan:** [`README.md`](./README.md)
- **Executor:** `dotnet-implementer` (`Workspace: "inherit"`)
- **Primary Acceptance Criteria:** `AC-1`, `AC-2`, `AC-3`, `AC-4`

---

## 1. Goal

Deliver all strictly additive public routing contracts, headers, telemetry, Management DTOs, the C# 14 `ConsumeContext.RoutingKey` extension property, the zero-allocation ReDoS-proof `SubscriptionRouteMatcher`, and the additive `broker.proto` wire fields — verified by exhaustive unit and performance tests.

---

## 2. Files to Create / Modify

### 2.1 `ServiceBroker.Net.Abstractions` (1 top-level type per file, file-scoped namespace matching folder, zero new packages)

**New files:**
1. **`src/ServiceBroker.Net.Abstractions/Protocol/HeaderMatchMode.cs`** (`namespace ServiceBroker.Net.Protocol;`):
   - `public enum HeaderMatchMode { All = 0, Any = 1 }`
2. **`src/ServiceBroker.Net.Abstractions/Protocol/RoutingKeyValidator.cs`** (`namespace ServiceBroker.Net.Protocol;`):
   - Constants: `MaxRoutingKeyLength = 255`, `MaxRoutingKeySegments = 64`, `MaxHeaderFilterCount = 32`, `MaxHeaderFilterKeyLength = 256`, `MaxHeaderFilterValueLength = 4_096`.
   - `ValidateOptionalRoutingKey(string? routingKey)`: returns `null` when `routingKey is null` or `routingKey.Length == 0`; otherwise calls `ValidateRoutingKey`.
   - `ValidateRoutingKey(string routingKey)`: rejects whitespace, leading/trailing/empty segments, length > 255, segments > 64, `*`, `#`, or any character outside `[a-zA-Z0-9_\-.]` with `ServiceBrokerConfigurationException`.
   - `ValidateAndNormalizePattern(string pattern)`: rejects null/empty/whitespace, length > 255, segments > 64, empty segments, partial-segment wildcards (`ord*`, `a#b`), or characters outside `[a-zA-Z0-9_\-]` on literal segments; collapses consecutive `#` segments (`orders.#.#` -> `orders.#`).
   - `ValidateAndNormalizeHeaderFilters(IEnumerable<KeyValuePair<string, string>>? headerFilters)`: returns `null` if null or empty; rejects > 32 entries, blank keys, key > 256 chars, null values, value > 4096 chars, duplicate case-insensitive keys with conflicting values; allows read-only matching on `sb-*` system headers; returns read-only `Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)`.
3. **`src/ServiceBroker.Net.Abstractions/Protocol/SubscriptionBindingKey.cs`** (`namespace ServiceBroker.Net.Protocol;`):
   - `public const string Unfiltered = "";`
   - `public const int MaxLength = 64;`
   - `public static string Compute(string? normalizedRoutingKeyPattern, IReadOnlyDictionary<string, string>? normalizedHeaderFilters, HeaderMatchMode headerMatchMode = HeaderMatchMode.All)`:
     - Returns `""` when `normalizedRoutingKeyPattern is null` AND `normalizedHeaderFilters is null or { Count: 0 }`.
     - Otherwise computes deterministic lowercase hex `SHA256` over length-prefixed UTF-8 canonical representation: `pattern`, `matchMode` (`all`/`any`), and header filters sorted by `key.ToLowerInvariant()` (`StringComparer.Ordinal`).
4. **`src/ServiceBroker.Net.Abstractions/Protocol/SubscriptionBinding.cs`** (`namespace ServiceBroker.Net.Protocol;`):
   - Immutable `public sealed record SubscriptionBinding` holding `MessageTypeUrn`, `BindingKey`, `RoutingKeyPattern`, `HeaderFilters`, `HeaderMatchMode`, `IsFiltered`, plus internal `string[] PatternSegments` pre-split once at construction for zero-alloc matching.
   - Factory methods: `CreateUnfiltered(string messageTypeUrn)` and `Create(string messageTypeUrn, string? routingKeyPattern = null, IEnumerable<KeyValuePair<string, string>>? headerFilters = null, HeaderMatchMode headerMatchMode = HeaderMatchMode.All)`.
5. **`src/ServiceBroker.Net.Abstractions/Protocol/SubscriptionRouteMatcher.cs`** (`namespace ServiceBroker.Net.Protocol;`):
   - `IsTopicMatch(string? normalizedPattern, string? routingKey)` and internal fast-path `IsTopicMatch(ReadOnlySpan<string> patternSegments, string? routingKey)`:
     - `normalizedPattern is null` -> `true`.
     - Empty/null `routingKey` -> `true` iff all pattern segments are `"#"` (after normalization, single segment `"#"`).
     - Stack-alloc `Span<Range> keyRanges = stackalloc Range[RoutingKeyValidator.MaxRoutingKeySegments + 1];` + `routingKey.AsSpan().Split(keyRanges, '.')`; if `keyCount > MaxRoutingKeySegments` -> `false`.
     - Iterative two-pointer matcher (`p`, `k`, `hashP = -1`, `hashK = -1`): exact `Ordinal` segment comparison, `"*"` consumes 1 segment, `"#"` updates `(hashP = p++, hashK = k)`, mismatch backtracks to `p = hashP + 1, k = ++hashK`, trailing `"#"` consumption after loop.
   - `IsHeaderMatch(IReadOnlyDictionary<string, string>? filters, HeaderMatchMode matchMode, IReadOnlyDictionary<string, string>? headers)`:
     - `filters is null or { Count: 0 }` -> `true`; `headers is null or { Count: 0 }` -> `false`.
     - `All`: every `(k, v)` exists in `headers` (case-insensitive lookup; handle non-CI dictionaries safely if passed) with `string.Equals(actual, v, StringComparison.Ordinal)`.
     - `Any`: at least one `(k, v)` matches.
   - `IsMatch(SubscriptionBinding binding, string? routingKey, IReadOnlyDictionary<string, string>? headers)`: `IsTopicMatch` AND `IsHeaderMatch`.
   - `ResolveEffectiveRoutingKey(string? explicitRoutingKey, MessageEnvelope? envelope)`: returns first non-empty of `explicitRoutingKey`, `envelope?.RoutingKey`, `envelope?.Headers["sb-routing-key"]`.
6. **`src/ServiceBroker.Net.Abstractions/Messaging/ConsumeContextRoutingExtensions.cs`** (`namespace ServiceBroker.Net.Messaging;`):
   - C# 14 `extension(ConsumeContext context)` exposing `public string? RoutingKey => ...`.

**Modified files:**
7. **`src/ServiceBroker.Net.Abstractions/Protocol/SendContext.cs`:** Add `public string? RoutingKey { get; set; }`.
8. **`src/ServiceBroker.Net.Abstractions/Protocol/MessageEnvelope.cs`:** Add `public string? RoutingKey { get; init; }`.
9. **`src/ServiceBroker.Net.Abstractions/Protocol/SystemTextJsonMessageSerializer.cs`:**
   - In `CreateEnvelope`: validate `context.RoutingKey` via `RoutingKeyValidator.ValidateOptionalRoutingKey`, set `envelope.RoutingKey = routingKey`, and set `headers[ServiceBrokerHeaders.RoutingKey] = routingKey` when present.
   - In `ValidateEnvelope`: if `envelope.RoutingKey` is non-null/non-empty, validate it via `RoutingKeyValidator.ValidateRoutingKey` (wrapping `ServiceBrokerConfigurationException` into `MessageSerializationException`).
10. **`src/ServiceBroker.Net.Abstractions/Protocol/ServiceBrokerHeaders.cs`:**
    - Add `AlternateReason = "sb-alternate-reason"`, `AlternateEndpoint = "sb-alternate-endpoint"`, and nested `public static class AlternateReasons { public const string NoMatchingSubscribers = "no-matching-subscribers"; }`.
11. **`src/ServiceBroker.Net.Abstractions/Messaging/RecurringScheduleOptions.cs`:** Add `public string? RoutingKey { get; set; }`.
12. **`src/ServiceBroker.Net.Abstractions/Diagnostics/ServiceBrokerDiagnostics.cs`:**
    - Add `Tags.ServiceBrokerRoutingKey = "servicebroker.routing_key"` and `Tags.ServiceBrokerAlternateEndpoint = "servicebroker.alternate_endpoint"`.
13. **`src/ServiceBroker.Net.Abstractions/Diagnostics/ServiceBrokerMetrics.cs`:**
    - Add counter `servicebroker.publish.alternate_routed` (`unit: "{message}"`) and `RecordPublishAlternateRouted(string alternateEndpoint, string messageType)` (bounded tags only; total metrics `55 -> 56`).
14. **`src/ServiceBroker.Net.Abstractions/Management/SubscriptionDto.cs`:** Append trailing defaulted `string BindingKey = ""`, `string? RoutingKeyPattern = null`, `IReadOnlyDictionary<string, string>? HeaderFilters = null`, `bool MatchAllHeaders = true`.
15. **`src/ServiceBroker.Net.Abstractions/Management/DeleteSubscriptionRequest.cs`:** Append trailing defaulted `string? BindingKey = null`.
16. **`src/ServiceBroker.Net.Abstractions/Management/PipelineOverviewDto.cs`:** Append trailing defaulted `string? AlternateEndpoint = null`.
17. **`src/ServiceBroker.Net.Abstractions/Management/CreateManualRecurringScheduleRequest.cs`, `UpdateManualRecurringScheduleRequest.cs`, `RecurringScheduleDto.cs`:** Append trailing defaulted `string? RoutingKey = null`.

### 2.2 Protobuf (`protos/servicebroker/v1/broker.proto`)
- Add `string routing_key = 5;` on `OutgoingMessage`.
- Add `enum HeaderMatchModeProto` (`UNSPECIFIED = 0`, `ALL = 1`, `ANY = 2`) and `message SubscriptionBindingProto`.
- Add `repeated SubscriptionBindingProto subscription_bindings = 13;` on `RegisterEndpointRequest`.
- Add `bool routed_to_alternate = 3;` on `PublishResponse`.

---

## 3. Unit Tests (Wave 1)

1. **Create `src/ServiceBroker.Net.Tests/Unit/RoutingKeyValidatorTests.cs`:**
   - Valid keys (`orders`, `orders.eu.created`, `a_1.B-2.c`, 255-char / 64-segment boundary) and invalid keys (whitespace, `orders.*`, `orders.#`, `orders..created`, `.orders`, `orders.`, 256 chars, 65 segments, control chars).
   - Valid patterns (`*`, `#`, `orders.eu.*`, `orders.#`, `#.audit`, `*.eu.#`, consecutive `#` normalization `orders.#.#` -> `orders.#`) and invalid patterns (`ord*`, `a#b`, `a..b`, whitespace, 65 segments).
   - Header filter validation (> 32 entries rejected, blank key, > 256 key, > 4096 value, null value, conflicting case-insensitive keys, `sb-source` explicitly permitted).
   - `SubscriptionBindingKey` determinism (order-independent header dictionary, case-insensitive header keys, `""` for unfiltered, distinct hashes for `All` vs `Any` and distinct patterns).
2. **Create `src/ServiceBroker.Net.Tests/Unit/SubscriptionRouteMatcherTests.cs`:**
   - Exhaustive AMQP `*` and `#` matrix: exact match, single `*`, multiple `*`, leading/middle/trailing `#`, `#` matching 0/1/many segments, `#` matching null/empty routing key, `*` NOT matching empty routing key, case sensitivity (`orders.EU` != `orders.eu`), overlapping `#.a.b` vs `a.a.b`.
   - Header matching matrix: `All` vs `Any`, missing header, empty string value match, case-insensitive key lookup, case-sensitive value check, `sb-source = tsql` matching, null/empty message headers.
   - Combined topic + header binding (logical AND).
   - ReDoS adversarial patterns (`#.#...` / `#.a.#.a.#.a...` with 64 segments) + 1,000-binding matching throughput sanity assertion (< 50 ms for 1,000 bindings x 100 publishes).
   - `SystemTextJsonMessageSerializer` `RoutingKey` round-trip (JSON `"routingKey"` + `"sb-routing-key"` header + backward-compatible deserialization of legacy envelope missing `"routingKey"`).

---

## 4. Verification Gate (Wave 1)
```powershell
dotnet --version
dotnet format ServiceBroker.Net.slnx --verify-no-changes
dotnet build ServiceBroker.Net.slnx --configuration Release
dotnet test src/ServiceBroker.Net.Tests --configuration Release --no-build --filter TestCategory=Unit
```
