# Wave 2 — Schema v6, Subscription Registry, Multicast Deduplication, Alternate Endpoints & T-SQL Bridge

- **Parent Plan:** [`README.md`](./README.md)
- **Executor:** `dotnet-implementer` (`Workspace: "inherit"`)
- **Primary Acceptance Criteria:** `AC-5`, `AC-6`, `AC-7`, `AC-8`, `AC-9`, `AC-10`

---

## 1. Goal

Upgrade `ServiceBroker.Net.Service` to Schema v6 (`[sb].[Subscriptions]` multi-binding schema + `[sb].[fn_MatchRoutingKey]` + `[sb].[sp_Publish]` full topic/header evaluation), implement binding-aware subscription caching and deduplicated multicast fan-out, wire global and per-message-type `AlternateEndpoint` fallback routing with loop protection, and update all server-side publish/register/request paths.

---

## 2. Files to Create / Modify (`src/ServiceBroker.Net.Service/`)

Respect layered namespace DAG (`Infrastructure -> Configuration -> {Security, Topology, Transport} -> Persistence -> Broker -> {Grpc, Health, Management, WebUi} -> Root`) and `RCS1060` (1 type per file).

### 2.1 Configuration & Infrastructure
1. **Modify `src/ServiceBroker.Net.Service/Infrastructure/ServiceBrokerLogEventIds.cs`:**
   - Add `PublishRoutedToAlternate = 1014` and `AlternateRoutingLoopPrevented = 1015`.
2. **Create `src/ServiceBroker.Net.Service/Configuration/AlternateEndpointValidator.cs`:**
   - Validates `SqlServerTransportOptions.AlternateEndpoint` and `AlternateEndpointsByMessageType`:
     - Non-null values must pass `SqlIdentifierValidator.ValidateEndpointName(...)` and MUST NOT start with `"tmp-"` (temporary endpoints cannot be durable alternate sinks).
     - Keys in `AlternateEndpointsByMessageType` must pass `DefaultMessageTypeNameFormatter.ValidateUrn(key, requireCanonicalMessageFormat: false)`.
3. **Modify `src/ServiceBroker.Net.Service/Configuration/SqlServerTransportOptions.cs`:**
   - Add `public string? AlternateEndpoint { get; set; }`.
   - Add `public IDictionary<string, string> AlternateEndpointsByMessageType { get; } = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);`.
   - In `ToTopologyOptions(...)`: auto-include `AlternateEndpoint` and all distinct non-empty values from `AlternateEndpointsByMessageType` as `EndpointTopologyDefinition` entries if not already present in `seen` (so `AutoCreate`, `ValidateOnly`, and `TopologyScriptGenerator` always cover them).
4. **Modify `src/ServiceBroker.Net.Service/Configuration/SqlServerTransportOptionsValidator.cs`:**
   - Invoke `AlternateEndpointValidator.ValidateTransportOptions(options)` and fail startup on invalid slugs, `tmp-*` targets, or invalid URN keys.

### 2.2 Topology & T-SQL Bridge (Schema v5 -> v6)
5. **Modify `src/ServiceBroker.Net.Service/Topology/ITopologyModel.cs` & `TopologyModel.cs`:**
   - Bump `CurrentSchemaVersion = 6`, `LibraryVersion = "2.5.0"`, `CurrentSchemaDescription = "ServiceBroker.NET v2.5 topology with topic wildcard and header routing"`.
   - Add `public const string MatchRoutingKeyFunctionName = "fn_MatchRoutingKey";`.
   - Add `IReadOnlyList<string> ScalarFunctions { get; }` (returns `[MatchRoutingKeyFunctionName]`).
6. **Modify `src/ServiceBroker.Net.Service/Topology/TopologyScriptGenerator.cs`:**
   - Update `BuildSubscriptionsTableSql(schemaName)` to:
     - Create `[sb].[Subscriptions]` with `[BindingKey] NVARCHAR(64) NOT NULL DEFAULT (N'')`, `[RoutingKeyPattern] NVARCHAR(256) NULL`, `[HeaderFiltersJson] NVARCHAR(MAX) NULL`, `[MatchAllHeaders] BIT NOT NULL DEFAULT (1)`, and `PK ([MessageType], [SubscriberService], [BindingKey])` when table does not exist.
     - Emit an idempotent `ELSE` / column-check upgrade block that adds missing columns (`BindingKey`, `RoutingKeyPattern`, `HeaderFiltersJson`, `MatchAllHeaders`) and upgrades the PK from 2 columns to 3 columns (`[MessageType], [SubscriberService], [BindingKey]`) when `BindingKey` is not yet in `PK_{schema}_Subscriptions` (preserving all existing v5 rows with `BindingKey = N''`).
   - Emit `TSqlBridgeProcedureScriptBuilder.BuildMatchRoutingKeyFunctionSql(model)` as its own `GO`-delimited batch (`RequiresOwnBatch: true`) BEFORE `sp_Send` and `sp_Publish`.
   - Keep `GenerateSqlProducerGrantScript` strictly `EXECUTE`-only on `sp_Send` and `sp_Publish` (zero extra grants needed!).
7. **Modify `src/ServiceBroker.Net.Service/Topology/TSqlBridgeProcedureScriptBuilder.cs`:**
   - Add `BuildMatchRoutingKeyFunctionSql(ITopologyModel model)`:
     - `CREATE OR ALTER FUNCTION [{schema}].[fn_MatchRoutingKey](@Pattern NVARCHAR(256), @RoutingKey NVARCHAR(256)) RETURNS BIT WITH SCHEMABINDING AS BEGIN ... END;`
     - Exact two-pointer iterative AMQP `*`/`#` dot-segment matcher (`Latin1_General_100_BIN2`, max 64 segments, `#` matches NULL/empty routing key, zero recursion, zero dynamic SQL).
   - In `BuildCommonTSqlValidationSql`: add `THROW 51012` validating `@RoutingKey` when non-null/non-empty (max 255 chars, no whitespace/trailing spaces, only `[a-zA-Z0-9_.-]`, no leading/trailing/double dots, max 64 segments).
     - **SQL Server `LIKE` Leading-Hyphen Rule:** For `THROW 51012` `@RoutingKey` character validation under `Latin1_General_100_BIN2`, place the hyphen **first** inside the negated character class (`LIKE N'%[^-a-zA-Z0-9_.]%'`, NEVER trailing `[^a-zA-Z0-9_.-]`), and check `DATALENGTH(@RoutingKey) <> LEN(@RoutingKey) * 2`, leading/trailing `.`, `CHARINDEX(N'..', @RoutingKey) > 0`, and `LEN(@RoutingKey) - LEN(REPLACE(@RoutingKey, N'.', N'')) + 1 > 64`.
   - In `BuildEnvelopeBuildAndUtf8EncodeSql`: normalize `@normalizedRoutingKey = NULLIF(@RoutingKey, N'')` and include `'routingKey': @normalizedRoutingKey` in `JSON_OBJECT(... ABSENT ON NULL)` alongside `sb-routing-key` in `@mergedHeadersJson`.
   - In `BuildPublishStoredProcedureSql`: filter `[sb].[Subscriptions]` using `([RoutingKeyPattern] IS NULL OR [{schema}].[fn_MatchRoutingKey]([RoutingKeyPattern], @normalizedRoutingKey) = 1)` AND `([HeaderFiltersJson] IS NULL OR (([MatchAllHeaders] = 1 AND NOT EXISTS (...)) OR ([MatchAllHeaders] = 0 AND EXISTS (...))))` against `@mergedHeadersJson`, selecting `DISTINCT [SubscriberService] ORDER BY [SubscriberService] ASC`.
     - **Case-Sensitive Header Value Matching in `sp_Publish`:** When evaluating `HeaderFiltersJson` via `OPENJSON` against `@mergedHeadersJson` on default `SQL_Latin1_General_CP1_CI_AS` databases, compare header keys case-insensitively (`LOWER(f.[key]) = LOWER(m.[key])`) and header values **case-sensitively** using `f.[value] COLLATE Latin1_General_100_BIN2 = m.[value] COLLATE Latin1_General_100_BIN2` so T-SQL `sp_Publish` matches C# `SubscriptionRouteMatcher` (`StringComparison.Ordinal`) identically.
8. **Modify `src/ServiceBroker.Net.Service/Topology/TopologyProvisioner.cs`:**
   - Add read-only `ValidateOnly` checks for:
     - Required columns on `[sb].[Subscriptions]`: `BindingKey`, `RoutingKeyPattern`, `HeaderFiltersJson`, `MatchAllHeaders` (`COLUMN:[sb].[Subscriptions].[...]`).
     - `PK_{schema}_Subscriptions` containing `BindingKey` (`PRIMARY KEY:[sb].[Subscriptions].(BindingKey)`).
     - Scalar function `[sb].[fn_MatchRoutingKey]` via `sys.objects` (`type = 'FN'`, `FUNCTION:[sb].[fn_MatchRoutingKey]`).

### 2.3 Persistence (`ISubscriptionStore` & `SqlSubscriptionStore`)
9. **Create `src/ServiceBroker.Net.Service/Persistence/SubscriptionIndexEntry.cs`:**
   - `public sealed record SubscriptionIndexEntry(string MessageType, string SubscriberService, string BindingKey, string? RoutingKeyPattern, IReadOnlyDictionary<string, string>? HeaderFilters, HeaderMatchMode HeaderMatchMode);`
10. **Modify `src/ServiceBroker.Net.Service/Persistence/ISubscriptionStore.cs` & `SqlSubscriptionStore.cs`:**
    - Add `UpsertSubscriptionBindingsAsync(string schemaName, string endpointName, string subscriberService, IReadOnlyList<SubscriptionBinding> bindings, DateTime nowUtc, CancellationToken ct)` (keeping/delegating `UpsertSubscriptionsAsync` for unfiltered URNs):
      - Inside one transaction: for each distinct `MessageType` in `bindings`, upsert every declared `BindingKey` (`UPDLOCK, HOLDLOCK` on `(MessageType, SubscriberService, BindingKey)`, serializing `HeaderFilters` as canonical JSON or `NULL`), and delete stale rows for the same `(MessageType, SubscriberService)` whose `BindingKey` is not in the declared set!
    - Update `ListSubscriptionsAsync` to read `[BindingKey]`, `[RoutingKeyPattern]`, `[HeaderFiltersJson]`, `[MatchAllHeaders]` (deserializing `HeaderFiltersJson` into a case-insensitive dictionary) ordered by `([MessageType], [EndpointName], [SubscriberService], [BindingKey])`.
    - Update `DeleteSubscriptionAsync` to accept optional `string? bindingKey = null` (filtering `AND [BindingKey] = @bindingKey` when non-null; deleting all bindings for `(MessageType, SubscriberService)` when `null`).
    - Update `LoadSubscriptionIndexAsync` to return `IReadOnlyList<SubscriptionIndexEntry>` reading all routing metadata columns.

### 2.4 Broker (`SubscriptionRegistry`, `MulticastPublishEndpoint`, `BrokerEngine`, `RequestReplyCoordinator`, `RecurringScheduleService`)
11. **Create `src/ServiceBroker.Net.Service/Broker/PublishDispatchResult.cs`:**
    - `public readonly record struct PublishDispatchResult(int SubscriberCount, bool RoutedToAlternate, string? AlternateEndpoint = null);`
12. **Modify `src/ServiceBroker.Net.Service/Broker/ISubscriptionRegistry.cs` & `SubscriptionRegistry.cs`:**
    - Add `UpsertSubscriptionBindingsAsync(string schemaName, string subscriberServiceUri, string endpointName, IReadOnlyList<SubscriptionBinding> bindings, CancellationToken ct)` (with `UpsertSubscriptionsAsync` delegating as unfiltered bindings).
    - Add `ResolveSubscriberServicesAsync(string schemaName, IReadOnlyList<string> messageTypes, string? routingKey, IReadOnlyDictionary<string, string>? headers, CancellationToken ct)` (with existing 3-arg overload delegating with `(null, null)`).
    - Add `HasFilteredSubscriptionsAsync(string schemaName, IReadOnlyList<string> messageTypes, CancellationToken ct)` (or evaluate lazily via `Func<(string? RoutingKey, IReadOnlyDictionary<string, string>? Headers)>` resolver so unfiltered fast path performs **zero** envelope deserialization!).
    - Update `DeleteSubscriptionAsync(..., string? bindingKey = null, ...)`.
    - Cache `CachedSnapshot` mapping `MessageType -> CompiledMessageTypeBindings(bool HasFilteredBindings, IReadOnlyList<CompiledSubscriberBinding> Bindings)` where each `CompiledSubscriberBinding` holds `(SubscriberService, SubscriptionBinding)` with pre-split pattern segments. Deduplicate matched `SubscriberService`s case-insensitively and sort canonically.
13. **Modify `src/ServiceBroker.Net.Service/Broker/MulticastPublishEndpoint.cs`:**
    - Inject `IMessageSerializer` (so it can parse `envelopeUtf8Bytes` lazily when filters exist OR when `AlternateEndpoint` triggers).
    - Add `PublishWithResultOnTransactionAsync(ITopologyModel model, IBrokerTransactionContext transaction, IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, string? routingKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken ct = default)` returning `Task<PublishDispatchResult>` (keep existing `PublishOnTransactionAsync` delegating and returning `result.SubscriberCount`).
    - Resolve effective routing key + headers lazily only when `HasFilteredBindings` is true.
    - When `subscribers.Count == 0`:
      - Resolve `alternateEndpoint = ResolveAlternateEndpoint(messageTypes)` (check `AlternateEndpointsByMessageType` in `messageTypes` order, then global `AlternateEndpoint`).
      - If `alternateEndpoint` is non-null:
        - Deserialize `envelope = parsedEnvelope ?? _serializer.DeserializeEnvelope(envelopeUtf8Bytes)`.
        - **Loop guard:** if `envelope.Headers.ContainsKey(ServiceBrokerHeaders.AlternateReason)`: log `EventId 1015`, record `RecordPublishUnsubscribed`, return `new PublishDispatchResult(0, false)`.
        - Clone envelope adding `sb-alternate-reason = "no-matching-subscribers"`, `sb-alternate-endpoint = alternateEndpoint`, preserving `RoutingKey` and `sb-routing-key`, setting `DestinationService = TopologyModel.FormatEndpointServiceUri(model.ServicePrefix, alternateEndpoint)`, serialize via `_serializer.SerializeEnvelope(...)`, validate `MaxMessageSizeBytes`, send on active `transaction` via `_dialogPool.SendWithRecoveryAsync(...)`, record `ServiceBrokerMetrics.RecordPublishAlternateRouted(alternateEndpoint, primaryType)`, log `EventId 1014`, and return `new PublishDispatchResult(0, RoutedToAlternate: true, AlternateEndpoint: alternateEndpoint)`.
      - Else: existing `FR-025` unsubscribed publish log + metric + return `new PublishDispatchResult(0, false)`.
14. **Modify `src/ServiceBroker.Net.Service/Broker/IBrokerMessageDispatcher.cs` & `BrokerEngine.cs`:**
    - Add optional `string? routingKey = null` / `PublishWithResultAsync` overload returning `PublishDispatchResult` (preserving existing method signatures with trailing defaults so all existing callers/tests compile cleanly), threading `routingKey` through `PublishBatchAsync` and `PublishOnTransactionAsync`.
15. **Modify `src/ServiceBroker.Net.Service/Broker/DownstreamPublishItem.cs`, `MessageSettlementProcessor.cs`, `RequestReplyCoordinator.cs`, `RecurringEnvelopeBuilder.cs`, `RecurringScheduleService.cs`:**
    - Thread optional `RoutingKey` on `DownstreamPublishItem` (trailing default `null`) -> `PublishOnTransactionAsync`.
    - In `RequestReplyCoordinator.ResolveRequestTargetServiceUriAsync`: pass `SubscriptionRouteMatcher.ResolveEffectiveRoutingKey(null, incomingEnvelope)` and `incomingEnvelope.Headers` to `_subscriptionRegistry.ResolveSubscriberServicesAsync`.
    - In `RecurringEnvelopeBuilder.Build`: preserve template's `RoutingKey` and `sb-routing-key` header on every fired instance.

### 2.5 gRPC Layer (`src/ServiceBroker.Net.Service/Grpc/`)
16. **Modify `src/ServiceBroker.Net.Service/Grpc/BrokerGrpcService.cs`:**
    - In `RegisterEndpoint`: if `request.SubscriptionBindings.Count > 0`, map each `SubscriptionBindingProto` (mapping `UNSPECIFIED`/`ALL` -> `HeaderMatchMode.All`, `ANY` -> `HeaderMatchMode.Any`) to `SubscriptionBinding.Create(...)` and call `_subscriptionRegistry.UpsertSubscriptionBindingsAsync(...)`; else fall back to `request.SubscribedMessageTypes` (mixed-version compatibility).
    - In `Publish`: resolve `effectiveRoutingKey = SubscriptionRouteMatcher.ResolveEffectiveRoutingKey(request.Message.RoutingKey, envelope)`, validate if present, tag `activity?.SetTag(ServiceBrokerDiagnostics.Tags.ServiceBrokerRoutingKey, effectiveRoutingKey)`, call `PublishWithResultAsync`, tag `ServiceBrokerAlternateEndpoint` if `result.RoutedToAlternate`, and return `new PublishResponse { MessageId = ..., SubscriberCount = result.SubscriberCount, RoutedToAlternate = result.RoutedToAlternate }`.
    - In `PublishBatch`: thread `msg.RoutingKey` per item.
17. **Modify `src/ServiceBroker.Net.Service/Grpc/GrpcConsumeStreamSession.cs`:**
    - Map `p.RoutingKey` onto `DownstreamPublishItem`.
18. **Modify `src/ServiceBroker.Net.Service/Grpc/BrokerAuthorizationInterceptor.cs`:**
    - In `AuthorizeRequestRpcAsync`: pass `SubscriptionRouteMatcher.ResolveEffectiveRoutingKey(null, envelope)` and `envelope.Headers` to `ResolveSubscriberServicesAsync`.

---

## 3. Unit Tests (Wave 2)

1. **Update hardcoded Schema v5 assertions** in `TopologyModelAndScriptGeneratorTests.cs`, `TemporaryEndpointServiceUnitTests.cs`, and `TSqlTopologyScriptTests.cs` (`CurrentSchemaVersion == 6`, `fn_MatchRoutingKey`, v6 `[sb].[Subscriptions]` columns & PK, `THROW 51012`, `'routingKey'`).
2. **Create `src/ServiceBroker.Net.Tests/Unit/AlternateEndpointValidatorTests.cs`:**
   - Valid global + per-URN alternates, invalid slug rejection, `tmp-*` rejection, invalid URN key rejection, `ToTopologyOptions` auto-inclusion without duplicates.
3. **Create `src/ServiceBroker.Net.Tests/Unit/SubscriptionRegistryRoutingTests.cs`:**
   - Multiple bindings per `(SubscriberService, MessageType)`, overlapping pattern deduplication (endpoint matches 2 bindings -> returns 1 URI), polymorphic URN + topic + header matching, unfiltered fast path, stale binding replacement on re-register.
4. **Create `src/ServiceBroker.Net.Tests/Unit/MulticastAlternateRoutingTests.cs`:**
   - Global `AlternateEndpoint` fallback, per-URN override precedence over global, `sb-alternate-reason` + `sb-alternate-endpoint` + preserved `RoutingKey`, loop prevention when `sb-alternate-reason` already present, `PublishDispatchResult(0, RoutedToAlternate: true)`.

---

## 4. Verification Gate (Wave 2)
```powershell
dotnet format ServiceBroker.Net.slnx --verify-no-changes
dotnet build ServiceBroker.Net.slnx --configuration Release
dotnet test src/ServiceBroker.Net.Tests --configuration Release --no-build --filter TestCategory=Unit
```
