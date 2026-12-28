# Feature 11 Specification & Execution Plan: Topic Wildcard Routing Keys, Header Routing & Alternate Endpoints

- **Status:** Implemented
- **Source Specification:** [`docs/fullfeature/11-routing-keys-topic-and-header-routing.md`](../11-routing-keys-topic-and-header-routing.md)
- **Roadmap Index:** [`docs/fullfeature/README.md`](../README.md)
- **Standards Baseline:** [`csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md)
- **Target Runtime:** `.NET 10` (`net10.0`) / `C# 14.0` (`global.json` pin `10.0.401`, `rollForward: "latestFeature"`, `allowPrerelease: false`)
- **Supported SQL Server Floor:** SQL Server 2022+ (`ProductMajorVersion >= 16`) and Azure SQL Managed Instance (`EngineEdition = 8`) with `COMPATIBILITY_LEVEL >= 160` (Schema bumps **v5 -> v6**, `LibraryVersion = "2.5.0"`).
- **Wire / NuGet Compatibility:** **Strictly additive on the wire** (`protos/servicebroker/v1/broker.proto` and `MessageEnvelope` v1.0 JSON; existing unfiltered subscriptions remain 100% compatible with `BindingKey = ""`). Public C# additions include trailing optional parameters on Management DTO positional records and new methods on `IReceiveEndpointConfigurator` (source-compatible for normal callers; binary compatibility is intentionally not preserved and `EnablePackageValidation` runs without a `<PackageValidationBaselineVersion>`). `ConsumeContext.RoutingKey` is exposed via a C# 14 `extension(ConsumeContext)` property.
- **Legal / Trademark Safety:** Strictly neutral AMQP-style topic-routing, header-routing, and alternate-endpoint terminology — zero third-party broker, messaging framework, or scheduler brand names anywhere in C#, T-SQL, XML docs, UI, or documentation.
- **Line Endings & Style:** UTF-8 without BOM, pure LF (`\n`, zero CRLF), single trailing LF, single file-scoped namespace matching folder (`IDE0130`/`IDE0161`), one top-level type per file (`RCS1060`), `PascalCase` `const`/`static readonly` fields at the top of each type, `TreatWarningsAsErrors=true`, `EnforceCodeStyleInBuild=true`, full XML docs on all `public` APIs.

---

## 1. Goal & Scope

Extend ServiceBroker.NET's native SQL Server Service Broker Pub/Sub engine with **AMQP-style dot-delimited topic wildcard routing (`*` / `#`)**, **header-based routing (`All` / `Any`)**, **combined topic + header subscription bindings**, **strict per-endpoint delivery deduplication**, and **broker-configured alternate fallback endpoints** for unroutable publishes — uniformly across gRPC clients, transactional consume-and-publish (`DeliveryAck`), scheduled/recurring publishes, transactional Outbox, Sagas, the native T-SQL `[sb].[sp_Publish]` bridge, `ITestHarness`, and the Management REST API / Monitoring WebUI.

### In Scope
- **Wave 1 — Public Contracts, Protobuf & Linear-Time Route Matcher (`Abstractions` + `protos`):**
  - Additive `SendContext.RoutingKey`, `MessageEnvelope.RoutingKey`, `RecurringScheduleOptions.RoutingKey`, C# 14 `extension(ConsumeContext)` `RoutingKey` property, `ServiceBrokerHeaders.AlternateReason` (`"sb-alternate-reason"`), `ServiceBrokerHeaders.AlternateEndpoint` (`"sb-alternate-endpoint"`), and `ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers`.
  - Pure, zero-dependency, single-source-of-truth routing types in `ServiceBroker.Net.Abstractions/Protocol/`: `HeaderMatchMode`, `RoutingKeyValidator`, `SubscriptionBindingKey`, `SubscriptionBinding`, and `SubscriptionRouteMatcher` (zero-allocation, linear-time, ReDoS-proof two-pointer segment matching + header evaluation).
  - Bounded observability additions: `ServiceBrokerDiagnostics.Tags.ServiceBrokerRoutingKey` & `ServiceBrokerAlternateEndpoint` (traces only), `ServiceBrokerMetrics.RecordPublishAlternateRouted` (`servicebroker.publish.alternate_routed`, raising total `servicebroker.*` metrics from `55` to `56`).
  - Additive Management DTO extensions: `SubscriptionDto` (`BindingKey`, `RoutingKeyPattern`, `HeaderFilters`, `MatchAllHeaders`), `DeleteSubscriptionRequest` (`BindingKey`), `PipelineOverviewDto` (`AlternateEndpoint`), and `CreateManualRecurringScheduleRequest` / `UpdateManualRecurringScheduleRequest` / `RecurringScheduleDto` (`RoutingKey`).
  - Additive `broker.proto` fields: `OutgoingMessage.routing_key = 5`, `HeaderMatchModeProto`, `SubscriptionBindingProto`, `RegisterEndpointRequest.subscription_bindings = 13`, and `PublishResponse.routed_to_alternate = 3`.
- **Wave 2 — Schema v6, Store, Registry, Multicast Deduplication, Alternate Endpoint & T-SQL Bridge (`Service`):**
  - Bump `TopologyModel.CurrentSchemaVersion` from `5` to `6` (`LibraryVersion = "2.5.0"`).
  - Evolve `[sb].[Subscriptions]` with `[BindingKey] NVARCHAR(64) NOT NULL DEFAULT (N'')`, `[RoutingKeyPattern] NVARCHAR(256) NULL`, `[HeaderFiltersJson] NVARCHAR(MAX) NULL`, `[MatchAllHeaders] BIT NOT NULL DEFAULT (1)`, and composite PK `([MessageType], [SubscriberService], [BindingKey])`, with idempotent Schema v5 -> v6 in-place migration in `AutoCreate` and `TopologyScriptGenerator`, plus read-only column/PK/function verification in `ValidateOnly`.
  - Add deterministic scalar function `[sb].[fn_MatchRoutingKey]` (non-recursive two-pointer iterative AMQP `*`/`#` matcher) and upgrade `[sb].[sp_Send]` / `[sb].[sp_Publish]` to validate `@RoutingKey` (`THROW 51012`), emit `'routingKey'` on the canonical JSON envelope alongside `sb-routing-key`, and evaluate full topic wildcard + SQL Server 2022 `OPENJSON` header filters in `[sb].[sp_Publish]` with canonical ascending deduplication (`DISTINCT [SubscriberService]`).
  - Add `SqlServerTransportOptions.AlternateEndpoint` (global) and `AlternateEndpointsByMessageType` (per-URN override) with startup validation (`AlternateEndpointValidator`), durable auto-inclusion in `ToTopologyOptions`, loop prevention (`sb-alternate-reason` guard), and envelope enrichment.
  - Upgrade `SqlSubscriptionStore`, `SubscriptionRegistry`, `MulticastPublishEndpoint`, `BrokerEngine`, `BrokerGrpcService`, `GrpcConsumeStreamSession`, `BrokerAuthorizationInterceptor`, `RequestReplyCoordinator`, and `RecurringScheduleService`.
- **Wave 3 — Client Fluent Binding API, Outbox/Saga Compatibility & `ITestHarness` Parity (`Client` + `Testing`):**
  - Fluent binding API on `IReceiveEndpointConfigurator` (inherited by `ITemporaryEndpointConfigurator` and usable inside `ConsumerDefinition<TConsumer>`): `BindRoutingKey<TMessage>`, `BindHeaders<TMessage>`, and `Bind<TMessage>(Action<ISubscriptionBindingConfigurator>)`.
  - Fail-fast configuration validation, `ReceiveEndpointConfigurator.Clone` / `ApplyExplicitOverridesTo` propagation, `EnvelopeFactory` / `OutgoingMessagePipeline` / `ClientTransportScheduleHelper` / `RecurringMessageScheduler` / `GrpcProtoMapper` routing key propagation, and Outbox/Saga pass-through verification (zero EF Core schema change required).
  - Full zero-Docker `ITestHarness` parity (`TestHarnessOptions.AlternateEndpoint`, `AlternateEndpointsByMessageType`, `InMemoryEndpointQueue` using shared `SubscriptionRouteMatcher`, deduplication, alternate fallback, and loop prevention).
- **Wave 4 — Management REST API, Monitoring WebUI Subscriptions Tab, SQL Integration & Live Browser E2E:**
  - `SubscriptionManagementService` `BindingKey`-aware deletion, `PipelineDiagnosticsService` `AlternateEndpoint` exposure, `RecurringScheduleManagementService` `RoutingKey` support.
  - `WebUi/monitoring.html`: `Routing Key Pattern` and `Header Filters` (`ALL`/`ANY` badge + escaped `key=value` pills) columns on the Subscriptions tab, `BindingKey`-targeted `Retire` action, Overview `Alternate` badge, strict SHA-256 CSP, zero inline event handlers.
  - Real SQL Server Integration tests + Live Browser E2E via headed Chrome DevTools MCP (zero Playwright).
- **Wave 5 — Documentation, Package READMEs, Release Gate & Parallel Dual Review:**
  - Update root `README.md`, `docs/*`, and package READMEs (`Abstractions`, `Client`, `Testing`) with NuGet-safe absolute GitHub URLs and zero third-party trademarks.
  - Full `.NET 10` Release gate, 7-package `.nupkg` validation, parallel read-only `dotnet-reviewer` and `dotnet-clean-reviewer` sign-off (`0` Blocker, `0` Major), and roadmap status closure.

### Out of Scope
- Partial-segment wildcards (e.g., `ord*`, `a#b`) or regular-expression routing patterns (strictly AMQP whole-segment `*` and `#` to guarantee linear time and ReDoS immunity).
- Negated, numeric-range, or regex header filter operators (`!=`, `>`, `contains`); header filters use exact value equality under `HeaderMatchMode.All` / `HeaderMatchMode.Any`.
- Broker-configured `AlternateEndpoint` execution inside `[sb].[sp_Publish]` (T-SQL `sp_Publish` evaluates full topic + header filters against `[sb].[Subscriptions]` and returns `@MatchedSubscribers = 0` when unroutable; alternate endpoint routing is handled by the broker's `MulticastPublishEndpoint`).
- EF Core `OutboxMessages` schema migration (unnecessary because `RoutingKey` travels cleanly inside `EnvelopeJsonUtf8` and `sb-routing-key`).
- Runtime creation/editing of subscription bindings from the Management WebUI (subscriptions remain code-owned via `RegisterEndpoint`, while operators can inspect and retire individual bindings).

---

## 2. Acceptance Criteria (`AC-1` – `AC-18`)

1. **AC-1 (Public Contracts, C# 14 Extension Property & Package Validation):** `ServiceBroker.Net.Abstractions` adds `SendContext.RoutingKey`, `MessageEnvelope.RoutingKey`, `RecurringScheduleOptions.RoutingKey`, C# 14 `extension(ConsumeContext)` `RoutingKey`, `ServiceBrokerHeaders.AlternateReason` / `AlternateEndpoint` / `AlternateReasons`, `HeaderMatchMode`, `RoutingKeyValidator`, `SubscriptionBindingKey`, `SubscriptionBinding`, `SubscriptionRouteMatcher`, trace tags, `servicebroker.publish.alternate_routed` metric, and additive Management DTO fields with zero new package dependencies and passing `EnablePackageValidation`.
2. **AC-2 (Routing Key & Pattern Validation):** `RoutingKeyValidator` accepts valid dot-delimited routing keys (`^[a-zA-Z0-9_\-]+(\.[a-zA-Z0-9_\-]+)*$`, max 255 chars, max 64 segments) and patterns (literal segments, `*`, `#`, max 255 chars, max 64 segments), collapses consecutive `#` segments (`orders.#.#` -> `orders.#`), and rejects wildcards inside published routing keys, partial-segment wildcards (`ord*`, `a#b`), empty segments (`a..b`, `.a`, `a.`), whitespace, control characters, and oversized keys/patterns with `ServiceBrokerConfigurationException`.
3. **AC-3 (Linear-Time ReDoS-Proof Matcher):** `SubscriptionRouteMatcher` implements exact AMQP `*` (1 segment) and `#` (0+ segments) case-sensitive matching (`#` matches null/empty routing keys; `*` and literals do not), header matching (`All`/`Any`, case-insensitive key, exact case-sensitive value, supporting read-only matching of `sb-*` system headers), and logical AND when a single binding specifies both pattern and headers. Adversarial 64-segment wildcard inputs complete in microseconds with zero `Regex` usage and negligible allocations (1,000+ bindings evaluated cleanly in performance unit test).
4. **AC-4 (Additive Protobuf Wire Contract):** `protos/servicebroker/v1/broker.proto` adds `OutgoingMessage.routing_key = 5`, `HeaderMatchModeProto` (`UNSPECIFIED = 0` defaulting to `ALL`), `SubscriptionBindingProto`, `RegisterEndpointRequest.subscription_bindings = 13`, and `PublishResponse.routed_to_alternate = 3` without altering any existing field number or RPC signature. Mixed-version clients omitting `subscription_bindings` continue registering unfiltered bindings (`BindingKey = ""`).
5. **AC-5 (Schema v6 & Zero-DDL Production Parity):** `TopologyModel.CurrentSchemaVersion == 6` (`LibraryVersion = "2.5.0"`). `[sb].[Subscriptions]` defines `[BindingKey] NVARCHAR(64) NOT NULL DEFAULT (N'')`, `[RoutingKeyPattern] NVARCHAR(256) NULL`, `[HeaderFiltersJson] NVARCHAR(MAX) NULL`, `[MatchAllHeaders] BIT NOT NULL DEFAULT (1)`, and `PK ([MessageType], [SubscriberService], [BindingKey])`. `AutoCreate` upgrades Schema v5 -> v6 idempotently while preserving existing v5 rows (`BindingKey = ""`, `RoutingKeyPattern = NULL`, `HeaderFiltersJson = NULL`, `MatchAllHeaders = 1`); `ValidateOnly` verifies all 4 columns, the 3-column PK, and `[sb].[fn_MatchRoutingKey]` read-only without executing DDL; `TopologyScriptGenerator` emits `GO`-delimited idempotent DDL + least-privilege grants (zero DDL on `sb_service_runtime`, strictly `EXECUTE`-only on `sp_Send`/`sp_Publish` for `sb_sql_producer`).
6. **AC-6 (Multi-Binding Persistence & Re-Registration Replacement):** One endpoint can persist multiple distinct bindings for the same `MessageType` URN keyed by deterministic `BindingKey`. Re-registering an endpoint updates matching bindings and deletes stale bindings for the same `(SubscriberService, MessageType)` without touching other endpoints or other message types.
7. **AC-7 (Topic Fan-Out, Header Routing & Strict Deduplication):** `MulticastPublishEndpoint` resolves subscribers across polymorphic `MessageTypes` using `SubscriptionRouteMatcher`, strictly deduplicating by `SubscriberService` so an endpoint matching 2+ overlapping bindings (e.g., `orders.eu.*` AND `orders.#`) receives **exactly 1** message copy. Unfiltered bindings (`RoutingKeyPattern IS NULL AND HeaderFiltersJson IS NULL`) match unconditionally with zero envelope deserialization overhead on the unfiltered fast path.
8. **AC-8 (Alternate Endpoint Routing & Loop Prevention):** When a publish resolves `0` matching subscribers, `MulticastPublishEndpoint` checks `AlternateEndpointsByMessageType` (in polymorphic `MessageTypes` specificity order) then global `AlternateEndpoint`. When configured, it forwards the envelope to the alternate endpoint's queue with `sb-alternate-reason = "no-matching-subscribers"`, `sb-alternate-endpoint = <name>`, preserving `RoutingKey` and `sb-routing-key`, records `servicebroker.publish.alternate_routed` and `EventId 1014`, and returns `subscriber_count = 0` with `routed_to_alternate = true`. If the envelope already carries `sb-alternate-reason`, alternate routing is skipped (`EventId 1015`) to prevent infinite loops.
9. **AC-9 (Alternate Endpoint Startup Validation & Auto-Provisioning):** `SqlServerTransportOptionsValidator` validates `AlternateEndpoint` and `AlternateEndpointsByMessageType` (valid durable slugs, rejecting `tmp-*`, valid URN keys). `ToTopologyOptions` ensures every configured alternate endpoint is included in `TopologyModel.Endpoints` so `AutoCreate`, `ValidateOnly`, and `TopologyScriptGenerator` automatically provision/validate its queue and service.
10. **AC-10 (T-SQL `[sb].[sp_Publish]` & `[sb].[sp_Send]` Parity):** `[sb].[sp_Send]` and `[sb].[sp_Publish]` validate `@RoutingKey` (`THROW 51012` on invalid key) and emit both `'routingKey'` on the canonical v1.0 JSON envelope and `sb-routing-key` in `headers`. `[sb].[sp_Publish]` evaluates `[sb].[fn_MatchRoutingKey]` and SQL Server 2022 `OPENJSON` header filters (`MatchAllHeaders = 1` / `0`, including `sb-source = "tsql"`), deduplicating targets in canonical ascending order and returning exact `@MatchedSubscribers` under `sb_sql_producer` least-privilege `EXECUTE`-only permissions.
11. **AC-11 (Client Fluent Binding API & All Publish Paths):** `IReceiveEndpointConfigurator` exposes `BindRoutingKey<TMessage>`, `BindHeaders<TMessage>`, and `Bind<TMessage>(Action<ISubscriptionBindingConfigurator>)`, working on durable endpoints, temporary endpoints, and `ConsumerDefinition<T>`. Declaring filtered bindings for `TMessage` suppresses the implicit unfiltered catch-all binding for `TMessage`; binding a message type not consumed on that endpoint fails fast with `ServiceBrokerConfigurationException`. `RoutingKey` propagates seamlessly across `IBus.PublishAsync`/`PublishBatchAsync`, `ConsumeContext.PublishAsync` (`DeliveryAck`), `ISendEndpoint.SendAsync`, `IMessageScheduler`, `IRecurringMessageScheduler`, `IServiceBrokerOutbox` (zero EF Core schema change), and Sagas.
12. **AC-12 (`ITestHarness` Full Parity):** `ServiceBroker.Net.Testing` evaluates topic wildcards, header filters (`All`/`Any`), combined bindings, deduplication, `AlternateEndpoint` (global and per-URN), and loop prevention using the shared `SubscriptionRouteMatcher` with zero Docker.
13. **AC-13 (Management REST API & `BindingKey`-Scoped Retirement):** `GET /api/v1/subscriptions` and `GET /api/v1/diagnostics/overview` expose `bindingKey`, `routingKeyPattern`, `headerFilters`, `matchAllHeaders`, and `alternateEndpoint`. `DELETE /api/v1/subscriptions` deletes only the specified `BindingKey` when provided (leaving sibling bindings intact), or all bindings for `(MessageType, SubscriberService)` when `BindingKey` is `null`.
14. **AC-14 (Monitoring WebUI Subscriptions Tab & Strict CSP):** `WebUi/monitoring.html` renders `Routing Key Pattern` badges (`Any key` when null), `Header Filters` (`ALL`/`ANY` badge + escaped `key=value` pills, `None` when empty), `BindingKey`-targeted `Retire` buttons, and an `Alternate` badge on configured fallback endpoints, maintaining strict SHA-256 CSP and zero inline event handlers.
15. **AC-15 (SQL Server Integration Verification):** Real SQL Server 2022 integration tests verify overlapping wildcard fan-out with zero duplicates, header `All`/`Any` + combined bindings, `sb-source=tsql` filtering, `[sb].[sp_Publish]` wildcard + header matching + `THROW 51012`, global + per-type `AlternateEndpoint` + loop guard, Schema v5 -> v6 upgrade, `ValidateOnly`, least-privilege `sb_service_runtime`/`sb_sql_producer` grants, and Management API `BindingKey` retirement.
16. **AC-16 (Live Browser E2E via Headed Chrome DevTools MCP):** Headed Chrome DevTools MCP verification against live SQL Server + `ServiceBroker.Net.Service` confirms zero console errors, zero CSP violations, accurate rendering of topic/header/unfiltered bindings and `Alternate` badge, `BindingKey`-scoped single-binding retirement, and RBAC gating.
17. **AC-17 (Docs, Package READMEs & 7-Package Release Gate):** All active docs and package READMEs are updated with NuGet-safe absolute GitHub URLs and zero third-party trademarks; `dotnet format --verify-no-changes`, Release build (`0` warnings), all 7 `.nupkg` builds with `EnablePackageValidation`, `ArchitectureGuardTests`, Unit tests, and SQL Integration tests pass.
18. **AC-18 (Parallel Dual Review & Status Closure):** Parallel read-only `dotnet-reviewer` and `dotnet-clean-reviewer` return `PASS` (`0` Blocker, `0` Major); `docs/fullfeature/11/README.md`, `docs/fullfeature/11-routing-keys-topic-and-header-routing.md`, and `docs/fullfeature/README.md` are marked Done.

---

## 3. Architectural Decisions (`D1` – `D10`)

### D1. Dual-Synced `RoutingKey` Representation & C# 14 `extension(ConsumeContext)` Property
- **Decision:** Add `public string? RoutingKey { get; set; }` on `SendContext` and `RecurringScheduleOptions`, `public string? RoutingKey { get; init; }` on `MessageEnvelope`, and `string routing_key = 5;` on `OutgoingMessage` (`broker.proto`). When producing an envelope (both in `.NET` `EnvelopeFactory`/`SystemTextJsonMessageSerializer` and in T-SQL `[sb].[sp_Send]`/`[sb].[sp_Publish]`), populate **both** `MessageEnvelope.RoutingKey` and `headers[ServiceBrokerHeaders.RoutingKey]` (`"sb-routing-key"`). Resolve effective routing key on the broker/testing side with fallback order: `OutgoingMessage.routing_key` -> `MessageEnvelope.RoutingKey` -> `MessageEnvelope.Headers["sb-routing-key"]`. Expose `context.RoutingKey` to consumers via a C# 14 `extension(ConsumeContext context)` property in `ConsumeContextRoutingExtensions` rather than modifying the `ConsumeContext` interface.
- **Rationale:** Preserves 100% binary and source compatibility with `EnablePackageValidation` and user mocks of `ConsumeContext`, guarantees zero EF Core schema changes for `ServiceBroker.Net.EntityFrameworkCore` Outbox and `ServiceBroker.Net.Sagas` (since `EnvelopeJsonUtf8` carries `RoutingKey` natively), and achieves byte-for-byte parity between `.NET` and T-SQL producers.

### D2. AMQP-Style Case-Sensitive Whole-Segment Wildcards & Exact Header Equality
- **Decision:**
  - **Topic wildcards:** Dot-delimited segments (max 255 chars, max 64 segments); `*` matches exactly 1 segment; `#` matches 0 or more segments (including `#` alone matching null/empty routing keys); literal segments allow `[a-zA-Z0-9_\-]+`; comparison is **case-sensitive** (`StringComparison.Ordinal`). Partial-segment wildcards (`ord*`, `a#b`) are rejected.
  - **Header filters:** Max 32 entries per binding; keys matched **case-insensitively** (`StringComparer.OrdinalIgnoreCase`, consistent with `MessageEnvelope.Headers`); values matched **case-sensitively** (`StringComparison.Ordinal`); `HeaderMatchMode.All` (default) vs `HeaderMatchMode.Any`. Read-only matching on `sb-*` system headers (e.g., `sb-source = "tsql"`) is explicitly allowed.
  - **Combined binding:** When a single binding declares both `RoutingKeyPattern` and `HeaderFilters`, both must match (logical **AND**). Multiple bindings on the same endpoint combine with logical **OR**, strictly deduplicated per `SubscriberService`.
- **Rationale:** Matches standard AMQP topic/header routing semantics cleanly, avoids locale-dependent matching bugs, and enables powerful system-header routing (such as routing T-SQL bridge events to dedicated audit consumers).

### D3. Canonical Deterministic `BindingKey` & Per-`(SubscriberService, MessageType)` Replacement on `RegisterEndpoint`
- **Decision:** Key `[sb].[Subscriptions]` by `PRIMARY KEY CLUSTERED ([MessageType], [SubscriberService], [BindingKey])`, where `BindingKey` is `""` (empty string) for unfiltered bindings and a 64-character lowercase SHA-256 hex digest over `(normalizedPattern, matchAllHeaders, sortedCanonicalHeaders)` for filtered bindings. On `RegisterEndpoint`, within a single SQL transaction, upsert all declared bindings for each `(SubscriberService, MessageType)` in the request and delete stale `BindingKey` rows for those same `(SubscriberService, MessageType)` pairs that are no longer declared.
- **Rationale:** Existing Schema v5 rows migrate effortlessly to `BindingKey = ""` with zero data loss; upgrading an endpoint from unfiltered to `BindRoutingKey<OrderCreated>("orders.eu.*")` cleanly removes the old catch-all row on startup so it never silently bypasses the filter, while preserving subscriptions belonging to other endpoints and other message types.

### D4. Zero-Allocation Two-Pointer Iterative `SubscriptionRouteMatcher` in `Abstractions`
- **Decision:** Place `SubscriptionRouteMatcher` in `ServiceBroker.Net.Abstractions/Protocol/` using a non-recursive two-pointer iterative segment algorithm over pre-split pattern segments (consecutive `#` collapsed) and stack-allocated `Span<Range>` splitting (`MemoryExtensions.Split`) for incoming routing keys.
- **Rationale:** Strictly linear/bounded time (immune to ReDoS; zero `Regex`), zero per-evaluation heap allocations, and shared as a single source of truth by both `ServiceBroker.Net.Service` and `ServiceBroker.Net.Testing` (`ITestHarness`).

### D5. Explicit `HeaderMatchModeProto` Enum Over Proto3 `bool`
- **Decision:** Represent header match mode in `broker.proto` as `enum HeaderMatchModeProto { HEADER_MATCH_MODE_PROTO_UNSPECIFIED = 0; HEADER_MATCH_MODE_PROTO_ALL = 1; HEADER_MATCH_MODE_PROTO_ANY = 2; }` where both `UNSPECIFIED` and `ALL` map to `HeaderMatchMode.All`.
- **Rationale:** Avoids the Proto3 `bool` default-to-`false` pitfall where an omitted field would accidentally flip `MatchAllHeaders` from `All` to `Any`.

### D6. Full Topic Wildcard & Header Filter Evaluation in `[sb].[sp_Publish]` via `[sb].[fn_MatchRoutingKey]`
- **Decision:** Add deterministic SQL scalar function `[sb].[fn_MatchRoutingKey](@Pattern NVARCHAR(256), @RoutingKey NVARCHAR(256)) RETURNS BIT` implementing the exact same two-pointer iterative AMQP `*`/`#` segment algorithm (zero recursion, zero dynamic SQL, max 64 segments), and evaluate both `[sb].[fn_MatchRoutingKey]` and SQL Server 2022 `OPENJSON` header filters (`MatchAllHeaders = 1` / `0` against `@mergedHeadersJson`) directly inside `[sb].[sp_Publish]`, returning `DISTINCT [SubscriberService] ORDER BY [SubscriberService] ASC`. Validate `@RoutingKey` in both `sp_Send` and `sp_Publish` with `THROW 51012`.
- **Rationale:** Feature #22 explicitly added `@RoutingKey` to `sp_Publish` in anticipation of Feature #11. Native T-SQL evaluation preserves 100% caller-transaction atomicity (`BEGIN TRAN`/`ROLLBACK`/`AFTER INSERT` triggers/`XACT_ABORT ON`), respects `sb_sql_producer` `EXECUTE`-only isolation (since `sp_Publish` runs `WITH EXECUTE AS OWNER`), and prevents T-SQL publishes from silently bypassing topic/header filters.

### D7. Broker-Side `AlternateEndpoint` (Global + Per-URN), Auto-Provisioned & Loop-Guarded
- **Decision:** Configure `SqlServerTransportOptions.AlternateEndpoint` (global) and `AlternateEndpointsByMessageType` (per-URN override, evaluated in polymorphic `MessageTypes` specificity order). Reject `tmp-*` slugs; auto-include configured durable alternate endpoints in `ToTopologyOptions` so `AutoCreate`, `ValidateOnly`, and `TopologyScriptGenerator` always provision/validate their queues and services. When `subscribers.Count == 0`:
  - If envelope already contains `ServiceBrokerHeaders.AlternateReason`, skip alternate routing and log `EventId 1015` (loop prevention).
  - Otherwise enrich envelope headers with `sb-alternate-reason = "no-matching-subscribers"` and `sb-alternate-endpoint = <endpoint>`, set `DestinationService = alternateServiceUri`, preserve `RoutingKey` and `sb-routing-key`, dispatch via pooled dialog send on the active transaction, record `servicebroker.publish.alternate_routed` + `EventId 1014`, and return `SubscriberCount = 0` + `RoutedToAlternate = true`.
- **Rationale:** Mirrors the proven `DeadLetterEndpoint` operational model (zero runtime "service does not exist" failures), prevents infinite alternate-to-alternate cycles, and preserves exact `SubscriberCount` semantics (`0` subscribers matched) while exposing `routed_to_alternate = true`.

### D8. ACL Model for Alternate Endpoints & Filtered Bindings
- **Decision:** Routing an authorized `Publish` to a broker-configured `AlternateEndpoint` does **not** require the publisher to hold `AllowSend` on the alternate endpoint (the fallback sink is administrator-configured, identical to `DeadLetterEndpoint`). Consuming from the `AlternateEndpoint` continues to enforce `AllowConsume` as usual. Registering filtered `subscription_bindings` continues to enforce `AllowRegisterEndpoint` on the endpoint name (filters only narrow delivery).
- **Rationale:** Keeps producer ACLs clean and least-privileged without exposing internal fallback sink topology to publishers.

### D9. Unfiltered Fast Path in `SubscriptionRegistry` & `MulticastPublishEndpoint`
- **Decision:** Pre-compute `bool HasFilteredBindings` per `MessageType` inside `SubscriptionRegistry`'s TTL-cached snapshot. When none of the candidate bindings for a publish's `MessageTypes` have `RoutingKeyPattern` or `HeaderFilters`, resolve subscribers directly from the cached index without deserializing `envelopeUtf8Bytes` or allocating header dictionaries.
- **Rationale:** Zero performance regression for existing unfiltered Pub/Sub workloads while keeping filtered lookups sub-microsecond.

### D10. Bounded-Cardinality Telemetry
- **Decision:** Never attach raw `RoutingKey` or `RoutingKeyPattern` as OpenTelemetry metric tags. Expose `servicebroker.routing_key` and `servicebroker.alternate_endpoint` only on distributed traces (`Activity`), and tag the new `servicebroker.publish.alternate_routed` counter strictly with bounded `messaging.destination.name` (configured alternate endpoint name) and `servicebroker.message_type` (URN).
- **Rationale:** Prevents Prometheus/OTLP cardinality explosion from dynamic entity-scoped routing keys.

---

## 4. Public C# 14 Contracts, Protobuf, Schema v6 DDL, Validation & Management Surface

### 4.1 `ServiceBroker.Net.Abstractions` (Additive, `EnablePackageValidation = true`)

```csharp
// Protocol/HeaderMatchMode.cs
namespace ServiceBroker.Net.Protocol;

public enum HeaderMatchMode
{
    All = 0,
    Any = 1,
}

// Protocol/RoutingKeyValidator.cs
namespace ServiceBroker.Net.Protocol;

public static partial class RoutingKeyValidator
{
    public const int MaxRoutingKeyLength = 255;
    public const int MaxRoutingKeySegments = 64;
    public const int MaxHeaderFilterCount = 32;
    public const int MaxHeaderFilterKeyLength = 256;
    public const int MaxHeaderFilterValueLength = 4_096;

    public static string? ValidateOptionalRoutingKey(string? routingKey);
    public static string ValidateRoutingKey(string routingKey);
    public static string ValidateAndNormalizePattern(string pattern);
    public static IReadOnlyDictionary<string, string>? ValidateAndNormalizeHeaderFilters(
        IEnumerable<KeyValuePair<string, string>>? headerFilters);
}

// Protocol/SubscriptionBindingKey.cs
namespace ServiceBroker.Net.Protocol;

public static class SubscriptionBindingKey
{
    public const string Unfiltered = "";
    public const int MaxLength = 64;

    public static string Compute(
        string? normalizedRoutingKeyPattern,
        IReadOnlyDictionary<string, string>? normalizedHeaderFilters,
        HeaderMatchMode headerMatchMode = HeaderMatchMode.All);
}

// Protocol/SubscriptionBinding.cs
namespace ServiceBroker.Net.Protocol;

public sealed record SubscriptionBinding
{
    public string MessageTypeUrn { get; }
    public string BindingKey { get; }
    public string? RoutingKeyPattern { get; }
    public IReadOnlyDictionary<string, string>? HeaderFilters { get; }
    public HeaderMatchMode HeaderMatchMode { get; }
    public bool IsFiltered { get; }

    public static SubscriptionBinding CreateUnfiltered(string messageTypeUrn);
    public static SubscriptionBinding Create(
        string messageTypeUrn,
        string? routingKeyPattern = null,
        IEnumerable<KeyValuePair<string, string>>? headerFilters = null,
        HeaderMatchMode headerMatchMode = HeaderMatchMode.All);
}

// Protocol/SubscriptionRouteMatcher.cs
namespace ServiceBroker.Net.Protocol;

public static class SubscriptionRouteMatcher
{
    public static bool IsTopicMatch(string? normalizedPattern, string? routingKey);
    public static bool IsHeaderMatch(
        IReadOnlyDictionary<string, string>? filters,
        HeaderMatchMode matchMode,
        IReadOnlyDictionary<string, string>? headers);
    public static bool IsMatch(
        SubscriptionBinding binding,
        string? routingKey,
        IReadOnlyDictionary<string, string>? headers);
    public static string? ResolveEffectiveRoutingKey(
        string? explicitRoutingKey,
        MessageEnvelope? envelope);
}

// Messaging/ConsumeContextRoutingExtensions.cs (C# 14 extension property — zero interface break!)
namespace ServiceBroker.Net.Messaging;

public static class ConsumeContextRoutingExtensions
{
    extension(ConsumeContext context)
    {
        public string? RoutingKey =>
            context.Headers.TryGetValue(ServiceBrokerHeaders.RoutingKey, out string? value)
            && !string.IsNullOrWhiteSpace(value)
                ? value
                : null;
    }
}
```

- **Additive property edits:**
  - `SendContext.RoutingKey` (`public string? RoutingKey { get; set; }`)
  - `MessageEnvelope.RoutingKey` (`public string? RoutingKey { get; init; }`)
  - `RecurringScheduleOptions.RoutingKey` (`public string? RoutingKey { get; set; }`)
  - `ServiceBrokerHeaders.AlternateReason = "sb-alternate-reason"`, `ServiceBrokerHeaders.AlternateEndpoint = "sb-alternate-endpoint"`, `ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers = "no-matching-subscribers"`
  - `ServiceBrokerDiagnostics.Tags.ServiceBrokerRoutingKey = "servicebroker.routing_key"`, `ServiceBrokerDiagnostics.Tags.ServiceBrokerAlternateEndpoint = "servicebroker.alternate_endpoint"`
  - `ServiceBrokerMetrics.RecordPublishAlternateRouted(string alternateEndpoint, string messageType)` (`servicebroker.publish.alternate_routed`)
  - `SubscriptionDto(..., string BindingKey = "", string? RoutingKeyPattern = null, IReadOnlyDictionary<string, string>? HeaderFilters = null, bool MatchAllHeaders = true)`
  - `DeleteSubscriptionRequest(string MessageType, string SubscriberService, string? BindingKey = null)`
  - `PipelineOverviewDto(..., string? AlternateEndpoint = null)`
  - `CreateManualRecurringScheduleRequest` / `UpdateManualRecurringScheduleRequest` / `RecurringScheduleDto`: trailing `string? RoutingKey = null`

### 4.2 `ServiceBroker.Net.Client` Fluent Binding Contracts

```csharp
// Configuration/ISubscriptionBindingConfigurator.cs
namespace ServiceBroker.Net.Client.Configuration;

public interface ISubscriptionBindingConfigurator
{
    ISubscriptionBindingConfigurator WithRoutingKey(string pattern);
    ISubscriptionBindingConfigurator WithHeader(string key, string value);
    ISubscriptionBindingConfigurator WithHeaders(
        IEnumerable<KeyValuePair<string, string>> headers,
        HeaderMatchMode matchMode = HeaderMatchMode.All);
    ISubscriptionBindingConfigurator WithHeaderMatchMode(HeaderMatchMode matchMode);
}

// Additions on IReceiveEndpointConfigurator:
IReceiveEndpointConfigurator BindRoutingKey<TMessage>(string pattern)
    where TMessage : class;

IReceiveEndpointConfigurator BindHeaders<TMessage>(
    IEnumerable<KeyValuePair<string, string>> requiredHeaders,
    HeaderMatchMode matchMode = HeaderMatchMode.All)
    where TMessage : class;

IReceiveEndpointConfigurator Bind<TMessage>(Action<ISubscriptionBindingConfigurator> configure)
    where TMessage : class;
```

### 4.3 `protos/servicebroker/v1/broker.proto` (Strictly Additive)

```protobuf
message OutgoingMessage {
  string endpoint_name = 1;
  string partition_key = 2;
  repeated string message_types = 3;
  bytes envelope_json_utf8 = 4;
  string routing_key = 5;             // Optional dot-delimited AMQP-style routing key
}

enum HeaderMatchModeProto {
  HEADER_MATCH_MODE_PROTO_UNSPECIFIED = 0; // Defaults to ALL
  HEADER_MATCH_MODE_PROTO_ALL = 1;
  HEADER_MATCH_MODE_PROTO_ANY = 2;
}

message SubscriptionBindingProto {
  string message_type = 1;                  // Logical URN
  string routing_key_pattern = 2;           // Optional AMQP-style wildcard pattern (*, #)
  map<string, string> header_filters = 3;   // Optional exact-value header filters
  HeaderMatchModeProto header_match_mode = 4;
}

message RegisterEndpointRequest {
  // ... existing fields 1..12 unchanged ...
  repeated SubscriptionBindingProto subscription_bindings = 13; // Optional explicit filtered/unfiltered bindings
}

message PublishResponse {
  string message_id = 1;
  int32 subscriber_count = 2;
  bool routed_to_alternate = 3;             // True when 0 subscribers matched and AlternateEndpoint received the event
}
```

### 4.4 Schema v6 DDL, v5 -> v6 Idempotent Upgrade & T-SQL Function (`TopologyScriptGenerator` + `TSqlBridgeProcedureScriptBuilder`)

- **Schema Version:** `TopologyModel.CurrentSchemaVersion = 6`, `LibraryVersion = "2.5.0"`, `CurrentSchemaDescription = "ServiceBroker.NET v2.5 topology with topic wildcard and header routing"`.
- **Table `[sb].[Subscriptions]` (fresh create + idempotent v5 -> v6 upgrade):**
  - Fresh create includes `[BindingKey] NVARCHAR(64) NOT NULL DEFAULT (N'')`, `[RoutingKeyPattern] NVARCHAR(256) NULL`, `[HeaderFiltersJson] NVARCHAR(MAX) NULL`, `[MatchAllHeaders] BIT NOT NULL DEFAULT (1)`, `PRIMARY KEY CLUSTERED ([MessageType], [SubscriberService], [BindingKey])`.
  - Idempotent upgrade block (runs when table already exists): adds any missing column (`BindingKey`, `RoutingKeyPattern`, `HeaderFiltersJson`, `MatchAllHeaders`), and checks `sys.index_columns` on `PK_{schema}_Subscriptions` — if `BindingKey` is not part of the PK, drops old PK and adds 3-column PK `([MessageType], [SubscriberService], [BindingKey])`.
- **Scalar Function `[sb].[fn_MatchRoutingKey]` (own `GO`-delimited batch, `CREATE OR ALTER FUNCTION`, `WITH SCHEMABINDING`, zero recursion, zero dynamic SQL):**
  - Implements exact two-pointer iterative dot-segment matching (`*` = 1 segment, `#` = 0+ segments, `#` matches NULL/empty routing key, binary collation `Latin1_General_100_BIN2` for exact case-sensitive comparison).
- **Updated `[sb].[sp_Send]` & `[sb].[sp_Publish]`:**
  - Add `THROW 51012` validation on `@RoutingKey` when non-null/non-empty (max 255 chars, max 64 segments, no leading/trailing/consecutive dots, only `[a-zA-Z0-9_-]`, leading-hyphen `LIKE` character class `[^-a-zA-Z0-9_.]`).
  - Emit `'routingKey': @normalizedRoutingKey` in `JSON_OBJECT(... ABSENT ON NULL)` alongside `sb-routing-key` in `@mergedHeadersJson`.
  - In `[sb].[sp_Publish]`: filter `[sb].[Subscriptions]` where `[MessageType] = @MessageType`, `([RoutingKeyPattern] IS NULL OR [{schema}].[fn_MatchRoutingKey]([RoutingKeyPattern], @normalizedRoutingKey) = 1)`, and `([HeaderFiltersJson] IS NULL OR (... OPENJSON All/Any match against @mergedHeadersJson with case-insensitive keys and binary case-sensitive values ...))`, inserting `DISTINCT [SubscriberService] ORDER BY [SubscriberService] ASC`.
- **Least-Privilege Grants:**
  - `sb_service_runtime`: unchanged zero-DDL DML grants (already holds `SELECT, INSERT, UPDATE, DELETE ON [sb].[Subscriptions]`); add `GRANT VIEW DEFINITION ON OBJECT::[{schema}].[fn_MatchRoutingKey] TO [{role}];` (already covered by schema `VIEW DEFINITION`, plus `ValidateOnly` queries `sys.objects` for `FN`).
  - `sb_sql_producer`: remains **strictly** `GRANT EXECUTE ON [sb].[sp_Send]` and `GRANT EXECUTE ON [sb].[sp_Publish]` (zero extra grants needed because `sp_Publish` executes `WITH EXECUTE AS OWNER`!).

### 4.5 Error & Log Event Catalog Additions
- **T-SQL Validation Error:** `THROW 51012` (`@RoutingKey` invalid: treat `NULL` or `N''` as absent; reject invalid chars, wildcards `*`/`#`, leading/trailing/double dots, `> 255` chars, or `> 64` segments).
- **Log EventIds (`ServiceBrokerLogEventIds`):**
  - `PublishRoutedToAlternate = 1014` (`LogLevel.Information`)
  - `AlternateRoutingLoopPrevented = 1015` (`LogLevel.Warning`)

---

## 5. Execution Rules, 5-Wave Plan & Risk Matrix

1. **Execution Order:** Waves 1–5 execute sequentially via `dotnet-implementer` in `Workspace: "inherit"` so every deterministic gate (`format`, Release `build`, `test`) passes cleanly before the next wave begins. *(Note: Wave 2 (`Service`) and Wave 3 (`Client` + `Testing`) touch disjoint projects after Wave 1 completes and may optionally run in parallel, though sequential execution is recommended for clean deterministic gates.)*
2. **Zero-Trace Agent Hygiene:** Never run `git commit` automatically; never stage, commit, or `.gitignore` any local agent/skill files (`AGENTS.md`, `GEMINI.md`, `.agents/`, `.agent/`, `_agents/`, `_agent/`).

| Wave | Plan Document | Executor | Scope | Gate |
| :--- | :--- | :--- | :--- | :--- |
| **Wave 1** | [`wave-1-contracts-proto-and-route-matcher.md`](./wave-1-contracts-proto-and-route-matcher.md) | `dotnet-implementer` | `Abstractions` contracts, C# 14 `ConsumeContext.RoutingKey`, `RoutingKeyValidator`, `SubscriptionBindingKey`, `SubscriptionBinding`, `SubscriptionRouteMatcher`, headers/metrics/DTOs, `broker.proto`, exhaustive matcher + performance unit tests. | Format + Release Build + Unit Tests |
| **Wave 2** | [`wave-2-schema-v6-store-registry-and-alternate-routing.md`](./wave-2-schema-v6-store-registry-and-alternate-routing.md) | `dotnet-implementer` | Schema v6 DDL + v5->v6 upgrade + `ValidateOnly` + `[sb].[fn_MatchRoutingKey]` + `[sb].[sp_Send]`/`[sb].[sp_Publish]` upgrade; `AlternateEndpoint` options + validator; `SqlSubscriptionStore`, `SubscriptionRegistry`, `MulticastPublishEndpoint`, `BrokerEngine`, `BrokerGrpcService`, `GrpcConsumeStreamSession`, `RequestReplyCoordinator`, `RecurringScheduleService`; Unit tests. | Format + Release Build + Unit Tests |
| **Wave 3** | [`wave-3-client-binding-api-and-test-harness.md`](./wave-3-client-binding-api-and-test-harness.md) | `dotnet-implementer` | `Client` fluent binding API (`BindRoutingKey`, `BindHeaders`, `Bind`), `ReceiveEndpointConfigurator`, `EnvelopeFactory` / `OutgoingMessagePipeline` / `RecurringMessageScheduler` / `GrpcProtoMapper`; `Testing` (`ITestHarness`) full topic/header/dedup/alternate parity; Unit + Outbox/Saga propagation tests. | Format + Release Build + Unit Tests (all test projects) |
| **Wave 4** | [`wave-4-management-api-webui-sql-integration-and-browser-e2e.md`](./wave-4-management-api-webui-sql-integration-and-browser-e2e.md) | `dotnet-implementer` + Chrome DevTools MCP | Management API (`BindingKey` delete, `AlternateEndpoint` overview, recurring `RoutingKey`), `monitoring.html` Subscriptions tab + `Alternate` badge (strict SHA-256 CSP); full SQL Server 2022 Integration tests; Live Browser E2E via headed Chrome DevTools MCP. | Format + Release Build + Unit + SQL Integration + Live Browser E2E (`0` console errors) |
| **Wave 5** | [`wave-5-docs-readmes-release-gate-and-dual-review.md`](./wave-5-docs-readmes-release-gate-and-dual-review.md) | `dotnet-implementer` + Dual Reviewers (read-only) | Root `README.md`, `docs/*`, package READMEs (NuGet-safe absolute GitHub URLs, zero third-party trademarks); full Release gate + 7-package `.nupkg` audit; parallel read-only `dotnet-reviewer` + `dotnet-clean-reviewer` (`PASS`); status closure. | Full Release Gate + 7-Package Audit + Dual `PASS` |

### Risk Matrix

| Risk | Mitigation |
| :--- | :--- |
| ReDoS via catastrophic regex backtracking on adversarial wildcard patterns | Strictly zero `Regex` in matcher; deterministic iterative two-pointer segment matching with max 64 segments (`D4`), verified with adversarial benchmark test. |
| Duplicate delivery when one endpoint matches 2+ overlapping bindings | Deduplicate strictly by `SubscriberService` in `SubscriptionRegistry` (`Service`), `DISTINCT [SubscriberService]` in `[sb].[sp_Publish]`, and per-queue evaluation in `InMemoryBrokerState` (`Testing`). |
| Infinite alternate-routing loop if an alternate consumer republishes an unroutable message | Stamp `sb-alternate-reason` on alternate-routed envelopes and short-circuit with `EventId 1015` if already present (`D7`). |
| Proto3 `bool match_all_headers` defaulting to `false` (`Any`) on unset wire fields | Use `enum HeaderMatchModeProto` where `UNSPECIFIED = 0` and `ALL = 1` both map to `HeaderMatchMode.All` (`D5`). |
| Breaking `EnablePackageValidation` or external `ConsumeContext` mocks | Expose `ConsumeContext.RoutingKey` as a C# 14 `extension(ConsumeContext)` property (`D1`) and keep all proto/envelope/DTO changes strictly additive. |
| Existing v5 unfiltered subscriptions silently defeating new filtered bindings after deploy | Replace stale `BindingKey` rows per `(SubscriberService, MessageType)` inside `UpsertSubscriptionsAsync` (`D3`), while leaving other endpoints and other message types untouched. |
| T-SQL `[sb].[sp_Publish]` silently ignoring topic/header filters | Implement `[sb].[fn_MatchRoutingKey]` + SQL 2022 `OPENJSON` header filtering directly in `[sb].[sp_Publish]` (`D6`), verified by SQL integration tests. |
| OpenTelemetry metric cardinality explosion from dynamic routing keys | Never attach raw `RoutingKey` or `RoutingKeyPattern` to metrics; emit only bounded `messaging.destination.name` (alternate endpoint) + `servicebroker.message_type` (`D10`). |
| XSS or CSP regression in `monitoring.html` when displaying arbitrary header filter values | Escape all pattern/header keys and values via `esc(...)`, keep single `<script>` block with zero inline event handlers, and verify via headed Chrome DevTools MCP (`AC-16`). |

---

## 6. Open Decisions for Sign-Off (`Q1` – `Q5`)

1. **Q1 (Routing Key & Header Value Case Sensitivity):** Approve **case-sensitive** routing key matching (`StringComparison.Ordinal`, matching standard AMQP topic semantics) and **case-insensitive header keys + exact case-sensitive header values** (`D2`)? *(Alternative: case-insensitive routing keys and/or header values. Recommended: **Case-sensitive routing keys & header values, case-insensitive header keys**.)*
2. **Q2 (`RegisterEndpoint` Stale Binding Replacement):** Approve replacing stale `BindingKey` rows for the same `(SubscriberService, MessageType)` on `RegisterEndpoint` (`D3`) so switching an endpoint from unfiltered to filtered (or changing `orders.eu.*` -> `orders.de.*`) immediately stops stale matches? *(Alternative: upsert-only requiring manual `DELETE /api/v1/subscriptions` cleanup. Recommended: **Replace per `(SubscriberService, MessageType)`**.)*
3. **Q3 (T-SQL `[sb].[sp_Publish]` Topic & Header Filtering):** Approve adding `[sb].[fn_MatchRoutingKey]` + SQL Server 2022 `OPENJSON` header filter evaluation directly inside `[sb].[sp_Publish]` (`D6`) so T-SQL native publishes match topic/header subscriptions atomically? *(Alternative: restrict `[sb].[sp_Publish]` to match only unfiltered `RoutingKeyPattern IS NULL AND HeaderFiltersJson IS NULL` rows. Recommended: **Full T-SQL topic + header evaluation**.)*
4. **Q4 (`PublishResponse.subscriber_count` When Routed to `AlternateEndpoint`):** Approve returning `subscriber_count = 0` alongside additive `bool routed_to_alternate = 3` (`D7`)? *(Alternative: return `subscriber_count = 1`. Recommended: **`subscriber_count = 0` + `routed_to_alternate = true`**.)*
5. **Q5 (`SqlServerTransportOptions.AlternateEndpointsByMessageType` Scope):** Approve supporting **both** global `AlternateEndpoint` AND optional per-message-type `AlternateEndpointsByMessageType` (auto-included in `TopologyModel.Endpoints` for `AutoCreate`/`ValidateOnly`/`TopologyScriptGenerator`)? *(Alternative: global `AlternateEndpoint` only. Recommended: **Both global and per-URN override**.)*
