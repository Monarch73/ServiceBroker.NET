# 11 — Topic Wildcard Routing Keys, Header Routing & Alternate Endpoints

| Field | Value |
| :--- | :--- |
| **Status** | **Implemented** — see full specification & execution record at [`./11/README.md`](./11/README.md) |
| **Priority** | **#11** (`v2.3` Workflows & Advanced Routing) |
| **Estimated Adoption Multiplier** | **7 / 10** — Important for teams migrating from dedicated AMQP brokers using topic (`orders.eu.*`, `audit.#`) and headers routing with fine-grained event rules. |
| **Relative Effort** | `M–L` |
| **Target Projects / Packages** | `ServiceBroker.Net.Abstractions`, `ServiceBroker.Net.Client`, `ServiceBroker.Net.Service`, `ServiceBroker.Net.Testing`, `protos/servicebroker/v1/broker.proto`. |
| **Dependencies** | None |
| **Breaking-Change Risk** | Low (additive optional `RoutingKey` and filter columns; empty filter matches all messages of that URN exactly as before). |

---

## 1. Problem & AMQP Routing Parity Gap

ServiceBroker.NET previously routed `PublishAsync` strictly by exact or polymorphic message type URN. Teams moving from dedicated AMQP brokers often rely on:
- **Topic routing:** Wildcard routing keys (`orders.eu.created`, subscribed as `orders.eu.*` or `orders.#`).
- **Header routing:** Match on message headers (e.g., `x-region = eu` AND `x-tier = vip`).
- **Alternate fallback endpoints:** Route unroutable publishes (zero matching subscribers) to a fallback endpoint instead of silently dropping them (previously `BrokerEngine` only logged `UnsubscribedPublish` `EventId 1005`).

---

## 2. Architecture & Design

> For final Schema v6 DDL (`BindingKey`, `[sb].[fn_MatchRoutingKey]`, T-SQL `51012`), C# 14 `extension(ConsumeContext)` `RoutingKey`, `HeaderMatchMode`, `AlternateEndpointsByMessageType`, `ITestHarness` parity, and EventIds `1014`–`1019`, see [`./11/README.md`](./11/README.md).

1. **Additive Wire & Context Fields:**
   - `SendContext`: `public string? RoutingKey { get; set; }`
   - `MessageEnvelope`: `public string? RoutingKey { get; init; }`
   - `ConsumeContext.RoutingKey` (C# 14 extension property via `ConsumeContextRoutingExtensions`)
   - `OutgoingMessage` (`broker.proto`): `string routing_key = 5;`
2. **Extended `[sb].[Subscriptions]` Schema (Schema v6):**
   - Adds `[BindingKey] NVARCHAR(64) NOT NULL DEFAULT (N'')`, `[RoutingKeyPattern] NVARCHAR(256) NULL`, `[HeaderFiltersJson] NVARCHAR(MAX) NULL`, and `[MatchAllHeaders] BIT NOT NULL DEFAULT (1)`, with composite PK `([MessageType], [SubscriberService], [BindingKey])`.
   - One endpoint can register multiple distinct routing-key/header bindings for the same message type URN (deduplicated strictly by `SubscriberService` before multicast `SEND` so an endpoint matching 2 bindings receives **exactly 1** copy).
3. **Pure Linear-Time Topic & Header Matcher (`SubscriptionRouteMatcher`):**
   - AMQP-compatible dot-delimited segment matching:
     - `*` matches exactly 1 segment,
     - `#` matches 0 or more segments.
   - Header filter evaluation (`HeaderMatchMode.All` / `HeaderMatchMode.Any`, case-insensitive keys, exact case-sensitive values).
   - Zero regex backtracking risks (iterative two-pointer segment matching with bounded segment count — immune to ReDoS).
4. **Alternate Endpoints (`AlternateEndpoint` / `AlternateEndpointsByMessageType`):**
   - Configurable globally on `SqlServerTransportOptions.AlternateEndpoint` or per message type URN via `AlternateEndpointsByMessageType` (and mirrored on `TestHarnessOptions`).
   - When `SubscriptionRegistry` resolves `0` matching subscribers (after URN + routing key + header filters), forward the envelope to the configured alternate endpoint with `sb-alternate-reason = "no-matching-subscribers"` and `sb-alternate-endpoint = <name>`, guarded against loops.

---

## 3. Public API Changes

- `SendContext.RoutingKey`, `MessageEnvelope.RoutingKey`, `RecurringScheduleOptions.RoutingKey`, and C# 14 `ConsumeContext.RoutingKey`.
- `HeaderMatchMode`, `RoutingKeyValidator`, `SubscriptionBinding`, `SubscriptionBindingKey`, and `SubscriptionRouteMatcher` (`ServiceBroker.Net.Protocol`).
- Endpoint subscription binding methods on `IReceiveEndpointConfigurator`:
  - `BindRoutingKey<TMessage>(string pattern)`
  - `BindHeaders<TMessage>(IEnumerable<KeyValuePair<string, string>> requiredHeaders, HeaderMatchMode matchMode = HeaderMatchMode.All)`
  - `Bind<TMessage>(Action<ISubscriptionBindingConfigurator> configure)`
- Additive `BindingKey`, `RoutingKeyPattern`, `HeaderFilters`, and `MatchAllHeaders` on `SubscriptionDto` (`Management`) + displayed in the Monitoring WebUI Subscriptions tab.
- Optional `SqlServerTransportOptions.AlternateEndpoint`, `AlternateEndpointsByMessageType`, and `BindFrom(IConfiguration)`.

---

## 4. Implementation Waves (Completed)

1. **Wave 1 — Contracts, Proto & Pure Matcher:** Additive `RoutingKey`, `broker.proto` fields, `HeaderMatchMode`, `RoutingKeyValidator`, `SubscriptionBindingKey`, `SubscriptionBinding`, and linear-time `SubscriptionRouteMatcher`.
2. **Wave 2 — Schema v6, Store, Registry & Alternate Routing:** `[sb].[Subscriptions]` v5 -> v6 upgrade, `[sb].[fn_MatchRoutingKey]`, `[sb].[sp_Send]`/`[sb].[sp_Publish]` updates (`THROW 51012`), `AlternateEndpoint`, deduplicated multicast dispatch, and EventIds `1014`–`1019`.
3. **Wave 3 — Client Binding API & `ITestHarness` Parity:** `BindRoutingKey<T>`, `BindHeaders<T>`, `Bind<T>`, propagation across all publish/schedule/outbox/saga paths, and zero-Docker `ITestHarness` parity.
4. **Wave 4 — Management API, WebUI, SQL Integration & Live Browser E2E:** `BindingKey`-scoped subscription retirement, 7-column Subscriptions tab, `Alternate` badge, SQL Server 2022 integration tests, and headed Chrome DevTools MCP E2E verification.
5. **Wave 5 — Docs, Package READMEs, Release Gate & Dual Review:** Documentation updates, NuGet-safe package READMEs, full Release + 7-package validation, dual read-only review, and roadmap closure.

---

## 5. Risks & Guardrails

- **ReDoS Prevention:** Never compile user wildcard strings into `Regex`; use deterministic dot-segment iterative matching.
- **Duplicate Delivery Prevention:** If endpoint `billing` matches both `orders.*` and `orders.#`, `MulticastPublishEndpoint` and `[sb].[sp_Publish]` deduplicate by `SubscriberService` before issuing multicast `SEND`.
- **Backward Compatibility:** `NULL` `RoutingKeyPattern` and `NULL` `HeaderFiltersJson` (`BindingKey = ""`) match unconditionally (100% compatible with existing subscriptions).

---

## 6. Verification & Test Matrix

| Layer | Tests |
| :--- | :--- |
| **Unit** | `*`, `#`, leading/trailing/consecutive wildcards, empty routing key, case sensitivity, `All` vs. `Any` headers, ReDoS adversarial patterns, duplicate target deduplication, `ITestHarness` parity. |
| **Integration (SQL Server)** | Topic fan-out across overlapping patterns with zero duplicates; `[sb].[sp_Publish]` wildcard + header matching + `THROW 51012`; unmatched publish lands in `AlternateEndpoint` with `sb-alternate-reason`; Schema v5 -> v6 upgrade; `ValidateOnly`; legacy `NULL`-filter subscriptions keep receiving all events. |
