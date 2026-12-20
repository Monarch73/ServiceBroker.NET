# 11 — Topic Wildcard Routing Keys, Header Routing & Alternate Exchanges

| Field | Value |
| :--- | :--- |
| **Priority** | **#11** (`v2.3` Workflows & Advanced Routing) |
| **Estimated Adoption Multiplier** | **7 / 10** — Important for teams migrating directly from RabbitMQ topic (`orders.eu.*`, `audit.#`) and headers exchanges with fine-grained event routing rules. |
| **Relative Effort** | `M–L` |
| **Target Projects / Packages** | `ServiceBroker.Net.Abstractions`, `ServiceBroker.Net.Client`, `ServiceBroker.Net.Service`, `protos/servicebroker/v1/broker.proto`. |
| **Dependencies** | None |
| **Breaking-Change Risk** | Low (additive optional `RoutingKey` and filter columns; empty filter matches all messages of that URN exactly as today). |

---

## 1. Problem & RabbitMQ / MassTransit Parity Gap

ServiceBroker.NET currently routes `PublishAsync` strictly by exact or polymorphic message type URN. Teams moving from RabbitMQ often rely on:
- **Topic exchanges:** Wildcard routing keys (`orders.eu.created`, subscribed as `orders.eu.*` or `orders.#`).
- **Headers exchanges:** Match on message headers (e.g., `x-region = eu` AND `x-tier = vip`).
- **Alternate exchanges:** Route unroutable publishes (zero matching subscribers) to a fallback endpoint instead of silently dropping them (today `BrokerEngine` only logs `UnsubscribedPublish` `EventId 1005`).

---

## 2. Architecture & Design

1. **Additive Wire & Context Fields:**
   - `SendContext`: `public string? RoutingKey { get; set; }`
   - `MessageEnvelope`: `public string? RoutingKey { get; init; }`
   - `OutgoingMessage` (`broker.proto`): `string routing_key = 5;`
2. **Extended `[sb].[Subscriptions]` Schema:**
   - Add nullable columns `RoutingKeyPattern nvarchar(256) NULL` and `HeaderFiltersJson nvarchar(max) NULL` (plus `MatchAllHeaders bit NOT NULL DEFAULT 1`).
   - Update unique constraint carefully so one endpoint can register multiple distinct routing-key/header bindings for the same message type URN (deduplicate target endpoint handles before multicast `SEND` so an endpoint matching 2 bindings receives **exactly 1** copy!).
3. **Pure Compiled Topic & Header Matcher (`SubscriptionRouteMatcher`):**
   - AMQP-compatible dot-delimited segment matching:
     - `*` matches exactly 1 segment,
     - `#` matches 0 or more segments.
   - Header filter evaluation (`All` / `Any` exact case-insensitive match).
   - Zero regex backtracking risks (linear segment-array matching with bounded segment count — immune to ReDoS).
4. **Alternate Endpoint (`UnroutablePublishEndpoint`):**
   - Configurable globally on `SqlServerTransportOptions.AlternateEndpoint` (or per-message-type route).
   - When `SubscriptionRegistry` resolves `0` matching subscribers (after URN + routing key + header filters), forward the envelope to `AlternateEndpoint` instead of dropping it, tagging `sb-alternate-reason = no-matching-subscribers`.

---

## 3. Public API Changes

- `SendContext.RoutingKey` (`string?`) & `MessageEnvelope.RoutingKey` (`string?`).
- Endpoint subscription binding options (via extension methods on `IReceiveEndpointConfigurator`):
  - `BindRoutingKey<TMessage>(string pattern)`
  - `BindHeaders<TMessage>(IDictionary<string, string> requiredHeaders, bool matchAll = true)`
- Additive `RoutingKeyPattern`, `HeaderFilters`, and `MatchAllHeaders` on `SubscriptionDto` (`Management`) + displayed in WebUI.
- Optional `SqlServerTransportOptions.AlternateEndpoint` (`string?`).

---

## 4. Ordered Implementation Waves

1. **Wave 1 — Contracts, Proto & Pure Matcher:**
   - Add `RoutingKey` to `SendContext`, `MessageEnvelope`, and `broker.proto`.
   - Implement linear-time AMQP `*`/`#` `SubscriptionRouteMatcher` in `Broker/` with exhaustive unit tests.
2. **Wave 2 — Schema Migration, Registry & Multicast Dedup:**
   - Update `[sb].[Subscriptions]` DDL, `ValidateOnly` checks, and `TopologyScriptGenerator`.
   - Update `SqlSubscriptionStore`, `SubscriptionRegistry`, and `MulticastPublishEndpoint` to evaluate routing keys/headers, deduplicate target endpoints, and forward unmatched publishes to `AlternateEndpoint`.
3. **Wave 3 — Client Binding API & Management Visibility:**
   - Add `BindRoutingKey` / `BindHeaders` registration metadata sent on `RegisterEndpoint` (additive repeated binding message in `broker.proto`).
   - Expose patterns/filters in `GET /api/v1/subscriptions` and `WebUi/monitoring.html`.
4. **Wave 4 — Tests & Review:**
   - Unit + SQL Integration + performance benchmark confirming matcher overhead stays negligible for 1,000+ subscriptions.

---

## 5. Risks & Guardrails

- **ReDoS Prevention:** Never compile user wildcard strings into `Regex`; use deterministic dot-segment DP/iterative matcher.
- **Duplicate Delivery Prevention:** If endpoint `billing` matches both `orders.*` and `orders.#`, `MulticastPublishEndpoint` MUST deduplicate by `SubscriberService` before issuing multicast `SEND`.
- **Backward Compatibility:** `NULL` `RoutingKeyPattern` and `NULL` `HeaderFiltersJson` match unconditionally (100% compatible with existing subscriptions).

---

## 6. Verification & Test Matrix

| Layer | Tests |
| :--- | :--- |
| **Unit** | `*`, `#`, leading/trailing/consecutive wildcards, empty routing key, case sensitivity, `matchAll` vs. `matchAny` headers, ReDoS adversarial patterns, duplicate target deduplication. |
| **Integration (SQL Server)** | Topic fan-out across 3 endpoints with overlapping patterns delivers exact expected subsets (zero duplicates); unmatched publish lands in `AlternateEndpoint` with header `sb-alternate-reason`; legacy `NULL`-filter subscriptions keep receiving all events. |
