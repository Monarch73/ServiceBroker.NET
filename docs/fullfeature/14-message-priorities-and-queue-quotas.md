# 14 — Message Priorities & Queue Quotas / Overflow Policies

| Field | Value |
| :--- | :--- |
| **Priority** | **#14** (`v2.3` Workflows & Advanced Routing) |
| **Estimated Adoption Multiplier** | **6 / 10** — Valuable for mixed-SLA queues (urgent payment webhooks jumping ahead of bulk backfill jobs) and protecting SQL Server disk from runaway producers (`x-max-length`). |
| **Relative Effort** | `M` |
| **Target Projects / Packages** | `ServiceBroker.Net.Abstractions`, `ServiceBroker.Net.Client`, `ServiceBroker.Net.Service`, `protos/servicebroker/v1/broker.proto`. |
| **Dependencies** | None |
| **Breaking-Change Risk** | Low (additive optional priority property & quota config; default behavior unchanged). |

---

## 1. Problem & RabbitMQ / MassTransit Parity Gap

RabbitMQ supports:
- **`x-max-priority`:** Higher-priority messages overtake lower-priority queued messages.
- **`x-max-length` / `x-max-length-bytes` / `x-overflow`:** Caps queue growth (`drop-head` or `reject-publish`) so a stalled consumer cannot fill the broker's disk.

Ironically, **SQL Server Service Broker natively supports `CREATE BROKER PRIORITY`**, yet ServiceBroker.NET does not currently expose it or enforce queue depth/byte quotas.

---

## 2. Architecture & SQL Service Broker Design

### 2.1 Native Message Priorities (`CREATE BROKER PRIORITY`)
SQL Server Service Broker assigns priority `1` (lowest) to `10` (highest, default `5`) **per conversation** matching `(CONTRACT_NAME, LOCAL_SERVICE_NAME, REMOTE_SERVICE_NAME)`:
1. **Priority Bands:** Support configurable priority levels (default 3 bands: `Low = 2`, `Normal = 5`, `High = 9`, or full `1..10` opt-in) via dedicated Service Broker contracts:
   - `//servicebroker.net/v1/contracts/default/p{level}`
   - `CREATE BROKER PRIORITY [sb_prio_{endpoint}_p{level}] FOR CONVERSATION SET (CONTRACT_NAME = ..., LOCAL_SERVICE_NAME = ANY, REMOTE_SERVICE_NAME = ..., PRIORITY_LEVEL = {level});`
2. **Database Option Check:** Detect `sys.databases.is_honor_broker_priority_on`.
   - When `HONOR_BROKER_PRIORITY = ON`, `WAITFOR (RECEIVE)` natively dequeues higher-priority conversations first — **zero custom sorting or polling tables!**
   - Emit clear startup `Warning` (or fail-fast when `RequireBrokerPriority = true`) if priorities are configured while `HONOR_BROKER_PRIORITY = OFF`.
3. **Dialog Pool Tagging:** Partition pooled dialogs per `(targetService, priorityBand, slotIndex)` so urgent messages never share a conversation with low-priority backfill (avoiding head-of-line blocking within the same dialog!).

### 2.2 Queue Quotas & Overflow Policies
Configure per endpoint in `EndpointTopologyDefinition`:
- `int? MaxQueueLength` (message count cap)
- `long? MaxQueueBytes` (approximate queued payload byte cap)
- `QueueOverflowPolicy OverflowPolicy` (`RejectPublish` [default] or `DropHead`)
- Check cached/fresh queue depth via `IBrokerCatalogStore` (fast `sys.partitions` `row_count` lookup — zero `COUNT(*)` queue scans!) before `Send`/`Publish`:
  - `RejectPublish`: return gRPC `StatusCode.ResourceExhausted` so producers apply backpressure/retry.
  - `DropHead`: dequeue oldest item to DLQ (`DeadLetterReason.QueueOverflow`) and enqueue the new item.

---

## 3. Public API & Proto Changes

- `SendContext`: `public byte? Priority { get; set; }` (validated `1..10`, `null` = default `5`).
- `MessageEnvelope`: `public byte? Priority { get; init; }`.
- `OutgoingMessage` (`broker.proto`): `int32 priority = 6;` (`0` = unspecified/default `5`).
- `EndpointTopologyDefinition` / `Management`:
  - `MaxQueueLength`, `MaxQueueBytes`, `OverflowPolicy`, `EnableBrokerPriority`.
  - Expose quota utilization % in `EndpointDiagnosticsDto` and WebUI.

---

## 4. Ordered Implementation Waves

1. **Wave 1 — Contracts, Proto & Options:**
   - Add `Priority` (`1..10`) to `SendContext`, `MessageEnvelope`, `broker.proto`, and quota fields to `EndpointTopologyDefinition`.
2. **Wave 2 — `CREATE BROKER PRIORITY` DDL & Dialog Pool Partitioning (`Service`):**
   - Emit priority contracts + `CREATE BROKER PRIORITY` statements in `TopologyProvisioner` & `TopologyScriptGenerator` (plus `ValidateOnly` checks for `is_honor_broker_priority_on`).
   - Key `DialogPoolManager` slots by priority band when enabled.
3. **Wave 3 — Fast Quota Guard & Overflow Policies (`Service`):**
   - Add `sys.partitions` depth/byte reader in `SqlBrokerCatalogReader` (`Persistence`).
   - Enforce `RejectPublish` (`ResourceExhausted`) and `DropHead` inside `BrokerEngine` / dispatch path.
4. **Wave 4 — Tests & Review:**
   - Unit + real SQL Server integration test (enable `HONOR_BROKER_PRIORITY ON` in Testcontainers) verifying `High` overtakes 50 queued `Low` messages; quota tests verifying `ResourceExhausted` and `DropHead` DLQ archival.

---

## 5. Risks & Guardrails

- **Dialog Pool Multiplication:** Default to 3 priority bands (`Low`, `Normal`, `High`) instead of 10 so `DialogPoolSize × Bands` does not inflate `sys.conversation_endpoints` unnecessarily.
- **`PartitionKey` Ordering vs. Priority:** Document explicitly that strict FIFO `PartitionKey` ordering applies *within the same priority band*; mixing priorities for the same `PartitionKey` allows higher-priority items to jump ahead.
- **Database Prerequisite:** `ALTER DATABASE ... SET HONOR_BROKER_PRIORITY ON` requires DBA privileges; never silently alter database options in `ValidateOnly` or `Production`.

---

## 6. Verification & Test Matrix

| Layer | Tests |
| :--- | :--- |
| **Unit** | Priority range validation (`1..10`), band mapping, `TopologyScriptGenerator` emits valid `CREATE BROKER PRIORITY`, `RejectPublish` vs. `DropHead` quota decisions. |
| **Integration (SQL Server)** | With `HONOR_BROKER_PRIORITY ON`, enqueue 30 `Low` then 5 `High` before consumer connects → all 5 `High` arrive first; quota cap rejects send #11 with `ResourceExhausted`. |
