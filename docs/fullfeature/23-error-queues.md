# 23 — Error Queues & Resend from the WebUI

| Field | Value |
| :--- | :--- |
| **Status** | Planned (idea, not specified in detail yet) |
| **Priority** | **#23** (`v6.x` Adoption & Ecosystem) |
| **Estimated Adoption Multiplier** | **7 / 10** (first estimate) — Teams coming from other `.NET` messaging frameworks expect one place where every failed message waits until an operator resends or deletes it. |
| **Relative Effort** | `M` |
| **Target Projects / Packages** | `ServiceBroker.Net.Abstractions` (`Protocol`, `Management`), `ServiceBroker.Net.Service` (`Topology`, `Persistence`, `Broker`, `Management`, `WebUi`), `ServiceBroker.Net.Testing`, `docs/`. |
| **Dependencies** | [`03-message-scheduling.md`](./03-message-scheduling.md), [`06-authenticated-management-and-rbac.md`](./06-authenticated-management-and-rbac.md), [`08-selective-dlq-and-error-routing.md`](./08-selective-dlq-and-error-routing.md) |
| **Breaking-Change Risk** | Low to medium (new system queue and schema version; failed scheduled messages move from a table to a queue). |

---

## 1. Problem & Ecosystem Adoption Gap

Established `.NET` messaging frameworks move a message that finally failed to an error queue next to the endpoint queue (`{endpoint}_error`). Nothing consumes that queue. The message waits there until someone moves it back or deletes it.

ServiceBroker.NET already has most of this:

| Expected | Today |
| :--- | :--- |
| One error queue per endpoint | Yes: `[sb].[q_{endpoint}_dlq]` |
| Not consumed automatically | Yes |
| Error details stored with the message | Yes: `DeadLetterEnvelope` (`Reason`, `Fault`, original endpoint and envelope) |
| Resend selected messages from the WebUI | Yes: "Replay Selected" |
| Resend all messages from the WebUI | No: "Replay Up To 50" (the API accepts up to 500 per request) |
| Error queue for messages without an existing endpoint | **No** |

The gaps:

1. **Messages without an endpoint have no error queue.** If the target endpoint of a one-time scheduled message is missing when it is due, the message is kept in `[sb].[ScheduledMessages]` with `Status = Failed`. The same happens to a delayed retry when both the endpoint and its DLQ are gone. The WebUI can only show and delete these messages.
2. **The reason is only in the log** (`EventId 2017` and `2021`), not in the list.
3. **"Replay all" is missing.** Operators have to click once per 50 messages.
4. **One oversized message stops a replay.** Messages with a missing target are skipped, but a replay is still one SQL transaction. If one message exceeds `MaxMessageSizeBytes` because of the added replay headers, the whole request fails with `400` and nothing is sent. The error does not name the message.
5. **Many messages for missing endpoints block the ones behind them.** A replay only looks at the first `MaxDeadLetterScanCount` messages (default `5000`) or `MaxDeadLetterScanBytes` (default `64 MiB`). If all of them belong to missing endpoints, the request fails with `404`, and messages behind them that could be sent are not reached. Today an operator has to delete those messages or create the endpoint again first.

---

## 2. Goal

An operator can see every failed message in the WebUI, including why it failed, and can resend **all of them at once** or **only the selected ones**.

---

## 3. Proposed Design

### 3.1 Central Error Queue for Messages Without an Endpoint
- Add one system queue `[sb].[q_error]` with its own service. It always exists, and nothing consumes it automatically.
- Failed one-time scheduled messages and delayed retries without a surviving endpoint or DLQ go there, wrapped in a `DeadLetterEnvelope`. The envelope already carries the reason and the error details, so no new table column is needed.
- Extend `DeadLetterEnvelope` with optional fields for the operation kind (`Send` or `Publish`), the message types and the partition key, so an event is **published** again and not sent to a single endpoint.
- Add the missing `DeadLetterReason` values, for example `EndpointNotFound`.
- Endpoint DLQs stay as they are. They are the error queues of their endpoints.

**Alternative:** keep the failed rows in `[sb].[ScheduledMessages]`, add a column for the reason and add resend to that page. This is less work and makes it easy to pick single rows, but failed messages stay in two different places with two different mechanisms.

### 3.2 Resend Rules
1. **All** means every failed message that was in the queue when the operator clicked, not only the visible rows. Work in batches and show progress. A message that fails again must not be tried again in the same run.
2. **Each message has its own result.** A message that cannot be sent, for example because its target is missing or it is too large, stays in the error queue with its new reason and is named in the response. All others are sent.
3. **No loss and no duplicates.** Removing the message from the error queue and sending it happen in one SQL transaction. Two operators who click at the same time must not send a message twice.
4. **Same message, clean retry state.** Keep the `MessageId`, reset `sb-redelivery-count` and increase `sb-dlq-replay-count`, as DLQ replay does today.
5. **Nothing disappears.** An event that no subscriber and no alternate endpoint would receive stays in the error queue.

### 3.3 Management API & WebUI
- Offer the same operations for the central error queue as for a DLQ: list with filters, replay and purge.
- One "Error Queues" page lists the central queue and all endpoint DLQs with their depth. It has **Resend Selected**, **Resend All**, **Delete Selected** and **Delete All**, and shows the reason for each message.
- The response reports sent and failed messages, including the reason for each failure.
- Resending requires the `Operator` role, is blocked in `ReadOnlyMode` and is written to the audit log.

---

## 4. Ordered Implementation Waves

1. **Wave 1 — Contracts & Topology:** envelope fields, reasons, DTOs, new queue and service in `AutoCreate`, `ValidateOnly` and `TopologyScriptGenerator` including least-privilege grants, new schema version.
2. **Wave 2 — Routing:** `ScheduledMessageWorker` and `DelayedRetryWorker` write to the central error queue instead of `MarkFailedAsync`.
3. **Wave 3 — Resend:** results per message, "all" in batches, events published again, same rules for endpoint DLQs.
4. **Wave 4 — Management API & WebUI:** endpoints, page, roles, read-only mode, audit log, metrics.
5. **Wave 5 — Tests, Docs & Dual Review.**

---

## 5. Risks & Guardrails

- **Queue shutdown by SQL Server:** DLQ and system queues run with `POISON_MESSAGE_HANDLING (STATUS = ON)`. Five rollbacks in a row disable the queue. A failing resend must therefore not roll back the `RECEIVE` again and again; roll back to a savepoint per message instead.
- **Deadlocks:** a resend with several targets must take its dialogs in the same fixed order as all other sends.
- **Selecting single messages:** a Service Broker queue can only be read in order. Reuse the bounded scan of Feature `08` (`MaxDeadLetterScanCount`, `MaxDeadLetterScanBytes`), but continue behind messages that cannot be sent, so they do not block the others.
- **Large messages:** the error envelope is bigger than the original message. A message close to the size limit must still fit.
- **Name conflict:** an endpoint called `error` would use the same queue name. Reserve the name or choose a different one.
- **Unnoticed growth:** nothing consumes the queue, so show its depth in the overview and offer a metric for alerts.

---

## 6. Verification & Test Matrix

| Layer | Tests |
| :--- | :--- |
| **Unit** | Envelope with the new optional fields; reasons; roles, read-only mode and audit entry; topology script contains queue, service and grants. |
| **Integration (SQL Server)** | A scheduled message for a missing endpoint lands in the central error queue with its reason; after the endpoint is created, resending delivers it once; "all" with more than 500 messages; mix of good and still failing messages; two parallel resends send nothing twice; event without a receiver stays; repeated failing resends do not disable the queue; one oversized message does not stop the others and is named in the response; messages behind more than `MaxDeadLetterScanCount` messages for a missing endpoint are still sent. |
| **WebUI** | Resend selected and all, progress and result message, buttons hidden or disabled without the role or in read-only mode. |

---

## 7. Open Questions

1. Central error queue (recommended) or failed rows in the table (section 3.1)?
2. Should failed runs of recurring schedules be kept as well? Today they are only logged (`EventId 2018`) and the next run is planned.
3. Should old messages in error queues be deleted automatically after some time?
4. Should the WebUI use "Error Queue" instead of "Dead-Letter Queue" everywhere?
