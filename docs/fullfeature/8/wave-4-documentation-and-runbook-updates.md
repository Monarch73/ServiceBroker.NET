# Wave 4 — Documentation, Runbook & `README.md` Updates

## Goal

Update repository and package documentation so selective DLQ inspection/replay/purge, scan limits, `sb-dlq-replay-count`, `DeadLetterQueueEntryKey`, and custom `DeadLetterEndpoint` error routing are accurately documented with pure LF line endings and zero broken relative links.

---

## Files to Modify (5)

### 1. [`README.md`](../../../README.md) (root)
- Update the Management API summary table:
  - `GET /api/v1/endpoints/{name}/dlq` optional query filters (`messageType`, `reason`, `olderThanUtc`, `newerThanUtc`, `originalEndpoint`) plus `scannedCount`/`hasMore`.
  - Selective `POST /api/v1/endpoints/{name}/dlq/replay` with optional filters and `targetEndpoint`.
  - Selective `DELETE /api/v1/endpoints/{name}/dlq` with `messageIds` and `queueEntryKeys` (including corrupt rows).
- Add environment variables to the configuration table:
  - `ServiceBroker__Management__MaxDeadLetterScanCount` (default `5000`)
  - `ServiceBroker__Management__MaxDeadLetterScanBytes` (default `67108864`)
- Add a concise **Selective DLQ Operations & Custom Error Routing (`DeadLetterEndpoint`)** subsection showing JSON config for `Endpoints` / `EndpointRoutes` and `curl` examples (filtered peek, selective replay with `targetEndpoint`, selective purge with `queueEntryKeys`).

### 2. [`src/ServiceBroker.Net.Abstractions/README.md`](../../../src/ServiceBroker.Net.Abstractions/README.md)
- Document `ServiceBrokerHeaders.DeadLetterReplayCount` (`"sb-dlq-replay-count"`).
- Document `DeadLetterQueueEntryKey`.
- Document the additive selective DLQ request/response DTO properties (`DeadLetterPeekResponse`, `DeadLetterReplayRequest`, `DeadLetterReplayResponse`, `DeadLetterPurgeRequest`, `DeadLetterPurgeResponse`) and `EndpointDiagnosticsDto.DeadLetterEndpoint`.

### 3. [`docs/spec/08-reliability.md`](../../spec/08-reliability.md)
- Update **§5 (Tier 4: Native Dead-Letter Queue Strategy)** to document:
  - Custom `DeadLetterEndpoint` routing to the target endpoint's paired native DLQ service (`//prefix/services/{target}/dlq`, preserving `OriginalEndpoint`).
  - Cycle/target validation (`DeadLetterRoutingValidator`).
  - Selective peek/replay/purge, zero-match pre-flight short-circuit (SQL `POISON_MESSAGE_HANDLING` safety), `sb-dlq-replay-count`, and `MaxDeadLetterScanCount` / `MaxDeadLetterScanBytes`.
- Add `EventId 3003` (`MessageDeadLetteredToCustomEndpoint`) to **§8**.
- Normalize LF line endings (`\n`, trailing LF, zero CRLF).

### 4. [`docs/spec/adr/ADR-012.md`](../../spec/adr/ADR-012.md)
- Add a concise Feature #08 note under operational actions covering selective DLQ filtering, `TargetEndpoint` override, corrupt-entry purging via `QueueEntryKeys`, enriched sanitized audit targets (`EventId 6106`), and WebUI checkbox selection under strict SHA-256 script-hash CSP.

### 5. [`docs/operations-runbook.md`](../../operations-runbook.md)
- Update **§5.2 (Dead-Letter Queue Replay & Purge)** with concrete operator workflows:
  - Filtered peek (`messageType`, `reason`, `originalEndpoint`, `newerThanUtc`, `olderThanUtc`).
  - Selective replay and `targetEndpoint` override (plus default replay back to `OriginalEndpoint` from a shared `DeadLetterEndpoint`).
  - Corrupt-entry purge (`reason: "DeserializationFailed"` and `queueEntryKeys`).
  - Custom `DeadLetterEndpoint` configuration and troubleshooting notes.
- Normalize LF line endings (`\n`, trailing LF, zero CRLF).

---

## Deterministic Gate (Wave 4)

1. Verify UTF-8 without BOM, pure LF (`\n`, zero CRLF), trailing LF, zero trailing whitespace, and zero broken relative markdown links across all modified `.md` files.
2. Confirm `dotnet --version` starts with `10.`.
3. `dotnet format --verify-no-changes --no-restore`
4. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`)
