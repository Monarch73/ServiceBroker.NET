# Wave 4 — Documentation & README Updates

## Goal

Update all user-facing READMEs, reliability specification, and operations runbook to document Feature #12 (`IConsumer<Batch<T>>`), opt-in pipelined batch delivery, credit/worker/transaction-log sizing guidance, OpenTelemetry batch span links and histograms, and `ITestHarness` batch testing.

> **Legal / Trademark Guardrail:** Zero third-party broker or framework trademarks in any added or updated text. Frame everything positively around ServiceBroker.NET's own MIT-licensed architecture.

---

## 1. Files to Update (6)

1. **`README.md`:**
   - Add Batch Consumers (`IConsumer<Batch<T>>`) to Core Technical Capabilities and include a concise `ConfigureBatchConsumer<TConsumer, TMessage>(...)` snippet.
   - Note that `CurrentSchemaVersion` remains `3` (zero SQL schema or WebUI changes) and reference the opt-in `allow_pipelined_batch_delivery` stream flag.
2. **`src/ServiceBroker.Net.Abstractions/README.md`:**
   - Document `Batch<TMessage>`, `BatchCompletionMode`, `BatchOptions`, `DefaultMessageTypeNameFormatter.IsClosedGenericBatchType`, `ServiceBrokerDiagnostics.StartClientBatchConsumeActivity` (up to `128` `ActivityLink`s), and `servicebroker.batch.size` / `servicebroker.batch.process.duration` histograms.
3. **`src/ServiceBroker.Net.Client/README.md`:**
   - Document `ConfigureBatchConsumer<TConsumer, TMessage>(...)`, automatic `IConsumer<Batch<T>>` discovery via `AddConsumer`/`AddConsumers`/`ConfigureEndpoints`/`ConsumerDefinition<T>`, validation & mixing rules, flush triggers (`MessageLimit`, `TimeLimit`, `Shutdown`), outgoing buffer semantics (item vs. batch context attached to last item `DeliveryAck`), pre-batch isolation, `KillSwitch`/`Fault<T>`/observer interop, and `ClientLogEventIds` `8001`–`8003`.
4. **`src/ServiceBroker.Net.Testing/README.md`:**
   - Document testing `IConsumer<Batch<T>>` with `ITestHarness`, `TestHarnessOptions.MaxClientCreditsPerStream`, `ManualTimeProvider` `TimeLimit` flush, `harness.Consumed.SelectAsync<Batch<T>>()` / `SelectAsync<T>()`, and `PartitionKey` FIFO pipelining.
5. **`docs/spec/08-reliability.md`:**
   - Document batch delivery lease heartbeating, pre-batch per-item isolation, opt-in pipelined `RECEIVE` transaction semantics (`SAVE TRANSACTION sb_msg_i`, full rollback on disconnect/lease expiry), Tier 1 retry + per-item Tier 2/4 terminal settlement, and `KillSwitch` batch credit accounting.
6. **`docs/operations-runbook.md`:**
   - Add operational sizing and troubleshooting guidance covering `MaxClientCreditsPerStream`, `MaxTotalSqlReceiveWorkers`, `TimeLimit` vs. SQL transaction log hold time (keep `TimeLimit <= 5s`), `ClientLogEventIds` `8001`–`8003`, and `servicebroker.batch.size` / `servicebroker.batch.process.duration` monitoring.

---

## 2. Verification Gate

1. Run a deterministic PowerShell check across all 6 modified Markdown files verifying:
   - Pure UTF-8 without BOM, pure LF (`\n`, zero CRLF), single trailing LF, zero trailing whitespace.
   - Zero broken relative file links.
   - Zero third-party broker/framework trademark occurrences in added diff lines.
2. Confirm `dotnet --version` starts with `10.`.
3. `dotnet format --verify-no-changes --no-restore`
4. `dotnet build --no-restore` (`0 Warning(s), 0 Error(s)`).
