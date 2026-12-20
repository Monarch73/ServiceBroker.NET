# 15 — Claim Check / Large Payload Offloading (`MessageData<T>`)

| Field | Value |
| :--- | :--- |
| **Priority** | **#15** (`v2.3` Workflows & Advanced Routing) |
| **Estimated Adoption Multiplier** | **6 / 10** — Essential for services passing large documents, media references, or oversized JSON blobs exceeding `MaxMessageSizeBytes` (4 MiB) without bloating SQL Server queues, transaction logs, or gRPC frames. |
| **Relative Effort** | `M` |
| **Target Projects / Packages** | `ServiceBroker.Net.Abstractions`, `ServiceBroker.Net.Client`, plus separate optional provider packages (`ServiceBroker.Net.MessageData.AzureBlob`, `ServiceBroker.Net.MessageData.S3`, and built-in `FileSystem` / `InMemory` in `Client` or `MessageData.FileSystem`). |
| **Dependencies** | None |
| **Breaking-Change Risk** | Low (purely additive interfaces and middleware filters; zero changes to `ServiceBroker.Net.Service` or `protos`). |

---

## 1. Problem & RabbitMQ / MassTransit Parity Gap

SQL Server Service Broker queues and gRPC streams are optimized for small-to-medium messages (`MaxMessageSizeBytes` defaults to `4 MiB`). Sending 50 MiB PDFs or dataset snapshots inline bloats SQL Server data files, backups, and memory buffers. MassTransit solves this with **`MessageData<T>`** (the Claim Check pattern), storing large blobs externally (Azure Blob, S3, file share) and sending only a lightweight URI + hash inside the message envelope.

---

## 2. Architecture & Design

1. **Core Abstractions (`ServiceBroker.Net.Abstractions` — zero cloud SDK deps!):**
   - `public interface IMessageDataRepository`
     - `Task<Uri> PutAsync(Stream stream, TimeSpan? timeToLive = null, CancellationToken ct = default)`
     - `Task<Stream> GetAsync(Uri address, CancellationToken ct = default)`
     - `Task DeleteAsync(Uri address, CancellationToken ct = default)`
   - `public sealed record MessageData<T>(Uri Address, long? Length = null, string? ContentType = null, string? Sha256 = null)` with lazy/cached `Value` resolution via `IMessageDataResolver`.
2. **Automatic Send/Publish & Consume Filters (`ServiceBroker.Net.Client`):**
   - **`UseMessageData(IMessageDataRepository repository, Action<MessageDataOptions>? configure = null)`:**
     - **Explicit mode:** Properties typed as `MessageData<T>` upload on send and lazily resolve on consume.
     - **Transparent inline-threshold mode (optional):** If a serialized `MessageEnvelope` payload exceeds `InlineThresholdBytes` (e.g., `256 KiB`), upload the raw UTF-8 payload to `IMessageDataRepository`, replace the body with a tiny claim-check stub + header `sb-claim-check-uri`, and transparently re-hydrate on consume before deserialization!
3. **Integrity & Security:**
   - Attach optional `Sha256` digest verified on download so tampered/corrupted blobs fail fast into DLQ (`MessageSerializationException` / integrity error).
   - Restrict allowed URI schemes/hosts in `IMessageDataRepository` to prevent **SSRF** when downloading claim-check URIs.
4. **Separate Cloud Provider Packages:**
   - `FileSystemMessageDataRepository` (local/NFS shares, path-traversal hardened) + `InMemoryMessageDataRepository` (for `ITestHarness`).
   - `ServiceBroker.Net.MessageData.AzureBlob` (depends on `Azure.Storage.Blobs`).
   - `ServiceBroker.Net.MessageData.S3` (depends on `AWSSDK.S3`).

---

## 3. Ordered Implementation Waves

1. **Wave 1 — Core Interfaces (`Abstractions`):**
   - Add `IMessageDataRepository`, `MessageData<T>`, `MessageDataOptions`, and `sb-claim-check-*` header constants in `ServiceBrokerHeaders`.
2. **Wave 2 — Client Filters & Local/In-Memory Repositories (`Client`):**
   - Implement `ClaimCheckSendFilter` / `ClaimCheckPublishFilter` / `ClaimCheckConsumeFilter` (with SHA-256 verification and `InlineThresholdBytes`).
   - Implement `FileSystemMessageDataRepository` (path-traversal guarded) and `InMemoryMessageDataRepository`.
3. **Wave 3 — Cloud Provider Packages:**
   - Add `src/ServiceBroker.Net.MessageData.AzureBlob` and `src/ServiceBroker.Net.MessageData.S3` (separate `.csproj`s so `Client` stays lean).
4. **Wave 4 — Tests & Review:**
   - Unit tests for threshold offloading, round-trip hydration, SHA-256 mismatch rejection, SSRF/path-traversal rejection, and TTL metadata propagation.

---

## 4. Risks & Guardrails

- **Orphaned Blobs on Send Failure:** If uploading succeeds and gRPC `Send` fails terminally, attempt best-effort `DeleteAsync(uri)` and rely on bucket/container lifecycle rules aligned with `ExpiresAt` + grace window.
- **SSRF / Path Traversal:** Never blindly fetch arbitrary `http://` URIs from `sb-claim-check-uri`; `IMessageDataRepository` MUST validate scheme, bucket/container prefix, or base directory before reading.
- **Keep `Client` Dependency-Free:** Never add `Azure.Storage.Blobs` or `AWSSDK.S3` to `Abstractions` or `Client`.

---

## 5. Verification & Test Matrix

| Layer | Tests |
| :--- | :--- |
| **Unit** | Payload below threshold sent inline; payload above threshold offloaded & transparently re-hydrated; SHA-256 tampering throws; path-traversal `../../etc/passwd` rejected; `MessageData<string>`/`byte[]` explicit properties; `Send` failure triggers cleanup delete. |
| **Integration** | 10 MiB payload sent through `ServiceBroker.Net.Service` configured with default 4 MiB `MaxMessageSizeBytes` succeeds seamlessly via `FileSystemMessageDataRepository`. |
