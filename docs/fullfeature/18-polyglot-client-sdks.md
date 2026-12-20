# 18 — Polyglot Client SDKs (TypeScript/Node.js, Python, Go)

| Field | Value |
| :--- | :--- |
| **Priority** | **#18** (`v3.0` Scale, Isolation & Polyglot) |
| **Estimated Adoption Multiplier** | **5 / 10** — Unlocks mixed-language microservices (Node/TS BFFs, Python ML/data workers, Go edge services), though most initial ServiceBroker.NET adopters are `.NET`-first shops. |
| **Relative Effort** | `XL` |
| **Target Projects / Packages** | `protos/servicebroker/v1/broker.proto`, wire conformance spec + test suite using `ServiceBroker.Net.TestBench`, and language-specific SDKs (`@servicebroker-net/client`, `servicebroker-net`, `servicebroker-net-go`). |
| **Dependencies** | [`04-grpc-auth-and-endpoint-acls.md`](./04-grpc-auth-and-endpoint-acls.md) (auth headers); recommended after wire fields from [`03`](./03-message-scheduling.md), [`11`](./11-routing-keys-topic-and-header-routing.md), and [`14`](./14-message-priorities-and-queue-quotas.md) stabilize. |
| **Breaking-Change Risk** | Low (strictly additive wire specification + separate SDK packages/repos). |

---

## 1. Problem & RabbitMQ / MassTransit Parity Gap

RabbitMQ's AMQP 0-9-1 protocol has mature official/community clients in practically every language. While **ServiceBroker.NET's wire protocol is already language-neutral** (`proto3` gRPC in [`protos/servicebroker/v1/broker.proto`](../../protos/servicebroker/v1/broker.proto) + canonical UTF-8 JSON `MessageEnvelope` v1.0 with URN message types — zero CLR type names!), only the `.NET 10` client SDK exists today.

---

## 2. Architecture & Wire Conformance Strategy

1. **Formal Wire Conformance Specification (`docs/spec/wire-conformance.md`):**
   - Publish JSON Schema (`message-envelope-v1.schema.json` + `dead-letter-envelope-v1.schema.json`) alongside `broker.proto`.
   - Document exact semantics every SDK must implement:
     - `RegisterEndpoint` on connect & reconnect,
     - `Send` / `SendBatch` / `Publish` / `PublishBatch` / `Request`,
     - Bidirectional `ConsumeStream` (`ConsumeStreamInit`, `GrantCredits`, `DeliveryHeartbeat`, `DeliveryAck` with atomic `downstream_sends` / `downstream_publishes` / `response_envelope_json_utf8`, `DeliveryNack`, `DrainRequest`),
     - Exponential reconnect backoff & graceful drain on `SIGTERM`,
     - W3C `traceparent` / `tracestate` header propagation,
     - Auth headers (`authorization`, `x-sb-api-key`) and `x-sb-vhost` (Feature `16`).
2. **Cross-Language Conformance Suite:**
   - Reuse `ServiceBroker.Net.Service` + `ServiceBroker.Net.TestBench` in Docker CI to run an identical black-box scenario matrix against every SDK:
     - `.NET` producer → `Node/Python/Go` consumer,
     - `Node/Python/Go` producer → `.NET` consumer,
     - Request/Response round-trip & fault propagation,
     - Atomic consume-and-forward commit + rollback,
     - Delayed redelivery, DLQ, and reconnect after broker restart.
3. **Target SDKs (Shipped Incrementally):**
   - **TypeScript / Node.js (`@servicebroker-net/client`):** `@grpc/grpc-js`, full TS types, OpenTelemetry JS integration, `AbortSignal` support.
   - **Python (`servicebroker-net`):** `grpcio` async (`asyncio`), Pydantic/dataclass helpers, OpenTelemetry Python integration (high value for ML/AI workers!).
   - **Go (`github.com/Monarch73/servicebroker-net-go`):** `google.golang.org/grpc`, `context.Context`-native cancellation, structured `slog` logging.

---

## 3. Ordered Implementation Waves

1. **Wave 1 — Wire Contract Freeze & JSON Schemas:**
   - Finalize `broker.proto` additive fields (`03`, `04`, `11`, `14`, `16`) and commit JSON Schemas + `docs/spec/wire-conformance.md`.
   - Optionally publish a `buf` / proto descriptor artifact with release tags.
2. **Wave 2 — Reference Cross-Language Conformance Runner:**
   - Build a Dockerized conformance script verifying interop against `ServiceBroker.Net.Service` + `ServiceBroker.Net.TestBench`.
3. **Wave 3 — TypeScript / Node.js SDK (`@servicebroker-net/client`):**
   - First polyglot SDK covering full Send/Publish/Request/ConsumeStream + auth + OTel.
4. **Wave 4 — Python SDK (`servicebroker-net`) & Go SDK (`servicebroker-net-go`):**
   - Async-first idiomatic implementations passing the identical conformance suite, with CI package publishing workflows.

---

## 4. Risks & Guardrails

- **Protocol Drift Across Languages:** Gate every SDK release against the exact same `ServiceBroker.Net.Service` conformance suite and pin `broker.proto` version compatibility tests.
- **Repository Hygiene:** Keep non-.NET SDKs either in a clean top-level `sdks/` directory (ignored by `ServiceBroker.Net.slnx`) or dedicated repositories so `.NET 10` CI build times stay fast.
- **Secret Redaction Parity:** Every SDK must default `LogMessagePayloads = false` and redact `authorization` / `x-sb-api-key` headers from logs and error messages.

---

## 5. Verification & Test Matrix

| Layer | Tests |
| :--- | :--- |
| **Schema Validation** | Every `.NET` `MessageEnvelope` and `DeadLetterEnvelope` validates against published JSON Schema v1.0. |
| **Cross-Language E2E** | Bidirectional interop tests (`.NET ↔ TS`, `.NET ↔ Python`, `.NET ↔ Go`) pass Send, SendBatch, Publish, Request/Fault, atomic Consume-and-Forward, Lease Heartbeat, Delayed Redelivery, DLQ, Auth rejection, and W3C `traceparent` continuity. |
