# 05 - Message Protocol

**Document ID:** `SPEC-05`  
**Status:** Draft (Baseline Specification v1.0)  
**Scope:** Wire-level message envelope format, URN message type naming, UTF-8 JSON serialization (`System.Text.Json`), standard headers, schema versioning, and cross-version compatibility rules.

---

## 1. Wire Transport Framing

Every application message transmitted over SQL Server Service Broker is sent as a UTF-8 encoded JSON byte array (`varbinary(max)`) under one of three native Service Broker transport message types:

- `//servicebroker.net/v1/messages/envelope` — Standard commands, events, requests, responses, and fault responses.
- `//servicebroker.net/v1/messages/dlq` — Dead-lettered messages carrying the original envelope (or raw base64 bytes if unparseable) plus fault metadata.
- `//servicebroker.net/v1/messages/control` — Internal framework signals (e.g., dialog retirement hints).

Byte Order Marks (UTF-8 BOM) MUST NOT be written. Encoding is strictly **UTF-8 without BOM**.

---

## 2. Standard Message Envelope Schema (`v1`)

### 2.1 JSON Structure

```json
{
  "envelopeVersion": "1.0",
  "messageId": "0195c8f2-7d3a-7b41-a210-9c4f1d2e3a11",
  "messageType": "urn:message:orders:order-submitted:v1",
  "messageTypes": [
    "urn:message:orders:order-submitted:v1",
    "urn:message:orders:order-event:v1"
  ],
  "schemaVersion": 1,
  "correlationId": "0195c8f0-1122-7c00-8000-000000000001",
  "causationId": "0195c8f1-9988-7d10-8000-000000000002",
  "conversationId": "a7f2b9e4-3c11-4f88-9e12-55aa66bb77cc",
  "sentAt": "2026-11-28T01:15:00.123Z",
  "expiresAt": "2026-11-28T02:15:00.123Z",
  "sourceService": "//servicebroker.net/services/checkout/bus",
  "destinationService": "//servicebroker.net/services/orders",
  "responseService": null,
  "contentType": "application/json; charset=utf-8",
  "headers": {
    "traceparent": "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
    "sb-partition-key": "order-42",
    "x-tenant-id": "tenant-acme"
  },
  "payload": {
    "orderId": "ORD-2026-0042",
    "customerId": "CUST-99",
    "totalAmount": 149.95,
    "currency": "EUR"
  }
}
```

### 2.2 Field Definitions

| Field | JSON Type | Required | Description |
| :--- | :--- | :--- | :--- |
| `envelopeVersion` | `string` | **Yes** | Protocol envelope version. Always `"1.0"` for v1.x. |
| `messageId` | `string` (GUID) | **Yes** | Unique message identifier generated via `Guid.CreateVersion7()` (.NET 9+/10 time-ordered UUIDv7 for index/log locality). |
| `messageType` | `string` (URN) | **Yes** | Primary logical message type identifier of the concrete payload (see Section 3). |
| `messageTypes` | `string[]` | No | Ordered list of logical message types satisfied by this message (concrete type first, followed by opted-in polymorphic base types/interfaces). Defaults to `[messageType]`. |
| `schemaVersion` | `integer` | No | Integer schema version of the payload contract (default `1`). Used by `IMessageUpcaster`. |
| `correlationId` | `string` (GUID) | No | End-to-end business workflow correlation identifier. Auto-propagated from incoming `ConsumeContext` or initialized to `messageId` if absent. |
| `causationId` | `string` (GUID) | No | `messageId` of the directly preceding message that triggered this message. Auto-populated when sending/publishing from `ConsumeContext`. |
| `conversationId` | `string` (GUID) | No | Logical conversation identifier (distinct from SQL Server's transient `conversation_handle` when dialogs recycle). |
| `sentAt` | `string` (ISO-8601 UTC) | **Yes** | UTC timestamp (`O` round-trip format) when the message was created. |
| `expiresAt` | `string` (ISO-8601 UTC) | No | Optional UTC expiration timestamp derived from `TimeToLive`. `null` means no expiration. |
| `sourceService` | `string` | **Yes** | Initiating Service Broker service name. |
| `destinationService` | `string` | No | Target Service Broker service name (for point-to-point) or `null` for multicast publishes (where each target sees its own `service_name` from `RECEIVE`). |
| `responseService` | `string` | No | Populated for Request/Response messages with the requester's reply service URI. |
| `contentType` | `string` | **Yes** | Payload MIME media type. Default: `"application/json; charset=utf-8"`. |
| `headers` | `object` (`Map<string, string>`) | No | Extensible string key-value dictionary for system (`sb-*`), tracing (`traceparent`, `tracestate`), and application headers. Case-insensitive lookup in .NET. |
| `payload` | `JsonElement` (object/value) | **Yes** | Serialized domain message payload. For non-JSON custom `IMessageSerializer`, payload may be a Base64 string paired with the custom `contentType`. |

---

## 3. Logical Message Type Identifiers (No CLR Names)

### 3.1 Prohibition of CLR Assembly-Qualified Names
The framework **MUST NEVER** use `Type.AssemblyQualifiedName` (for example, `MyApp.Orders.OrderSubmitted, MyApp.Contracts, Version=1.0.0.0, Culture=neutral, PublicKeyToken=null`) on the wire. CLR names tightly couple producers and consumers to assembly names, signing keys, and .NET versions, breaking independent service deployments and cross-language interoperability.

### 3.2 URN Naming Standard

Format:
```text
urn:message:{namespace-slug}:{type-name-slug}:v{version}
```

#### Resolution Precedence:
1. **Explicit `[MessageType]` Attribute (Recommended for public contracts):**
   ```csharp
   [MessageType("urn:message:orders:order-submitted:v1")]
   public sealed record OrderSubmitted(string OrderId, decimal TotalAmount);
   ```
   Or shorthand with version:
   ```csharp
   [MessageType("orders", "order-submitted", Version = 1)]
   public sealed record OrderSubmitted(string OrderId, decimal TotalAmount);
   ```
2. **Deterministic Default Convention (when attribute is absent):**
   - Take `Type.Namespace` (lowercased, dots replaced with `-` or `.` normalized; default: lowercase segments separated by `.`, e.g., `acme.orders`) and `Type.Name` (converted from PascalCase to kebab-case, e.g., `OrderSubmitted` -> `order-submitted`), version `1`:
   - `Acme.Orders.OrderSubmitted` -> `urn:message:acme.orders:order-submitted:v1`.
   - Generic types are disallowed by default unless annotated with an explicit `[MessageType]` attribute (preventing fragile generic arity mangling like `` `1 ``).
3. **Custom `IMessageTypeNameFormatter`:** Users may register a custom formatter globally if integrating with an existing enterprise URN/AsyncAPI taxonomy.

### 3.3 Validation Rules
- Must match `^urn:message:[a-z0-9._\-]+:[a-z0-9._\-]+:v[1-9][0-9]*$` (or valid RFC 8141 URN if customized).
- Max length: `256` characters (matches `[sb].[Subscriptions].[MessageType]` `NVARCHAR(256)`).
- Startup fails fast with `DuplicateMessageTypeException` if two distinct .NET types map to the same logical URN within a host.

---

## 4. Reserved System Headers

All framework-managed headers use the `sb-` prefix (except W3C standard `traceparent`/`tracestate`). User code MUST NOT overwrite reserved `sb-*` headers.

| Header Key | Description | Set By |
| :--- | :--- | :--- |
| `traceparent` | W3C Trace Context parent span ID | Telemetry send/publish filter |
| `tracestate` | W3C Trace Context vendor state | Telemetry send/publish filter |
| `sb-partition-key` | Partition key used for dialog-slot ordering | Sender / Publisher |
| `sb-redelivery-count` | Integer count of delayed redeliveries attempted (`0`, `1`, `2`, and higher) | Delayed retry scheduler |
| `sb-original-endpoint` | Original receive endpoint name before DLQ routing | DeadLetterRouter |
| `sb-original-message-id` | Original `messageId` (preserved on replay/DLQ) | DeadLetterRouter |
| `sb-fault-exception-type` | Full type name of exception (`System.InvalidOperationException`) | DeadLetterRouter / Fault responder |
| `sb-fault-message` | Sanitized exception message (truncated to 2048 chars) | DeadLetterRouter / Fault responder |
| `sb-fault-stacktrace` | Optional stack trace (disabled by default in Production; configurable) | DeadLetterRouter |
| `sb-fault-timestamp` | ISO-8601 UTC timestamp of terminal failure | DeadLetterRouter |
| `sb-fault-host` | Machine/container name that faulted the message | DeadLetterRouter |
| `sb-retry-count` | Total immediate + delayed retry attempts executed | RetryFilter / DeadLetterRouter |
| `sb-message-kind` | Optional hint: `command`, `event`, `request`, `response`, `fault` | Transport |

---

## 5. Dead-Letter & Fault Envelopes

### 5.1 Dead-Letter Envelope (`//servicebroker.net/v1/messages/dlq`)

When a message fails deserialization or exhausts all retries, it is wrapped in a DLQ envelope so operators can inspect the exact original payload even if the original JSON was malformed:

```json
{
  "dlqVersion": "1.0",
  "deadLetteredAt": "2026-11-28T01:20:00.000Z",
  "reason": "RetryExhausted",
  "originalEndpoint": "orders",
  "originalService": "//servicebroker.net/services/orders",
  "originalConversationHandle": "c4f1d2e3-7b41-4a21-9c4f-1d2e3a110000",
  "originalMessageSequenceNumber": 42,
  "fault": {
    "exceptionType": "System.TimeoutException",
    "message": "Downstream payment gateway timed out.",
    "stackTrace": null,
    "retryAttempts": 3,
    "redeliveryAttempts": 2,
    "hostName": "orders-worker-7f8b"
  },
  "originalEnvelope": {
    "envelopeVersion": "1.0",
    "messageId": "0195c8f2-7d3a-7b41-a210-9c4f1d2e3a11",
    "messageType": "urn:message:orders:order-submitted:v1",
    "messageTypes": [
      "urn:message:orders:order-submitted:v1"
    ],
    "schemaVersion": 1,
    "correlationId": "0195c8f0-1122-7c00-8000-000000000001",
    "causationId": null,
    "conversationId": "a7f2b9e4-3c11-4f88-9e12-55aa66bb77cc",
    "sentAt": "2026-11-28T01:15:00.123Z",
    "expiresAt": null,
    "sourceService": "//servicebroker.net/services/checkout/bus",
    "destinationService": "//servicebroker.net/services/orders",
    "responseService": null,
    "contentType": "application/json; charset=utf-8",
    "headers": {
      "sb-redelivery-count": "2",
      "sb-retry-count": "5"
    },
    "payload": {
      "orderId": "ORD-2026-0042",
      "customerId": "CUST-99",
      "totalAmount": 149.95,
      "currency": "EUR"
    }
  },
  "rawBodyBase64": null
}
```

- If the original `message_body` was **valid UTF-8 JSON envelope**, `originalEnvelope` holds the parsed JSON and `rawBodyBase64` is `null`.
- If the original `message_body` was **corrupt / non-JSON**, `originalEnvelope` is `null` and `rawBodyBase64` captures the exact raw bytes for forensic inspection.

### 5.2 Request/Response Fault Payload (`sb-message-kind = "fault"`)

When a Request/Response consumer fails terminally, the framework replies on the request dialog with `messageType = "urn:message:servicebroker.net:request-fault:v1"`:

```json
{
  "requestMessageId": "0195c8f2-7d3a-7b41-a210-9c4f1d2e3a11",
  "faultedAt": "2026-11-28T01:15:02.400Z",
  "exceptionType": "Acme.Orders.OrderValidationException",
  "message": "Order total must be greater than zero.",
  "errorCode": "INVALID_TOTAL"
}
```
> Stack traces are **excluded by default** from Request/Response faults to prevent internal detail leakage across service boundaries (opt-in via `IncludeExceptionDetailsInFaults = true` for development).

---

## 6. Serialization (`System.Text.Json`)

### 6.1 Default `JsonSerializerOptions`
- `PropertyNamingPolicy = JsonNamingPolicy.CamelCase`
- `PropertyNameCaseInsensitive = true`
- `DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull`
- `UnmappedMemberHandling = JsonUnmappedMemberHandling.Skip` (**critical for forward compatibility**)
- `NumberHandling = JsonNumberHandling.Strict`
- `Converters`: `JsonStringEnumConverter` (optional or configurable; default: **string enums** recommended—see `OQ-05`—or standard numeric; recommended: **`JsonStringEnumConverter`** for safe wire evolution!).
- Polymorphic `$type` discriminators are disabled by default (prevents deserialization gadgets and CLR coupling).

### 6.2 Payload Size Guard
- Before executing `SEND`, the serializer enforces `MaxMessageSizeBytes` (default **4 MiB** / `4,194,304` bytes). Exceeding this limit throws `MessageTooLargeException` prior to touching SQL Server.
- Users needing large binary payloads (> 4 MiB) SHOULD use the Claim-Check pattern (store blob in object storage / SQL FILESTREAM and pass URI in the message).

---

## 7. Schema Versioning & Compatibility Rules

### 7.1 Backward & Forward Compatibility (Non-Breaking Changes)
The following changes are **safe** within the same logical message type version (`v1`):
- **Adding optional/nullable properties** (with defaults on the consumer side).
- **Removing properties** that older consumers do not require (or ignoring unknown fields on older consumers via `UnmappedMemberHandling.Skip`).
- **Adding new enum values** (when consumers handle unknown/default enum fallback gracefully).

### 7.2 Breaking Changes (Version Bump)
The following changes are **breaking** and MUST introduce a new version (`:v2`):
- Renaming or removing a required property.
- Changing a property's JSON data type (e.g., `string` -> `int` or `object` -> `array`).
- Changing the semantic meaning of an existing field.

### 7.3 Safe Rolling Upgrade Strategies
1. **Expand-and-Contract (Recommended):** Add new optional field alongside old field -> deploy consumers reading either -> deploy producers writing new field -> retire old field.
2. **Dual Publishing / Multi-Consumer:** Consumer implements both `IConsumer<OrderSubmittedV1>` and `IConsumer<OrderSubmittedV2>` during migration window.
3. **Upcasting (`IMessageUpcaster`):** Register an upcaster mapping `urn:message:orders:order-submitted:v1` (`JsonNode`) -> `urn:message:orders:order-submitted:v2` (`JsonNode`) so consumer code only implements `IConsumer<OrderSubmittedV2>`.

---

## 8. Unresolved Questions (Protocol Scope)

| ID | Question | Options | Recommendation |
| :--- | :--- | :--- | :--- |
| `OQ-05` | Default enum serialization format | Numeric integers vs. `JsonStringEnumConverter` (camelCase strings) | **`JsonStringEnumConverter`** — self-describing JSON, immune to enum reordering bugs, aligns with modern JSON APIs (configurable via `JsonSerializerOptions`). |
| `OQ-06` | Optional payload compression (GZip/Brotli) for larger messages | Include in v1.0 vs. defer to v1.1 extension via `IMessageSerializer` | **Defer to v1.1** — `IMessageSerializer` + `contentType` already support it cleanly without bloating v1.0 scope. |
