# 05 - Message Protocol & gRPC Transport Contract

**Document ID:** `SPEC-05`  
**Status:** Draft (Specification v2.0 — Client–Server Architecture)  
**Scope:** Canonical UTF-8 JSON wire message envelope, URN message type naming (zero CLR names), `System.Text.Json` serialization, reserved headers, DLQ/fault envelopes, **gRPC (HTTP/2) Protobuf transport protocol (`servicebroker.v1`)**, and schema versioning/compatibility rules.

---

## 1. Two-Layer Wire Architecture

ServiceBroker.NET uses a clean, unified two-layer wire model ([ADR-002](adr/ADR-002.md), [ADR-011](adr/ADR-011.md)):

1. **Canonical Application Envelope (UTF-8 JSON, `v1.0`):** Every application message is serialized into a language-neutral UTF-8 JSON `MessageEnvelope` (without BOM) using URN logical message types (`urn:message:...`) and **never** emitting .NET `AssemblyQualifiedName`. This exact byte buffer travels inside gRPC frames between `ServiceBroker.Net.Client` and `ServiceBroker.Net.Service`, and is persisted verbatim as `varbinary(max)` inside SQL Server Service Broker under one of three fixed native SQL message types:
   - `//servicebroker.net/v1/messages/envelope` — Standard commands, events, requests, responses, and fault responses.
   - `//servicebroker.net/v1/messages/dlq` — Dead-lettered messages carrying the original envelope (or raw Base64 bytes if unparseable) plus fault metadata.
   - `//servicebroker.net/v1/messages/control` — Internal framework signals (e.g., dialog retirement hints, delayed retry timer dialogs).
2. **Client ↔ Service Network Framing (gRPC / Protobuf `servicebroker.v1`):** `ServiceBroker.Net.Client` communicates with `ServiceBroker.Net.Service` over HTTP/2 gRPC (`Section 8`), framing delivery tokens, routing hints (`endpointName`, `partitionKey`), flow-control credits, lease heartbeats, explicit `ACK`/`NACK`, and atomic downstream send batches around the canonical UTF-8 JSON envelope bytes.

---

## 2. Standard Message Envelope Schema (`v1.0`)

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
  "sourceService": "checkout-api",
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
| `messageId` | `string` (GUID) | **Yes** | Unique message identifier generated via `Guid.CreateVersion7()` (time-ordered UUIDv7 for index/log locality). |
| `messageType` | `string` (URN) | **Yes** | Primary logical message type identifier of the concrete payload (see Section 3). |
| `messageTypes` | `string[]` | No | Ordered list of logical message types satisfied by this message (concrete type first, followed by opted-in polymorphic base types/interfaces). Defaults to `[messageType]`. |
| `schemaVersion` | `integer` | No | Integer schema version of the payload contract (default `1`). Used by `IMessageUpcaster`. |
| `correlationId` | `string` (GUID) | No | End-to-end business workflow correlation identifier. Auto-propagated from incoming `ConsumeContext` or initialized to `messageId` if absent. |
| `causationId` | `string` (GUID) | No | `messageId` of the directly preceding message that triggered this message. Auto-populated when sending/publishing from `ConsumeContext`. |
| `conversationId` | `string` (GUID) | No | Logical conversation identifier (distinct from SQL Server's transient `conversation_handle` when dialogs recycle). |
| `sentAt` | `string` (ISO-8601 UTC) | **Yes** | UTC timestamp (`O` round-trip format) when the message was created. |
| `expiresAt` | `string` (ISO-8601 UTC) | No | Optional UTC expiration timestamp derived from `TimeToLive`. `null` means no expiration. |
| `sourceService` | `string` | **Yes** | Originating application name (or broker service URI). |
| `destinationService` | `string` | No | Target Service Broker service name (for point-to-point) or `null` for multicast publishes (where each target sees its own `service_name` from `RECEIVE`). |
| `responseService` | `string` | No | Populated by `ServiceBroker.Net.Service` for Request/Response messages with the requesting service replica's reply service URI. |
| `contentType` | `string` | **Yes** | Payload MIME media type. Default: `"application/json; charset=utf-8"`. |
| `headers` | `object` (`Map<string, string>`) | No | Extensible string key-value dictionary for system (`sb-*`), tracing (`traceparent`, `tracestate`), and application headers. Case-insensitive lookup in .NET. |
| `payload` | `JsonElement` (object/value) | **Yes** | Serialized domain message payload. For non-JSON custom `IMessageSerializer`, payload may be a Base64 string paired with the custom `contentType`. |

---

## 3. Logical Message Type Identifiers (No CLR Names)

### 3.1 Prohibition of CLR Assembly-Qualified Names
The framework **MUST NEVER** use `Type.AssemblyQualifiedName` on the wire (neither over gRPC nor in SQL Service Broker). CLR names tightly couple producers and consumers to assembly names, signing keys, and .NET versions, breaking independent service deployments and cross-language gRPC interoperability.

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
   - Take `Type.Namespace` (lowercased segments separated by `.`, e.g., `acme.orders`) and `Type.Name` (converted from PascalCase to kebab-case, e.g., `OrderSubmitted` -> `order-submitted`), version `1`:
   - `Acme.Orders.OrderSubmitted` -> `urn:message:acme.orders:order-submitted:v1`.
   - Generic types are disallowed by default unless annotated with an explicit `[MessageType]` attribute.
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
| `traceparent` | W3C Trace Context parent span ID | Client/Service telemetry filter |
| `tracestate` | W3C Trace Context vendor state | Client/Service telemetry filter |
| `sb-partition-key` | Partition key used for dialog-slot ordering | Client Sender / Publisher |
| `sb-redelivery-count` | Integer count of delayed redeliveries attempted (`0`, `1`, `2`, ...) | Service `DelayedRetryScheduler` |
| `sb-original-endpoint` | Original receive endpoint name before DLQ routing | Service `DeadLetterRouter` |
| `sb-original-message-id` | Original `messageId` (preserved on replay/DLQ) | Service `DeadLetterRouter` |
| `sb-replayed-at` | ISO-8601 UTC timestamp when replayed from DLQ | Service Management API / WebUI |
| `sb-fault-exception-type` | Full type name of exception (`System.InvalidOperationException`) | Client / Service `DeadLetterRouter` |
| `sb-fault-message` | Sanitized exception message (truncated to 2048 chars) | Client / Service `DeadLetterRouter` |
| `sb-fault-stacktrace` | Optional stack trace (disabled by default in Production; configurable) | Client / Service `DeadLetterRouter` |
| `sb-fault-timestamp` | ISO-8601 UTC timestamp of terminal failure | Service `DeadLetterRouter` |
| `sb-fault-host` | Client machine/container name that faulted the message | Client / Service `DeadLetterRouter` |
| `sb-retry-count` | Total immediate + delayed retry attempts executed | Client `RetryFilter` / Service |
| `sb-message-kind` | Optional hint: `command`, `event`, `request`, `response`, `fault` | Transport |

---

## 5. Dead-Letter & Fault Envelopes

### 5.1 Dead-Letter Envelope (`//servicebroker.net/v1/messages/dlq`)

When a message fails deserialization, expires (per policy), is unhandled, is poison-quarantined, or exhausts all retries, `ServiceBroker.Net.Service` wraps it in a DLQ envelope:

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
    "hostName": "orders-client-7f8b"
  },
  "originalEnvelope": {
    "envelopeVersion": "1.0",
    "messageId": "0195c8f2-7d3a-7b41-a210-9c4f1d2e3a11",
    "messageType": "urn:message:orders:order-submitted:v1",
    "messageTypes": ["urn:message:orders:order-submitted:v1"],
    "schemaVersion": 1,
    "sentAt": "2026-11-28T01:15:00.123Z",
    "sourceService": "checkout-api",
    "destinationService": "//servicebroker.net/services/orders",
    "contentType": "application/json; charset=utf-8",
    "headers": {
      "sb-redelivery-count": "2",
      "sb-retry-count": "5"
    },
    "payload": {
      "orderId": "ORD-2026-0042"
    }
  },
  "rawBodyBase64": null
}
```

- If the original `message_body` was a valid UTF-8 JSON envelope, `originalEnvelope` holds the parsed JSON and `rawBodyBase64` is `null`.
- If the original `message_body` was corrupt / non-JSON, `originalEnvelope` is `null` and `rawBodyBase64` captures the exact raw bytes for forensic inspection.
- Per `NFR-011` and `ADR-012`, the Management API and Monitoring WebUI omit `originalEnvelope.payload` and `rawBodyBase64` by default unless `ManagementOptions.EnablePayloadInspection = true`.

### 5.2 Request/Response Fault Payload (`sb-message-kind = "fault"`)

When a Request/Response consumer fails terminally, `Client` sends `NACK(Fault)` and `Service` replies on the request dialog with `messageType = "urn:message:servicebroker.net:request-fault:v1"`:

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
- `MaxDepth = 64`
- `Converters`: `JsonStringEnumConverter` (camelCase string enums — see `OQ-05`, configurable via `JsonSerializerOptions`).
- Polymorphic `$type` discriminators are disabled by default (prevents deserialization gadgets and CLR coupling).

### 6.2 Payload Size Guard
- Both `ServiceBroker.Net.Client` (before gRPC send) and `ServiceBroker.Net.Service` (on gRPC receive & before SQL `SEND`) enforce `MaxMessageSizeBytes` (default **4 MiB** / `4,194,304` bytes), throwing `MessageTooLargeException` prior to touching SQL Server.
- gRPC `MaxReceiveMessageSize` / `MaxSendMessageSize` are aligned with `MaxMessageSizeBytes` + framing headroom (e.g., `MaxMessageSizeBytes + 256 KiB`, scaled for batch RPCs up to configurable `MaxBatchPayloadBytes`, default `16 MiB`).

---

## 7. Schema Versioning & Compatibility Rules

### 7.1 Backward & Forward Compatibility (Non-Breaking Changes)
Safe within the same logical message type version (`v1`):
- Adding optional/nullable properties (with defaults on the consumer side).
- Removing properties that older consumers do not require (ignored via `UnmappedMemberHandling.Skip`).
- Adding new enum values (when consumers handle unknown/default enum fallback gracefully).
- Adding optional fields to Protobuf `servicebroker.v1` messages (standard Protobuf wire compatibility, `NFR-017`).

### 7.2 Breaking Changes (Version Bump)
MUST introduce a new logical version (`:v2`):
- Renaming or removing a required property.
- Changing a property's JSON data type (e.g., `string` -> `int` or `object` -> `array`).
- Changing the semantic meaning of an existing field.

### 7.3 Safe Rolling Upgrade Strategies
1. **Expand-and-Contract (Recommended):** Add new optional field alongside old field -> deploy consumers reading either -> deploy producers writing new field -> retire old field.
2. **Dual Publishing / Multi-Consumer:** Consumer implements both `IConsumer<OrderSubmittedV1>` and `IConsumer<OrderSubmittedV2>` during migration window.
3. **Upcasting (`IMessageUpcaster`):** Register an upcaster in `ServiceBroker.Net.Client` mapping `urn:message:orders:order-submitted:v1` (`JsonNode`) -> `urn:message:orders:order-submitted:v2` (`JsonNode`) so consumer code only implements `IConsumer<OrderSubmittedV2>`.

---

## 8. gRPC Data-Plane Protocol (`servicebroker.v1`)

`ServiceBroker.Net.Client` and `ServiceBroker.Net.Service` communicate via the following additive, versioned Protobuf contract (`protos/servicebroker/v1/broker.proto`):

```protobuf
syntax = "proto3";

package servicebroker.v1;

option csharp_namespace = "ServiceBroker.Net.Protocol.V1";

service BrokerService {
  // Endpoint declaration & subscription upsert
  rpc RegisterEndpoint (RegisterEndpointRequest) returns (RegisterEndpointResponse);

  // Point-to-point Send (single and atomic multi-message batch)
  rpc Send (SendRequest) returns (SendResponse);
  rpc SendBatch (SendBatchRequest) returns (SendBatchResponse);

  // Publish/Subscribe Multicast (single and atomic multi-message batch)
  rpc Publish (PublishRequest) returns (PublishResponse);
  rpc PublishBatch (PublishBatchRequest) returns (PublishBatchResponse);

  // Dedicated-dialog Request/Response RPC
  rpc Request (BrokerRequestMessage) returns (BrokerResponseMessage);

  // Bidirectional streaming consumer channel with flow-control credits & explicit ACK/NACK
  rpc ConsumeStream (stream ConsumeClientFrame) returns (stream ConsumeServerFrame);
}

message OutgoingMessage {
  string endpoint_name = 1;           // Populated for Send; empty for Publish
  string partition_key = 2;           // Optional deterministic dialog slot affinity
  repeated string message_types = 3;  // URN hierarchy for Publish subscriber resolution
  bytes envelope_json_utf8 = 4;       // Canonical v1.0 UTF-8 JSON MessageEnvelope
}

message RegisterEndpointRequest {
  string client_instance_id = 1;
  string application_name = 2;
  string endpoint_name = 3;
  repeated string subscribed_message_types = 4; // Logical URN list
  int32 concurrency_limit = 5;
  int32 receive_batch_size = 6;
  int32 receive_wait_timeout_ms = 7;
  bool enable_native_poison_handling = 8;
  int32 poison_rollback_threshold = 9;
}

message RegisterEndpointResponse {
  bool provisioned_or_validated = 1;
  string service_instance_id = 2;
}

message SendRequest { OutgoingMessage message = 1; }
message SendResponse { string message_id = 1; }
message SendBatchRequest { repeated OutgoingMessage messages = 1; }
message SendBatchResponse { repeated string message_ids = 1; }

message PublishRequest { OutgoingMessage message = 1; }
message PublishResponse { string message_id = 1; int32 subscriber_count = 2; }
message PublishBatchRequest { repeated OutgoingMessage messages = 1; }
message PublishBatchResponse { repeated string message_ids = 1; }

message BrokerRequestMessage {
  string destination_endpoint = 1;
  bytes envelope_json_utf8 = 2;
  int32 timeout_ms = 3;
}

message BrokerResponseMessage {
  bool is_fault = 1;
  bytes envelope_json_utf8 = 2;       // Response or RequestFault canonical JSON envelope
}

message ConsumeClientFrame {
  oneof frame {
    ConsumeStreamInit init = 1;
    GrantCredits credits = 2;
    DeliveryHeartbeat heartbeat = 3;
    DeliveryAck ack = 4;
    DeliveryNack nack = 5;
    DrainRequest drain = 6;
  }
}

message ConsumeStreamInit {
  string client_instance_id = 1;
  string application_name = 2;
  string endpoint_name = 3;
  int32 initial_credits = 4;          // Matches Client ConcurrencyLimit
  int32 receive_batch_size = 5;
}

message GrantCredits { int32 additional_credits = 1; }
message DeliveryHeartbeat { string delivery_id = 1; }
message DrainRequest {}

message DeliveryAck {
  string delivery_id = 1;
  // Atomic consume-and-forward (FR-047): executed inside Service's exact SQL RECEIVE transaction!
  repeated OutgoingMessage downstream_sends = 2;
  repeated OutgoingMessage downstream_publishes = 3;
  bytes response_envelope_json_utf8 = 4; // Populated when Consumer invoked RespondAsync
}

enum NackAction {
  NACK_ACTION_UNSPECIFIED = 0;
  NACK_ACTION_DELAYED_REDELIVERY = 1;
  NACK_ACTION_DEAD_LETTER = 2;
  NACK_ACTION_REQUEST_FAULT = 3;
  NACK_ACTION_DISCARD = 4;            // For ExpiredMessagePolicy.Discard / UnhandledMessagePolicy.Discard
}

message DeliveryNack {
  string delivery_id = 1;
  NackAction action = 2;
  int32 delay_seconds = 3;            // Used for NACK_ACTION_DELAYED_REDELIVERY (>= 1)
  int32 dead_letter_reason = 4;       // Maps to DeadLetterReason enum
  string exception_type = 5;
  string fault_message = 6;           // Sanitized, max 2048 chars
  string stack_trace = 7;             // Empty unless IncludeStackTraceInDeadLetters = true
  int32 retry_attempts = 8;
  string client_host_name = 9;
  string fault_error_code = 10;       // Optional for RequestFaultException
}

message ConsumeServerFrame {
  oneof frame {
    DeliveredMessage delivery = 1;
    ServerDraining draining = 2;
    LeaseExtended lease_extended = 3;
  }
}

message DeliveredMessage {
  string delivery_id = 1;
  bytes envelope_json_utf8 = 2;
  string conversation_group_id = 3;
  string conversation_handle = 4;
  int64 message_sequence_number = 5;
  string service_name = 6;
  string contract_name = 7;
  int32 redelivery_attempt = 8;
  int64 lease_expires_unix_ms = 9;
  bool expects_response = 10;
}

message ServerDraining { string reason = 1; }
message LeaseExtended { string delivery_id = 1; int64 new_lease_expires_unix_ms = 2; }
```

---

## 9. Unresolved Questions (Protocol Scope)

| ID | Question | Options | Recommendation |
| :--- | :--- | :--- | :--- |
| `OQ-05` | Default enum serialization format | Numeric integers vs. `JsonStringEnumConverter` (camelCase strings) | **`JsonStringEnumConverter`** — self-describing JSON, immune to enum reordering bugs, aligns with modern JSON APIs (configurable via `JsonSerializerOptions`). |
| `OQ-06` | Optional payload compression (GZip/Brotli) for larger messages | Include in v2.0 vs. defer to v2.1 extension via `IMessageSerializer` / gRPC compression | **Defer payload compression to v2.1** (`IMessageSerializer` + gRPC HTTP/2 built-in gzip opt-in already provide clean extension points without bloating v2.0). |
