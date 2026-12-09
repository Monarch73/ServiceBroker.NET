# Wave 1: `ServiceBroker.Net.Abstractions` Shared Constants & Hoisted Literals

- **Execution Order:** Wave 1 of 4 (runs **first**, before Wave 2A and Wave 2B).
- **Subagent:** 1× `dotnet-implementer` (`Workspace: "inherit"`).
- **Why Wave 1 Runs First:** Both `ServiceBroker.Net.Service` (Wave 2A) and `ServiceBroker.Net.Client` (Wave 2B) consume shared protocol, fault, redaction, and OpenTelemetry constants defined here.
- **Prerequisites:** Read [`README.md`](./README.md) and [`.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md`](../../../../.agents/skills/dotnet10-orchestrator/references/csharp14-dotnet10-standards.md).

---

## Package Validation & API Rules

- `ServiceBroker.Net.Abstractions.csproj` enables `<EnablePackageValidation>true</EnablePackageValidation>` and `<GenerateDocumentationFile>true</GenerateDocumentationFile>`.
- Every public `const` or nested `static class` added in this wave MUST be **strictly additive** and carry XML doc comments (`/// <summary>...`).
- Place all `const` and `static readonly` fields at the **top of the owning type definition**, using `PascalCase`.

---

## Part 1: Additive Public Constants in `ServiceBroker.Net.Abstractions`

1. **`src/ServiceBroker.Net.Abstractions/Protocol/RequestFaultPayload.cs`**
   - Add at top of type:
     - `public const string MessageTypeUrn = "urn:message:servicebroker.net:request-fault:v1";`
   - Reuse `MessageTypeUrn` inside `[MessageType(MessageTypeUrn)]`.
   - Eliminates 3× duplication across `Abstractions`, `Service` (`ReplyEndpointManager`), and `Client` (`ClientRequestClient`).

2. **`src/ServiceBroker.Net.Abstractions/Protocol/FaultMetadata.cs`**
   - Add at top of type:
     - `public const int MaxFaultMessageLength = 2_048;`
   - Replaces scattered `2_048` literals in `DeadLetterRouter`, `BrokerGrpcService`, `EndpointReceiveCoordinator`, and `MessageDispatcher`.

3. **`src/ServiceBroker.Net.Abstractions/Protocol/MessageEnvelope.cs`**
   - Add at top of type:
     - `public const string CurrentVersion = "1.0";`
     - `public const string SupportedVersionPrefix = "1.";`
   - Reuse both constants in `src/ServiceBroker.Net.Abstractions/Protocol/SystemTextJsonMessageSerializer.cs` (currently around lines 262 and 284).

4. **`src/ServiceBroker.Net.Abstractions/Protocol/DeadLetterEnvelope.cs`**
   - Add at top of type:
     - `public const string CurrentVersion = "1.0";`

5. **`src/ServiceBroker.Net.Abstractions/Protocol/ServiceBrokerHeaders.cs`**
   - Add at top of type:
     - `public const string ReservedPrefix = "sb-";` (reuse in `SystemTextJsonMessageSerializer.cs` around line 243).
   - Add nested static class:
     - `public static class MessageKinds` containing:
       - `public const string Command = "command";`
       - `public const string Event = "event";`
       - `public const string Request = "request";`
       - `public const string Response = "response";`
       - `public const string Fault = "fault";`

6. **`src/ServiceBroker.Net.Abstractions/Diagnostics/SensitiveDataRedactor.cs`**
   - Promote `RedactedPlaceholder` (`"[REDACTED]"`) to `public const string RedactedPlaceholder = "[REDACTED]";` at top of class (removes duplicate `"[REDACTED]"` in `ServiceBrokerManagementService`).

7. **`src/ServiceBroker.Net.Abstractions/Diagnostics/ServiceBrokerDiagnostics.cs` (and reuse in `ServiceBrokerMetrics.cs` where applicable)**
   - In `ServiceBrokerDiagnostics.Tags`, add:
     - `public const string MessagingBatchMessageCount = "messaging.batch.message_count";`
   - Add nested static classes at top of `ServiceBrokerDiagnostics`:
     - `public static class Components`: `Client = "client"`, `Service = "service"`.
     - `public static class Operations`: `Send = "send"`, `Publish = "publish"`, `Request = "request"`, `Receive = "receive"`, `Process = "process"`.
     - `public static class RetryTiers`: `Immediate = "immediate"`, `Delayed = "delayed"`.
     - `public static class Outcomes`: `Ack = "ack"`, `DeadLetter = "dead_letter"`, `ExpiredDeadLetter = "expired_dead_letter"`, `ExpiredDiscard = "expired_discard"`, `Discard = "discard"`, `Fault = "fault"`, `DelayedRedelivery = "delayed_redelivery"`.
   - Update internal call sites in `ServiceBrokerDiagnostics.cs` and `ServiceBrokerMetrics.cs` to reference these constants instead of inline literals.

---

## Part 2: Hoist Misplaced Constants in `ServiceBroker.Net.Abstractions`

1. **`src/ServiceBroker.Net.Abstractions/Protocol/KebabCaseEndpointNameFormatter.cs`** (line 14)
   - Hoist `const string suffix = "Consumer";` out of `FormatEndpointName` to the top of the class as `private const string ConsumerSuffix = "Consumer";`.

2. **`src/ServiceBroker.Net.Abstractions/Protocol/DefaultMessageTypeNameFormatter.cs`** (line 47)
   - Hoist `public const int MaxUrnLength = 256;` from the middle of the class (below `TryParseVersionFromUrn`) to the top of the class.

---

## Verification Gate (End of Wave 1)

Run before handing off to Wave 2A:

1. Confirm `dotnet --version` starts with `10.`.
2. `dotnet format --verify-no-changes`
3. `dotnet build --no-restore` (must succeed with zero warnings, confirming `GenerateDocumentationFile` and `EnablePackageValidation` pass).
4. `dotnet test --no-build --filter "TestCategory=Unit"` (all unit tests pass).
