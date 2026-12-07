# ServiceBroker.Net.Abstractions

Shared contracts, messaging abstractions, wire envelope models, diagnostic primitives, and management DTOs for [**ServiceBroker.NET**](https://github.com/Monarch73/ServiceBroker.NET).

Reference `ServiceBroker.Net.Abstractions` directly in **domain contract / shared DTO libraries** so message schemas stay decoupled from gRPC, Protobuf, and SQL Server transport dependencies.

## Installation

```bash
# For shared message contract libraries (zero transport dependencies):
dotnet add package ServiceBroker.Net.Abstractions

# For publisher, sender, and consumer applications (pulls Abstractions automatically):
dotnet add package ServiceBroker.Net.Client
```

## What's Included

- **Messaging Contracts:** `IBus`, `IPublishEndpoint`, `ISendEndpointProvider`, `ISendEndpoint`, `IConsumer<TMessage>`, `ConsumeContext<TMessage>`, `IRequestClient<TRequest>`, `Response<TResponse>`.
- **URN Message Identity:** `[MessageType("urn:message:...")]` attribute for versioned, CLR-decoupled wire routing.
- **Canonical Wire & DLQ Models:** `MessageEnvelope`, `DeadLetterEnvelope`, `DeadLetterReason`, `FaultMetadata`, and `ServiceBrokerHeaders`.
- **Observability:** OpenTelemetry `ActivitySource` (`ServiceBroker.Net`) and `System.Diagnostics.Metrics` instrument definitions.
- **Management & Diagnostics DTOs:** Typed contracts for the `ServiceBroker.Net.Service` Management REST API.
- **Exceptions:** `RequestTimeoutException`, `RequestFaultException`, `MessageSerializationException`, `ServiceBrokerException`.

## Defining Message Contracts

```csharp
using ServiceBroker.Net.Protocol;

namespace MyCompany.Orders.Contracts;

[MessageType("urn:message:orders:submit-order:v1")]
public sealed record SubmitOrder(string OrderId, string CustomerId, decimal TotalAmount);

[MessageType("urn:message:orders:order-submitted:v1")]
public sealed record OrderSubmitted(string OrderId, decimal TotalAmount, DateTimeOffset SubmittedAt);
```

## Documentation & Resources

- **Client SDK Package:** [`ServiceBroker.Net.Client`](https://www.nuget.org/packages/ServiceBroker.Net.Client)
- **Repository & Quickstart:** [github.com/Monarch73/ServiceBroker.NET](https://github.com/Monarch73/ServiceBroker.NET)
- **Technical Specification:** [docs/spec](https://github.com/Monarch73/ServiceBroker.NET/tree/main/docs/spec)
- **License:** [MIT](https://github.com/Monarch73/ServiceBroker.NET/blob/main/LICENSE)
