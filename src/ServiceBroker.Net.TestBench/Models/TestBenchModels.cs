using ServiceBroker.Net.Management;

namespace ServiceBroker.Net.TestBench.Models;

/// <summary>Point-to-point test command seeded by <c>ServiceBroker.Net.TestBench</c>.</summary>
[MessageType("urn:message:testbench:test-command:v1")]
public sealed record TestBenchCommand(string Key, string Payload, int Sequence = 0);

/// <summary>Pub/Sub test event published by <c>ServiceBroker.Net.TestBench</c>.</summary>
[MessageType("urn:message:testbench:test-event:v1")]
public sealed record TestBenchEvent(string Key, string Payload, int Sequence = 0);

/// <summary>Request/Response test request sent by <c>ServiceBroker.Net.TestBench</c>.</summary>
[MessageType("urn:message:testbench:test-request:v1")]
public sealed record TestBenchRequest(string Key, string Payload);

/// <summary>Request/Response test reply returned by a TestBench dynamic responder.</summary>
[MessageType("urn:message:testbench:test-response:v1")]
public sealed record TestBenchResponse(string Key, string Result, string ResponderEndpoint);

/// <summary>Native SQL Server queue inside-view row.</summary>
public sealed record SqlQueueDmvDto(string SchemaName, string QueueName, bool IsReceiveEnabled, long RowCount);

/// <summary>Direct SQL Server Service Broker inside-view diagnostic snapshot (<c>FR-050</c>, <c>FR-051</c>).</summary>
public sealed record SqlBrokerDiagnosticsDto(
    string SqlTarget,
    string DatabaseName,
    bool IsBrokerEnabled,
    Guid ServiceBrokerGuid,
    IReadOnlyList<SqlQueueDmvDto> Queues,
    IReadOnlyList<ConversationStateCountDto> ConversationStates,
    long TransmissionQueueCount,
    IReadOnlyList<TransmissionQueueErrorDto> TransmissionQueueErrors,
    long DialogPoolCount,
    IReadOnlyList<SubscriptionDto> Subscriptions,
    long DelayedRetryStateCount);

/// <summary>Request payload for seeding messages via TestBench REST/MCP (<c>FR-050</c>).</summary>
public sealed record SeedMessagesRequest(
    string Mode = "send",
    string? EndpointName = null,
    int Count = 1,
    string KeyPrefix = "tb",
    string Payload = "test-payload",
    string? PartitionKey = null,
    int TimeoutSeconds = 15,
    int? TimeToLiveMs = null);

/// <summary>Result payload returned after seeding messages via TestBench.</summary>
public sealed record SeedMessagesResponse(
    string Mode,
    int SeededCount,
    string? EndpointName,
    TestBenchResponse? RequestResponse,
    string? FaultDetail);

/// <summary>Request payload for configuring a dynamic controllable consumer inside TestBench.</summary>
public sealed record ConfigureConsumerRequest(
    string EndpointName,
    string Behavior = "succeed",
    int FailCount = 0,
    int DelayMs = 0,
    int ConcurrencyLimit = 2,
    int ImmediateRetryLimit = 0,
    int DelayedRetrySeconds = 0,
    bool SubscribeToEvents = true,
    string ResponsePrefix = "ok:",
    bool ClearCaptured = false);

/// <summary>Response returned after configuring or updating a dynamic TestBench consumer.</summary>
public sealed record ConfigureConsumerResponse(
    string EndpointName,
    string Behavior,
    bool IsRunning);

/// <summary>Single delivery captured by a dynamic TestBench consumer for E2E assertions.</summary>
public sealed record CapturedDeliveryDto(
    string EndpointName,
    Guid MessageId,
    string MessageType,
    string Key,
    string Payload,
    int Sequence,
    string? PartitionKey,
    int RetryAttempt,
    int RedeliveryAttempt,
    Guid? CorrelationId,
    DateTimeOffset CapturedAtUtc,
    string Outcome);

/// <summary>List of captured deliveries for an endpoint.</summary>
public sealed record CapturedDeliveriesResponse(
    string EndpointName,
    int Count,
    IReadOnlyList<CapturedDeliveryDto> Deliveries);

/// <summary>Request payload for guarded SQL fault injection (<c>FR-050</c>, <c>NFR-022</c>).</summary>
public sealed record FaultInjectionRequest(
    string? EndpointName = null,
    string? QueueName = null);

/// <summary>Result returned after executing a guarded SQL fault injection action.</summary>
public sealed record FaultInjectionResponse(
    string Action,
    string DatabaseName,
    int AffectedCount,
    string Detail);
