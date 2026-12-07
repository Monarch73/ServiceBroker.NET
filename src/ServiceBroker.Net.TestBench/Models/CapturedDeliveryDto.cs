namespace ServiceBroker.Net.TestBench.Models;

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
