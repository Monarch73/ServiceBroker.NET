namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Represents a delayed-redelivery entry popped from <c>[sb].[DelayedRetryState]</c> upon <c>DialogTimer</c> expiration.
/// </summary>
/// <param name="TargetService">The destination Service Broker service URI.</param>
/// <param name="PartitionKey">Optional partition key preserved from the original message.</param>
/// <param name="EnvelopeBody">The serialized <c>MessageEnvelope</c> UTF-8 JSON bytes.</param>
public sealed record DelayedRetryEntry(
    string TargetService,
    string? PartitionKey,
    ReadOnlyMemory<byte> EnvelopeBody);
