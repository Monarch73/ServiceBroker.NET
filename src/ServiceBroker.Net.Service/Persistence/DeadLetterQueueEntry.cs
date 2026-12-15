namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Represents a raw dead-letter queue message entry peeked from <c>[sb].[q_{endpoint}_dlq]</c>.
/// </summary>
/// <param name="ConversationHandle">The Service Broker conversation handle.</param>
/// <param name="MessageSequenceNumber">The message sequence number within the conversation.</param>
/// <param name="MessageTypeName">The Service Broker message type URI.</param>
/// <param name="MessageBody">The raw UTF-8 JSON <c>DeadLetterEnvelope</c> payload bytes.</param>
public sealed record DeadLetterQueueEntry(
    Guid ConversationHandle,
    long MessageSequenceNumber,
    string MessageTypeName,
    byte[] MessageBody);
