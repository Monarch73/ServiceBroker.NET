namespace ServiceBroker.Net.Management;

/// <summary>
/// Composite Service Broker queue key identifying a specific dead-letter entry,
/// including corrupt/unparseable entries that have no canonical <c>MessageId</c>.
/// </summary>
/// <param name="ConversationHandle">SQL Server Service Broker conversation handle.</param>
/// <param name="MessageSequenceNumber">SQL Server Service Broker message sequence number.</param>
public sealed record DeadLetterQueueEntryKey(
    Guid ConversationHandle,
    long MessageSequenceNumber);
