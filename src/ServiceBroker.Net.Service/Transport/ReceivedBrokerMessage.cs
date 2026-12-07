namespace ServiceBroker.Net.Service.Transport;

/// <summary>
/// Raw message row dequeued from a native SQL Server Service Broker queue via <c>WAITFOR (RECEIVE)</c>.
/// </summary>
/// <param name="ConversationGroupId">The locked Service Broker conversation group identifier.</param>
/// <param name="ConversationHandle">The Service Broker dialog handle.</param>
/// <param name="MessageSequenceNumber">The sequence number within the dialog.</param>
/// <param name="MessageTypeName">The SQL Service Broker message type name (envelope, dlq, control, or system type).</param>
/// <param name="MessageBody">The raw <c>message_body</c> bytes (empty for empty-body system messages).</param>
/// <param name="ServiceName">The local Service Broker service URI that received this message.</param>
/// <param name="ContractName">The Service Broker contract URI for this dialog.</param>
/// <param name="QueuingOrder">The monotonic queuing order within the queue.</param>
public sealed record ReceivedBrokerMessage(
    Guid ConversationGroupId,
    Guid ConversationHandle,
    long MessageSequenceNumber,
    string MessageTypeName,
    ReadOnlyMemory<byte> MessageBody,
    string ServiceName,
    string ContractName,
    long QueuingOrder);
