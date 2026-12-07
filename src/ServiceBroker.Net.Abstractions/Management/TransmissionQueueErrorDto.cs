namespace ServiceBroker.Net.Management;

/// <summary>
/// Summary of an error entry in <c>sys.transmission_queue</c>.
/// </summary>
public sealed record TransmissionQueueErrorDto(
    Guid ConversationHandle,
    string ToServiceName,
    string MessageTypeName,
    DateTimeOffset EnqueueTimeUtc,
    string TransmissionStatus);
