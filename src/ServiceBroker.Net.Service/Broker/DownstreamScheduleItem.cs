using ServiceBroker.Net.Management;

namespace ServiceBroker.Net.Service.Broker;

internal sealed record DownstreamScheduleItem(
    Guid TokenId,
    ScheduledMessageOperationKind OperationKind,
    string? EndpointName,
    string? PartitionKey,
    IReadOnlyList<string> MessageTypes,
    ReadOnlyMemory<byte> EnvelopeJsonUtf8,
    DateTimeOffset ScheduledEnqueueTimeUtc);
