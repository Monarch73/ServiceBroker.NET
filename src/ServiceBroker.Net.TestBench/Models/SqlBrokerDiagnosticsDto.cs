using ServiceBroker.Net.Management;

namespace ServiceBroker.Net.TestBench.Models;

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
