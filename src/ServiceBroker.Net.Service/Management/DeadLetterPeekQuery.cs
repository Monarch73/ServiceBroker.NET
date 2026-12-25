using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Service.Management;

/// <summary>
/// Optional filter criteria applied to <c>GET /api/v1/endpoints/{name}/dlq</c>.
/// All supplied fields are combined with logical <c>AND</c>.
/// </summary>
/// <param name="MessageType">Optional case-insensitive URN matched against primary or polymorphic message types.</param>
/// <param name="Reason">Optional terminal dead-letter reason filter.</param>
/// <param name="OlderThanUtc">Optional inclusive upper bound on <c>DeadLetteredAt</c>.</param>
/// <param name="NewerThanUtc">Optional inclusive lower bound on <c>DeadLetteredAt</c>.</param>
/// <param name="OriginalEndpoint">Optional originating endpoint slug matched case-insensitively.</param>
public sealed record DeadLetterPeekQuery(
    string? MessageType = null,
    DeadLetterReason? Reason = null,
    DateTimeOffset? OlderThanUtc = null,
    DateTimeOffset? NewerThanUtc = null,
    string? OriginalEndpoint = null);
