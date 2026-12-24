namespace ServiceBroker.Net.Management;

/// <summary>
/// Result returned by <c>DELETE /api/v1/scheduled/{tokenId}</c>.
/// </summary>
/// <param name="TokenId">The cancellation token identifier targeted by the request.</param>
/// <param name="Cancelled"><see langword="true"/> if the pending scheduled message was cancelled; otherwise, <see langword="false"/>.</param>
public sealed record CancelScheduledMessageResponse(
    Guid TokenId,
    bool Cancelled);
