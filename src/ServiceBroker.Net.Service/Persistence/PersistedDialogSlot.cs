namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Represents a persisted dialog pool slot row loaded from <c>[sb].[DialogPool]</c>.
/// </summary>
/// <param name="ConversationHandle">The SQL Server Service Broker conversation handle.</param>
/// <param name="CreatedAtUtc">The UTC creation timestamp of the dialog.</param>
/// <param name="ExpiresAtUtc">The UTC expiration timestamp of the dialog.</param>
/// <param name="MessageCount">The number of messages recorded on the slot.</param>
public sealed record PersistedDialogSlot(
    Guid ConversationHandle,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset ExpiresAtUtc,
    long MessageCount);
