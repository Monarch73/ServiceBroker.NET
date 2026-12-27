namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Represents an expired pooled T-SQL initiator dialog slot selected for asynchronous rotation
/// from <c>[sb].[TSqlDialogPool]</c>.
/// </summary>
/// <param name="TargetService">The target Service Broker service URI.</param>
/// <param name="SlotIndex">The zero-based dialog pool slot index.</param>
/// <param name="ConversationHandle">The expired SQL Server Service Broker conversation handle.</param>
public sealed record TSqlExpiredDialogSlot(
    string TargetService,
    int SlotIndex,
    Guid ConversationHandle);
