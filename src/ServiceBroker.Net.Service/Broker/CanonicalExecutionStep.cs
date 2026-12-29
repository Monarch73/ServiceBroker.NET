using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// A single execution step emitted by <see cref="CanonicalSendBatchBuilder.BuildExecutionPlan"/>.
/// Contains either one point-to-point send (<c>Targets.Length == 1</c>) or a full multicast publish
/// (<c>Targets.Length &gt;= 2</c>) sharing the same payload and contract, executed in original order
/// after all distinct dialogs have been pre-locked in ascending <see cref="System.Data.SqlTypes.SqlGuid"/> order.
/// </summary>
internal readonly record struct CanonicalExecutionStep(
    CanonicalDialogSend[] Targets,
    ReceivedBrokerMessage? OwnerMessage,
    Action? OnCompleted = null,
    Func<IBrokerTransactionContext, CancellationToken, Task>? OnAllTargetsMissingAsync = null,
    (string TargetServiceUri, int SlotIndex)? AlternateLockTarget = null);
