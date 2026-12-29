using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Accumulates prepared settlement actions across all messages in a single SQL <c>RECEIVE</c> batch
/// so non-pooled work executes first and all pooled-dialog sends across the batch execute in one
/// canonical order while tracking the active owner message for accurate poison attribution.
/// </summary>
internal sealed class BatchSettlementPlan
{
    public List<DeferredScheduleOperation> DeferredSchedules { get; } = [];

    public List<DelayedRedeliveryOperation> DelayedRedeliveries { get; } = [];

    public List<ConversationReplyOperation> ConversationReplies { get; } = [];

    public List<PlannedOutgoingOperation> OutgoingOperations { get; } = [];

    /// <summary>
    /// Gets or sets the message whose Phase 1 or Phase 2 settlement operation is currently executing,
    /// allowing <see cref="EndpointReceiveWorker"/> to attribute deterministic failures solely to the bad message.
    /// </summary>
    public ReceivedBrokerMessage? FailingOwnerMessage { get; set; }

    private List<(ReceivedBrokerMessage? OwnerMessage, Action Callback)>? _postCommitCallbacks;

    /// <summary>
    /// Returns <see langword="true"/> when the plan contains at least one deferred schedule, delayed redelivery,
    /// conversation reply, or outgoing operation.
    /// </summary>
    public bool HasOperations =>
        DeferredSchedules.Count > 0
        || DelayedRedeliveries.Count > 0
        || ConversationReplies.Count > 0
        || OutgoingOperations.Count > 0;

    /// <summary>
    /// Returns <see langword="true"/> when the batch contains exactly one pooled operation and it is a publish,
    /// allowing the broker to preserve the single native SQL multicast <c>SEND</c> fast path (<c>FR-027</c>).
    /// </summary>
    public bool IsSingleDirectPublishOnly =>
        OutgoingOperations.Count == 1
        && OutgoingOperations[0].Kind == PlannedOutgoingKind.Publish;

    /// <summary>Registers a callback to run after planned settlement operations succeed.</summary>
    public void AddPostCommitCallback(Action callback, ReceivedBrokerMessage? ownerMessage = null)
    {
        ArgumentNullException.ThrowIfNull(callback);
        _postCommitCallbacks ??= [];
        _postCommitCallbacks.Add((ownerMessage, callback));
    }

    /// <summary>Invokes all registered post-commit callbacks in registration order.</summary>
    public void InvokePostCommitCallbacks()
    {
        if (_postCommitCallbacks is null)
        {
            return;
        }

        for (int i = 0; i < _postCommitCallbacks.Count; i++)
        {
            _postCommitCallbacks[i].Callback();
        }
    }

    /// <summary>
    /// Removes all planned operations and post-commit callbacks owned by <paramref name="ownerMessage"/>.
    /// Returns <see langword="false"/> if the owner already has a <see cref="PlannedOutgoingKind.PoisonQuarantine"/> operation.
    /// </summary>
    public bool TryRemoveOwnerOperations(ReceivedBrokerMessage ownerMessage)
    {
        ArgumentNullException.ThrowIfNull(ownerMessage);

        Guid handle = ownerMessage.ConversationHandle;
        long seq = ownerMessage.MessageSequenceNumber;

        for (int i = 0; i < OutgoingOperations.Count; i++)
        {
            PlannedOutgoingOperation op = OutgoingOperations[i];
            if (IsSameOwner(op.OwnerMessage, handle, seq) && op.Kind == PlannedOutgoingKind.PoisonQuarantine)
            {
                return false;
            }
        }

        DeferredSchedules.RemoveAll(op => IsSameOwner(op.OwnerMessage, handle, seq));
        DelayedRedeliveries.RemoveAll(op => IsSameOwner(op.OwnerMessage, handle, seq));
        ConversationReplies.RemoveAll(op => IsSameOwner(op.OwnerMessage, handle, seq));
        OutgoingOperations.RemoveAll(op => IsSameOwner(op.OwnerMessage, handle, seq));
        _postCommitCallbacks?.RemoveAll(cb => cb.OwnerMessage is not null && IsSameOwner(cb.OwnerMessage, handle, seq));

        return true;
    }

    /// <summary>
    /// Returns the distinct owner messages that have at least one planned
    /// <see cref="PlannedOutgoingKind.Send"/> targeting <paramref name="targetServiceUri"/>.
    /// Intentionally ignores <see cref="PlannedOutgoingKind.Publish"/> because publishes skip
    /// missing subscribers instead of failing the owning message.
    /// </summary>
    public List<ReceivedBrokerMessage> FindOwnersWithPlannedSendTo(string targetServiceUri)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(targetServiceUri);

        var owners = new List<ReceivedBrokerMessage>();
        var seen = new HashSet<(Guid Handle, long Seq)>();
        for (int i = 0; i < OutgoingOperations.Count; i++)
        {
            PlannedOutgoingOperation op = OutgoingOperations[i];
            if (op.Kind != PlannedOutgoingKind.Send
                || !string.Equals(op.TargetServiceUri, targetServiceUri, StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            var key = (op.OwnerMessage.ConversationHandle, op.OwnerMessage.MessageSequenceNumber);
            if (seen.Add(key))
            {
                owners.Add(op.OwnerMessage);
            }
        }

        return owners;
    }

    private static bool IsSameOwner(ReceivedBrokerMessage candidate, Guid handle, long seq) =>
        candidate.ConversationHandle == handle && candidate.MessageSequenceNumber == seq;

    internal enum PlannedOutgoingKind
    {
        Send,
        Publish,
        DeadLetter,
        PoisonQuarantine,
    }

    internal sealed record DeferredScheduleOperation(
        ScheduleMessageCommand Command,
        ReceivedBrokerMessage OwnerMessage);

    internal sealed record DelayedRedeliveryOperation(
        EndpointTopologyModel Endpoint,
        MessageEnvelope ParsedEnvelope,
        int DelaySeconds,
        int RetryAttempts,
        ReceivedBrokerMessage OwnerMessage);

    internal sealed record ConversationReplyOperation(
        Guid ConversationHandle,
        ReadOnlyMemory<byte> PayloadBytes,
        ReceivedBrokerMessage OwnerMessage);

    internal sealed record PlannedOutgoingOperation(
        PlannedOutgoingKind Kind,
        string? TargetServiceUri,
        IReadOnlyList<string>? MessageTypes,
        string? PartitionKey,
        ReadOnlyMemory<byte> PayloadBytes,
        MessageEnvelope? ParsedEnvelope,
        ReceivedBrokerMessage OwnerMessage,
        EndpointTopologyModel? DeadLetterEndpoint = null,
        ReceivedBrokerMessage? ReceivedMessage = null,
        DeadLetterReason DeadLetterReason = default,
        FaultMetadata? Fault = null,
        int PoisonRollbackCount = 0);
}
