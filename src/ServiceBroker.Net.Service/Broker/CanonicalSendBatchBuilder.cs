using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Accumulates pooled-dialog <c>SEND</c> and multicast publish operations for a single SQL transaction,
/// assigns dialog slots (reusing one unordered round-robin slot per target), and emits one execution step
/// per logical operation in original arrival order in <c>O(N)</c> time.
/// Deadlock freedom is guaranteed by pre-locking all distinct dialogs in ascending
/// <see cref="System.Data.SqlTypes.SqlGuid"/> conversation-handle order before the first <c>SEND</c>.
/// </summary>
internal sealed class CanonicalSendBatchBuilder
{
    private readonly Dictionary<string, int> _unorderedSlotsByTarget = new(StringComparer.OrdinalIgnoreCase);
    private readonly List<CanonicalExecutionStep> _steps = [];
    private List<Action>? _postCommitCallbacks;
    private int _nextSequence;

    /// <summary>Gets the number of planned logical operations in this builder.</summary>
    public int Count => _steps.Count;

    /// <summary>
    /// Resolves the dialog slot index for <paramref name="targetServiceUri"/>.
    /// Sends without a <paramref name="partitionKey"/> reuse a single round-robin slot per target within the transaction.
    /// </summary>
    public int SelectSlot(IDialogPool dialogPool, string targetServiceUri, string? partitionKey)
    {
        ArgumentNullException.ThrowIfNull(dialogPool);
        ArgumentException.ThrowIfNullOrWhiteSpace(targetServiceUri);

        if (!string.IsNullOrEmpty(partitionKey))
        {
            return dialogPool.SelectSlot(partitionKey, targetServiceUri);
        }

        if (!_unorderedSlotsByTarget.TryGetValue(targetServiceUri, out int slotIndex))
        {
            slotIndex = dialogPool.SelectSlot(null, targetServiceUri);
            _unorderedSlotsByTarget[targetServiceUri] = slotIndex;
        }

        return slotIndex;
    }

    /// <summary>
    /// Appends a single resolved point-to-point <c>SEND</c> operation while recording its original arrival sequence.
    /// </summary>
    public void AddSend(
        string targetServiceUri,
        int slotIndex,
        string messageTypeUri,
        ReadOnlyMemory<byte> payloadBytes,
        string? contractUri = null,
        Action? onSent = null,
        ReceivedBrokerMessage? ownerMessage = null,
        bool skipIfEndpointNotFound = false,
        Action<EndpointNotFoundException>? onSkippedMissingEndpoint = null,
        string? fallbackTargetServiceUri = null,
        Action<EndpointNotFoundException>? onFallbackUsed = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(targetServiceUri);
        ArgumentOutOfRangeException.ThrowIfNegative(slotIndex);
        ArgumentException.ThrowIfNullOrWhiteSpace(messageTypeUri);

        int seq = _nextSequence++;
        var send = new CanonicalDialogSend(
            targetServiceUri,
            slotIndex,
            messageTypeUri,
            payloadBytes,
            contractUri,
            seq,
            onSent,
            ownerMessage,
            skipIfEndpointNotFound,
            onSkippedMissingEndpoint,
            fallbackTargetServiceUri,
            onFallbackUsed);
        _steps.Add(new CanonicalExecutionStep([send], ownerMessage));
    }

    /// <summary>
    /// Appends a publish fan-out operation preserved as a single native SQL Server multicast <c>SEND</c> step.
    /// </summary>
    public void AddMulticastPublish(
        IReadOnlyList<(string TargetServiceUri, int SlotIndex)> targets,
        string messageTypeUri,
        ReadOnlyMemory<byte> payloadBytes,
        Action? onSent = null,
        ReceivedBrokerMessage? ownerMessage = null,
        bool skipIfEndpointNotFound = false,
        Action<string, EndpointNotFoundException>? onSkippedMissingEndpoint = null,
        Func<IBrokerTransactionContext, CancellationToken, Task>? onAllTargetsMissingAsync = null,
        (string TargetServiceUri, int SlotIndex)? alternateLockTarget = null)
    {
        ArgumentNullException.ThrowIfNull(targets);
        ArgumentException.ThrowIfNullOrWhiteSpace(messageTypeUri);

        if (targets.Count == 0)
        {
            return;
        }

        int seq = _nextSequence++;
        var items = new CanonicalDialogSend[targets.Count];
        for (int i = 0; i < targets.Count; i++)
        {
            (string targetServiceUri, int slotIndex) = targets[i];
            ArgumentException.ThrowIfNullOrWhiteSpace(targetServiceUri);
            ArgumentOutOfRangeException.ThrowIfNegative(slotIndex);

            Action<EndpointNotFoundException>? perTargetSkip = onSkippedMissingEndpoint is null
                ? null
                : ex => onSkippedMissingEndpoint(targetServiceUri, ex);

            items[i] = new CanonicalDialogSend(
                targetServiceUri,
                slotIndex,
                messageTypeUri,
                payloadBytes,
                ContractUri: null,
                OriginalSequence: seq,
                OnSent: onSent,
                OwnerMessage: ownerMessage,
                SkipIfEndpointNotFound: skipIfEndpointNotFound,
                OnSkippedMissingEndpoint: perTargetSkip);
        }

        _steps.Add(new CanonicalExecutionStep(
            items,
            ownerMessage,
            OnCompleted: null,
            OnAllTargetsMissingAsync: onAllTargetsMissingAsync,
            AlternateLockTarget: alternateLockTarget));
    }

    /// <summary>
    /// Registers a metric or log callback to run strictly after the planned sends succeed (and commit, when applicable).
    /// </summary>
    public void AddPostCommitCallback(Action callback)
    {
        ArgumentNullException.ThrowIfNull(callback);
        _postCommitCallbacks ??= [];
        _postCommitCallbacks.Add(callback);
    }

    /// <summary>
    /// Returns the execution steps in original arrival order in <c>O(N)</c> time.
    /// </summary>
    public CanonicalExecutionStep[] BuildExecutionPlan() =>
        _steps.Count == 0 ? [] : [.. _steps];

    /// <summary>
    /// Executes all registered post-commit callbacks in registration order.
    /// </summary>
    public void InvokePostCommitCallbacks()
    {
        if (_postCommitCallbacks is null)
        {
            return;
        }

        for (int i = 0; i < _postCommitCallbacks.Count; i++)
        {
            _postCommitCallbacks[i]();
        }
    }
}
