namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Captures the result of pre-batch validation performed by <c>MessageDispatcher.PrepareBatchCandidateAsync</c>.
/// </summary>
internal readonly record struct BatchCandidateResult(
    BatchCandidateKind Kind,
    BufferedBatchItem? Item = null,
    DeliveryDispatchResult? Settlement = null);
