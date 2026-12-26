namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Classifies the outcome of pre-batch validation for a single received delivery.
/// </summary>
internal enum BatchCandidateKind
{
    /// <summary>The delivery passed all pre-batch checks and may be buffered for batch execution.</summary>
    ReadyToBuffer = 0,

    /// <summary>The delivery was already settled (invalid, expired, unhandled, RPC fault, or single-consumer dispatch).</summary>
    AlreadySettled = 1,
}
