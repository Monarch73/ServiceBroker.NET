using ServiceBroker.Net.Client.Resilience;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Captures the per-item settlements, aggregate resilience outcome, completion mode, and duration
/// produced by dispatching a single batch consumer invocation.
/// </summary>
internal readonly record struct BatchDispatchOutcome(
    IReadOnlyList<DeliveryDispatchResult> ItemResults,
    ResilienceOutcome ResilienceOutcome,
    BatchCompletionMode CompletionMode,
    TimeSpan Elapsed);
