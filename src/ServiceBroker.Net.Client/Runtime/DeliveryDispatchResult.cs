using ServiceBroker.Net.Client.Resilience;
using ServiceBroker.Net.Client.Transport;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Pairs a broker settlement request produced by <see cref="MessageDispatcher"/> with its
/// classified <see cref="ResilienceOutcome"/> for kill switch feedback.
/// </summary>
internal readonly record struct DeliveryDispatchResult(
    DeliverySettlementRequest Settlement,
    ResilienceOutcome Outcome);
