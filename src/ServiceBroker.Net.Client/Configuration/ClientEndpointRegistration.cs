using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Client.Configuration;

internal sealed record ClientEndpointRegistration(
    string EndpointName,
    int ConcurrencyLimit,
    int ReceiveBatchSize,
    TimeSpan ReceiveWaitTimeout,
    bool EnableNativePoisonMessageHandling,
    int PoisonRollbackThreshold,
    UnhandledMessagePolicy UnhandledMessagePolicy,
    ExpiredMessagePolicy ExpiredMessagePolicy,
    IReadOnlyList<ConsumerMessageBinding> ConsumerBindings,
    IReadOnlyList<Type> EndpointConsumeFilterTypes,
    RetryPolicyDefinition ImmediateRetryPolicy,
    RetryPolicyDefinition DelayedRedeliveryPolicy,
    KillSwitchPolicyDefinition? KillSwitchPolicy = null,
    CircuitBreakerPolicyDefinition? CircuitBreakerPolicy = null,
    RateLimitPolicyDefinition? RateLimitPolicy = null,
    bool PublishFaults = false,
    bool IsTemporary = false,
    TimeSpan? OrphanTtl = null,
    bool EnableDeadLetterQueue = true)
{
    public string MetricEndpointName => ServiceBrokerDiagnostics.GetMetricDestinationName(EndpointName, IsTemporary);
}
