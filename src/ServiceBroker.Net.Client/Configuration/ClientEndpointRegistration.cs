using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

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

    public IReadOnlyList<SubscriptionBinding> SubscriptionBindings { get; init; } = [];

    public bool HasBatchConsumers
    {
        get
        {
            for (int i = 0; i < ConsumerBindings.Count; i++)
            {
                if (ConsumerBindings[i].IsBatch)
                {
                    return true;
                }
            }

            return false;
        }
    }

    public bool AllowPipelinedBatchDelivery => HasBatchConsumers;

    public int EffectiveInitialCredits
    {
        get
        {
            long effective = ComputeRawEffectiveInitialCredits();
            return effective > int.MaxValue ? int.MaxValue : (int)effective;
        }
    }

    internal long ComputeRawEffectiveInitialCredits()
    {
        long batchCredits = 0;
        for (int i = 0; i < ConsumerBindings.Count; i++)
        {
            if (ConsumerBindings[i].BatchOptions is { } batch)
            {
                batchCredits += (long)Math.Max(0, batch.MessageLimit) * Math.Max(0, batch.ConcurrencyLimit);
            }
        }

        return Math.Max(ConcurrencyLimit, batchCredits);
    }

    public int EffectiveReceiveBatchSize
    {
        get
        {
            int maxBatchLimit = 0;
            for (int i = 0; i < ConsumerBindings.Count; i++)
            {
                if (ConsumerBindings[i].BatchOptions is { } batch && batch.MessageLimit > maxBatchLimit)
                {
                    maxBatchLimit = batch.MessageLimit;
                }
            }

            return Math.Clamp(Math.Max(ReceiveBatchSize, maxBatchLimit), 1, ServiceBrokerClientDefaults.MaxReceiveBatchSize);
        }
    }
}
