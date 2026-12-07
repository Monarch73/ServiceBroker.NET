namespace ServiceBroker.Net.Service.Topology;

/// <summary>
/// Describes a receive endpoint together with its primary and dead-letter queues and services.
/// </summary>
/// <param name="EndpointName">Logical endpoint slug.</param>
/// <param name="QueueName">Primary native queue name.</param>
/// <param name="ServiceUri">Primary native service URI.</param>
/// <param name="DeadLetterQueueName">Paired native DLQ queue name.</param>
/// <param name="DeadLetterServiceUri">Paired native DLQ service URI.</param>
/// <param name="EnableNativePoisonMessageHandling">Whether native poison handling is enabled on the primary queue.</param>
public sealed record EndpointTopologyModel(
    string EndpointName,
    string QueueName,
    string ServiceUri,
    string DeadLetterQueueName,
    string DeadLetterServiceUri,
    bool EnableNativePoisonMessageHandling);
