namespace ServiceBroker.Net.Service.Topology;

/// <summary>
/// Describes a native SQL Server Service Broker <c>QUEUE</c> definition.
/// </summary>
/// <param name="SchemaName">Owning SQL schema name.</param>
/// <param name="QueueName">Unqualified SQL queue identifier.</param>
/// <param name="EnableNativePoisonMessageHandling">Whether <c>POISON_MESSAGE_HANDLING (STATUS = ON)</c> is enabled.</param>
public sealed record ServiceBrokerQueueDefinition(
    string SchemaName,
    string QueueName,
    bool EnableNativePoisonMessageHandling = true);
