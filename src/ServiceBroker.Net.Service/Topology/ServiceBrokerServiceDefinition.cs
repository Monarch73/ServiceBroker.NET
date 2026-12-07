namespace ServiceBroker.Net.Service.Topology;

/// <summary>
/// Describes a native SQL Server Service Broker <c>SERVICE</c> bound to a queue and contract(s).
/// </summary>
/// <param name="ServiceUri">Validated Service Broker service URI.</param>
/// <param name="QueueSchemaName">Schema of the backing queue.</param>
/// <param name="QueueName">Unqualified name of the backing queue.</param>
/// <param name="ContractUris">Contracts accepted by this service.</param>
public sealed record ServiceBrokerServiceDefinition(
    string ServiceUri,
    string QueueSchemaName,
    string QueueName,
    IReadOnlyList<string> ContractUris);
