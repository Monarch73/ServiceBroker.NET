namespace ServiceBroker.Net.Service.Topology;

/// <summary>
/// Describes an immutable SQL Server Service Broker <c>CONTRACT</c> definition.
/// </summary>
/// <param name="Uri">Validated Service Broker contract URI.</param>
/// <param name="MessageBindings">Message types and sender directions allowed by the contract.</param>
public sealed record ServiceBrokerContractDefinition(
    string Uri,
    IReadOnlyList<ServiceBrokerContractMessageBinding> MessageBindings);
