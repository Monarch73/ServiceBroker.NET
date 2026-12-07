namespace ServiceBroker.Net.Service.Topology;

/// <summary>
/// Describes a message type binding inside a Service Broker <c>CONTRACT</c>.
/// </summary>
/// <param name="MessageTypeUri">The bound message type URI.</param>
/// <param name="SentBy">Sender direction (<c>ANY</c>, <c>INITIATOR</c>, or <c>TARGET</c>).</param>
public sealed record ServiceBrokerContractMessageBinding(string MessageTypeUri, string SentBy);
