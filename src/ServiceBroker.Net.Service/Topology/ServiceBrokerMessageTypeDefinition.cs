namespace ServiceBroker.Net.Service.Topology;

/// <summary>
/// Describes a SQL Server Service Broker <c>MESSAGE TYPE</c> definition.
/// </summary>
/// <param name="Uri">Validated Service Broker message type URI.</param>
/// <param name="Validation">Validation clause (always <c>NONE</c> for v1 UTF-8 JSON envelopes per <c>ADR-002</c>).</param>
public sealed record ServiceBrokerMessageTypeDefinition(string Uri, string Validation = "NONE");
