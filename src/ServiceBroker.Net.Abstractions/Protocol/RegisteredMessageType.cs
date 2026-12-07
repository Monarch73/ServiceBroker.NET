namespace ServiceBroker.Net.Protocol;

/// <summary>
/// Metadata describing a registered logical message contract.
/// </summary>
/// <param name="ClrType">The .NET CLR contract type.</param>
/// <param name="PrimaryUrn">The primary logical URN identifier.</param>
/// <param name="MessageTypes">Ordered logical URN hierarchy (concrete type first, followed by opted-in base/interface URNs).</param>
/// <param name="SchemaVersion">The integer schema version (default 1).</param>
public sealed record RegisteredMessageType(
    Type ClrType,
    string PrimaryUrn,
    IReadOnlyList<string> MessageTypes,
    int SchemaVersion);
