namespace ServiceBroker.Net.Management;

/// <summary>
/// Response returned by <c>GET /api/v1/topology/script</c> (<c>FR-049</c>, <c>NFR-020</c>).
/// </summary>
public sealed record TopologyScriptResponse(
    string SchemaName,
    int SchemaVersion,
    string? GrantRole,
    string Script);
