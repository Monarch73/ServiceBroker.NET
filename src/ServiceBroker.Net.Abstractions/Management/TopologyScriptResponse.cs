namespace ServiceBroker.Net.Management;

/// <summary>
/// Response returned by <c>GET /api/v1/topology/script</c> (<c>FR-049</c>, <c>NFR-020</c>).
/// </summary>
/// <param name="SchemaName">The SQL Server schema name targeted by the script.</param>
/// <param name="SchemaVersion">The topology schema version represented by the script.</param>
/// <param name="GrantRole">Optional runtime SQL role or user included in least-privilege grants.</param>
/// <param name="Script">The idempotent T-SQL provisioning script.</param>
/// <param name="SqlProducerRole">Optional T-SQL producer role granted <c>EXECUTE</c>-only access to <c>sp_Send</c> and <c>sp_Publish</c>.</param>
public sealed record TopologyScriptResponse(
    string SchemaName,
    int SchemaVersion,
    string? GrantRole,
    string Script,
    string? SqlProducerRole = null);
