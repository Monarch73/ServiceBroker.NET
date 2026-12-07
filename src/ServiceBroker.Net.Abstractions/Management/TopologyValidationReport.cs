namespace ServiceBroker.Net.Management;

/// <summary>
/// Response returned by <c>POST /api/v1/topology/validate</c> (<c>FR-049</c>).
/// </summary>
public sealed record TopologyValidationReport(
    bool IsValid,
    string SqlTarget,
    string? DatabaseName,
    int? EngineEdition,
    int? SchemaVersion,
    IReadOnlyList<string> MissingObjects,
    IReadOnlyList<string> Errors);
