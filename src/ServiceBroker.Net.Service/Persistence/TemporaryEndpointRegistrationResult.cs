namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Result returned by <see cref="ITemporaryEndpointStore.RegisterOrRenewAsync"/>.
/// </summary>
/// <param name="Outcome">The atomic registration outcome.</param>
/// <param name="Record">The persisted or conflicting row when applicable.</param>
/// <param name="ConflictDetail">Optional diagnostic detail describing why registration could not proceed.</param>
public sealed record TemporaryEndpointRegistrationResult(
    TemporaryEndpointRegistrationOutcome Outcome,
    TemporaryEndpointRecord? Record = null,
    string? ConflictDetail = null);
