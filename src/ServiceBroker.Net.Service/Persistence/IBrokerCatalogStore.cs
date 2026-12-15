namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Persistence abstraction for reading Service Broker catalog and DMV diagnostics snapshots (<c>FR-048</c>, <c>FR-049</c>).
/// </summary>
public interface IBrokerCatalogStore
{
    /// <summary>
    /// Gets a credential-redacted description of the target SQL Server (<c>DataSource/InitialCatalog</c>).
    /// </summary>
    string TargetDescription { get; }

    /// <summary>
    /// Reads a live catalog and DMV diagnostics snapshot for <paramref name="schemaName"/>.
    /// </summary>
    /// <param name="schemaName">The target SQL schema name.</param>
    /// <param name="maxTransmissionQueueErrors">Maximum number of transmission queue errors to return.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>The captured catalog snapshot.</returns>
    Task<BrokerDiagnosticsCatalogSnapshot> ReadDiagnosticsSnapshotAsync(
        string schemaName,
        int maxTransmissionQueueErrors,
        CancellationToken cancellationToken = default);
}
