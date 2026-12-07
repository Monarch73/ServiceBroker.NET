namespace ServiceBroker.Net.Exceptions;

/// <summary>
/// Exception thrown when the database metadata schema version is newer than the running service supports.
/// </summary>
public sealed class IncompatibleSchemaVersionException : ServiceBrokerException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="IncompatibleSchemaVersionException"/> class.
    /// </summary>
    /// <param name="databaseVersion">The schema version recorded in the database.</param>
    /// <param name="maxSupportedVersion">The highest schema version supported by the running service.</param>
    public IncompatibleSchemaVersionException(int databaseVersion, int maxSupportedVersion)
        : base($"Database schema version {databaseVersion} is newer than maximum supported service schema version {maxSupportedVersion}.")
    {
        DatabaseVersion = databaseVersion;
        MaxSupportedVersion = maxSupportedVersion;
    }

    /// <summary>
    /// Gets the metadata schema version found in the database.
    /// </summary>
    public int DatabaseVersion { get; }

    /// <summary>
    /// Gets the maximum metadata schema version supported by the service.
    /// </summary>
    public int MaxSupportedVersion { get; }
}
