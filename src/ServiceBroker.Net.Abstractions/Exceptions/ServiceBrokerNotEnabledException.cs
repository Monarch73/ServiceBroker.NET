namespace ServiceBroker.Net.Exceptions;

/// <summary>
/// Exception thrown when the target SQL Server database has Service Broker disabled (<c>is_broker_enabled = 0</c>).
/// </summary>
public sealed class ServiceBrokerNotEnabledException : ServiceBrokerException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="ServiceBrokerNotEnabledException"/> class.
    /// </summary>
    /// <param name="databaseName">The SQL Server database name where Service Broker is disabled.</param>
    public ServiceBrokerNotEnabledException(string databaseName)
        : base($"SQL Server Service Broker is disabled on database '{databaseName}'. Run: ALTER DATABASE [{databaseName?.Replace("]", "]]", StringComparison.Ordinal)}] SET ENABLE_BROKER;")
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(databaseName);
        DatabaseName = databaseName;
    }

    /// <summary>
    /// Gets the database name where Service Broker is disabled.
    /// </summary>
    public string DatabaseName { get; }
}
