namespace ServiceBroker.Net.Exceptions;

/// <summary>
/// Exception thrown when <c>ServiceBroker.Net.Service</c> connects to an unsupported SQL engine edition
/// (such as Azure SQL Database Single DB / Elastic Pool, <c>EngineEdition = 5</c>).
/// </summary>
public sealed class ServiceBrokerUnsupportedEngineException : ServiceBrokerException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="ServiceBrokerUnsupportedEngineException"/> class.
    /// </summary>
    /// <param name="engineEdition">The reported SQL Server <c>SERVERPROPERTY('EngineEdition')</c> value.</param>
    /// <param name="message">The diagnostic message explaining the platform boundary.</param>
    public ServiceBrokerUnsupportedEngineException(int engineEdition, string message)
        : base(message)
    {
        EngineEdition = engineEdition;
    }

    /// <summary>
    /// Gets the unsupported SQL Server engine edition code.
    /// </summary>
    public int EngineEdition { get; }
}
