namespace ServiceBroker.Net.Exceptions;

/// <summary>
/// Exception thrown in <c>ValidateOnly</c> mode when required SQL Server Service Broker topology objects are missing.
/// </summary>
public sealed class TopologyValidationException : ServiceBrokerException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="TopologyValidationException"/> class.
    /// </summary>
    /// <param name="message">The summary validation error message.</param>
    /// <param name="missingObjects">The list of missing SQL Server Service Broker objects.</param>
    public TopologyValidationException(string message, IReadOnlyList<string> missingObjects)
        : base(message)
    {
        ArgumentNullException.ThrowIfNull(missingObjects);
        MissingObjects = missingObjects;
    }

    /// <summary>
    /// Gets the missing SQL Server Service Broker objects identified during validation.
    /// </summary>
    public IReadOnlyList<string> MissingObjects { get; }
}
