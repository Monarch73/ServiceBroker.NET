namespace ServiceBroker.Net.Exceptions;

/// <summary>
/// Exception thrown when registering a new temporary receive endpoint would exceed the broker's
/// configured <c>MaxTemporaryEndpoints</c> capacity limit.
/// </summary>
public sealed class TemporaryEndpointLimitExceededException : ServiceBrokerException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="TemporaryEndpointLimitExceededException"/> class.
    /// </summary>
    /// <param name="endpointName">The temporary endpoint name whose registration was rejected.</param>
    /// <param name="maxTemporaryEndpoints">The configured maximum number of temporary endpoints, or <c>0</c> if unspecified by the server.</param>
    public TemporaryEndpointLimitExceededException(string endpointName, int maxTemporaryEndpoints)
        : this(
            endpointName,
            maxTemporaryEndpoints,
            maxTemporaryEndpoints > 0
                ? $"Temporary endpoint '{endpointName}' cannot be registered because the broker has reached its MaxTemporaryEndpoints limit ({maxTemporaryEndpoints})."
                : $"Temporary endpoint '{endpointName}' cannot be registered because the broker has reached its maximum temporary endpoint limit.",
            innerException: null)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="TemporaryEndpointLimitExceededException"/> class with a custom message and optional inner exception.
    /// </summary>
    /// <param name="endpointName">The temporary endpoint name whose registration was rejected.</param>
    /// <param name="maxTemporaryEndpoints">The configured maximum number of temporary endpoints, or <c>0</c> if unspecified by the server.</param>
    /// <param name="message">The diagnostic error message.</param>
    /// <param name="innerException">The optional inner exception.</param>
    public TemporaryEndpointLimitExceededException(
        string endpointName,
        int maxTemporaryEndpoints,
        string message,
        Exception? innerException = null)
        : base(message, innerException)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        EndpointName = endpointName;
        MaxTemporaryEndpoints = maxTemporaryEndpoints;
    }

    /// <summary>
    /// Gets the temporary endpoint name whose registration was rejected.
    /// </summary>
    public string EndpointName { get; }

    /// <summary>
    /// Gets the configured maximum number of temporary endpoints, or <c>0</c> if not provided by the server.
    /// </summary>
    public int MaxTemporaryEndpoints { get; }
}
