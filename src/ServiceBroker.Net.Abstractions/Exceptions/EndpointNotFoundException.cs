namespace ServiceBroker.Net.Exceptions;

/// <summary>
/// Exception thrown when sending, requesting, or routing to a local receive endpoint that does not exist
/// in the current broker database (<c>FR-010</c>).
/// </summary>
public sealed class EndpointNotFoundException : ServiceBrokerException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="EndpointNotFoundException"/> class.
    /// </summary>
    /// <param name="endpointName">The missing logical endpoint name.</param>
    /// <param name="targetServiceUri">Optional Service Broker target service URI.</param>
    public EndpointNotFoundException(string endpointName, string? targetServiceUri = null)
        : this(
            endpointName,
            BuildDefaultMessage(endpointName),
            innerException: null,
            targetServiceUri)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="EndpointNotFoundException"/> class with a custom message and optional inner exception.
    /// </summary>
    /// <param name="endpointName">The missing logical endpoint name.</param>
    /// <param name="message">The diagnostic error message (must not include database, server, or login names).</param>
    /// <param name="innerException">An optional inner exception.</param>
    /// <param name="targetServiceUri">Optional Service Broker target service URI.</param>
    public EndpointNotFoundException(
        string endpointName,
        string message,
        Exception? innerException = null,
        string? targetServiceUri = null)
        : base(message, innerException)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        EndpointName = endpointName;
        TargetServiceUri = targetServiceUri;
    }

    /// <summary>
    /// Gets the missing logical endpoint name.
    /// </summary>
    public string EndpointName { get; }

    /// <summary>
    /// Gets the optional Service Broker target service URI that was not found.
    /// </summary>
    public string? TargetServiceUri { get; }

    private static string BuildDefaultMessage(string endpointName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        return $"Endpoint '{endpointName}' does not exist in the current broker database. Configure the endpoint on ServiceBroker.Net.Service, pre-provision it, or start its consumer at least once before sending.";
    }
}
