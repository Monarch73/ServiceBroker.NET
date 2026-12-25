namespace ServiceBroker.Net.Exceptions;

/// <summary>
/// Exception thrown when a receive endpoint's circuit breaker is open and fast-fails a delivery without invoking the consumer.
/// </summary>
public sealed class CircuitBreakerOpenException : ServiceBrokerException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="CircuitBreakerOpenException"/> class.
    /// </summary>
    /// <param name="endpointName">The receive endpoint name whose circuit breaker is open.</param>
    /// <param name="retryAfter">The remaining duration before the circuit breaker allows a probe attempt.</param>
    /// <param name="message">An optional diagnostic error message.</param>
    public CircuitBreakerOpenException(string endpointName, TimeSpan retryAfter, string? message = null)
        : base(BuildMessage(endpointName, retryAfter, message))
    {
        EndpointName = endpointName;
        RetryAfter = retryAfter < TimeSpan.Zero ? TimeSpan.Zero : retryAfter;
    }

    /// <summary>
    /// Gets the receive endpoint name whose circuit breaker is open.
    /// </summary>
    public string EndpointName { get; }

    /// <summary>
    /// Gets the remaining duration before the circuit breaker transitions to half-open to allow a probe attempt.
    /// </summary>
    public TimeSpan RetryAfter { get; }

    private static string BuildMessage(string endpointName, TimeSpan retryAfter, string? message)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);

        if (!string.IsNullOrWhiteSpace(message))
        {
            return message;
        }

        TimeSpan effectiveRetryAfter = retryAfter < TimeSpan.Zero ? TimeSpan.Zero : retryAfter;
        return $"Circuit breaker is open for endpoint '{endpointName}'. Retry after {effectiveRetryAfter.TotalSeconds:F1}s.";
    }
}
