namespace ServiceBroker.Net.Sagas.Exceptions;

/// <summary>
/// Exception thrown when a saga repository detects an optimistic concurrency conflict or initial-insert
/// primary-key race that requires transaction rollback and bounded retry.
/// </summary>
public sealed class SagaConcurrencyException : SagaException
{
    /// <summary>
    /// Default maximum number of concurrency retry attempts.
    /// </summary>
    public const int DefaultMaxConcurrencyRetries = 5;

    /// <summary>
    /// Default base delay applied before retrying after a concurrency conflict.
    /// </summary>
    public static readonly TimeSpan DefaultRetryBaseDelay = TimeSpan.FromMilliseconds(25);

    /// <summary>
    /// Default upper bound for jittered exponential backoff between concurrency retries.
    /// </summary>
    public static readonly TimeSpan DefaultRetryMaxDelay = TimeSpan.FromMilliseconds(500);

    /// <summary>
    /// Initializes a new instance of the <see cref="SagaConcurrencyException"/> class.
    /// </summary>
    /// <param name="message">The diagnostic error message.</param>
    /// <param name="maxConcurrencyRetries">The maximum retry attempts allowed by the repository policy.</param>
    /// <param name="retryBaseDelay">The base backoff delay for retry jitter calculation.</param>
    /// <param name="retryMaxDelay">The maximum backoff delay for retry jitter calculation.</param>
    /// <param name="innerException">An optional inner persistence exception.</param>
    public SagaConcurrencyException(
        string message,
        int maxConcurrencyRetries = DefaultMaxConcurrencyRetries,
        TimeSpan? retryBaseDelay = null,
        TimeSpan? retryMaxDelay = null,
        Exception? innerException = null)
        : base(message, innerException)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(maxConcurrencyRetries);
        TimeSpan resolvedBase = retryBaseDelay ?? DefaultRetryBaseDelay;
        TimeSpan resolvedMax = retryMaxDelay ?? DefaultRetryMaxDelay;
        ArgumentOutOfRangeException.ThrowIfLessThan(resolvedBase, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfLessThan(resolvedMax, resolvedBase);

        MaxConcurrencyRetries = maxConcurrencyRetries;
        RetryBaseDelay = resolvedBase;
        RetryMaxDelay = resolvedMax;
    }

    /// <summary>
    /// Gets the maximum number of concurrency retry attempts configured for the saga repository.
    /// </summary>
    public int MaxConcurrencyRetries { get; }

    /// <summary>
    /// Gets the base delay used for exponential jittered retry backoff.
    /// </summary>
    public TimeSpan RetryBaseDelay { get; }

    /// <summary>
    /// Gets the maximum delay cap used for exponential jittered retry backoff.
    /// </summary>
    public TimeSpan RetryMaxDelay { get; }
}
