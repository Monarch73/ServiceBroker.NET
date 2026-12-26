using System.Data;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Sagas;

namespace ServiceBroker.Net.EntityFrameworkCore.Configuration;

/// <summary>
/// Configuration options for <c>EntityFrameworkSagaRepository&lt;TState, TDbContext&gt;</c>.
/// </summary>
public sealed class EfCoreSagaRepositoryOptions
{
    /// <summary>
    /// Default maximum number of optimistic concurrency retry attempts.
    /// </summary>
    public const int DefaultMaxConcurrencyRetries = 5;

    /// <summary>
    /// Default base exponential backoff delay between optimistic concurrency retries.
    /// </summary>
    public static readonly TimeSpan DefaultRetryBaseDelay = TimeSpan.FromMilliseconds(25);

    /// <summary>
    /// Default upper bound for jittered exponential backoff between optimistic concurrency retries.
    /// </summary>
    public static readonly TimeSpan DefaultRetryMaxDelay = TimeSpan.FromMilliseconds(500);

    private const double MinJitterFactor = 0.5;
    private const double MaxJitterFactor = 1.0;
    private const int MaxBackoffExponent = 10;

    /// <summary>
    /// Gets or sets the concurrency control strategy used for saga instance updates.
    /// </summary>
    public SagaConcurrencyMode ConcurrencyMode { get; set; } = SagaConcurrencyMode.Optimistic;

    /// <summary>
    /// Gets or sets the selected pessimistic row-locking strategy kind.
    /// </summary>
    public SagaLockStrategyKind LockStrategyKind { get; set; } = SagaLockStrategyKind.AutoDetect;

    /// <summary>
    /// Gets or sets the custom lock strategy CLR type when <see cref="LockStrategyKind"/> is
    /// <see cref="SagaLockStrategyKind.Custom"/>.
    /// </summary>
    public Type? CustomLockStrategyType { get; set; }

    /// <summary>
    /// Gets or sets the transaction isolation level used when the repository owns its database transaction.
    /// </summary>
    public IsolationLevel IsolationLevel { get; set; } = IsolationLevel.ReadCommitted;

    /// <summary>
    /// Gets or sets the maximum number of retry attempts after an optimistic concurrency conflict
    /// or initial-insert primary-key race.
    /// </summary>
    public int MaxConcurrencyRetries { get; set; } = DefaultMaxConcurrencyRetries;

    /// <summary>
    /// Gets or sets the base backoff delay applied before retrying after a concurrency conflict.
    /// </summary>
    public TimeSpan RetryBaseDelay { get; set; } = DefaultRetryBaseDelay;

    /// <summary>
    /// Gets or sets the maximum backoff delay cap applied when retrying after a concurrency conflict.
    /// </summary>
    public TimeSpan RetryMaxDelay { get; set; } = DefaultRetryMaxDelay;

    /// <summary>
    /// Validates all option bounds and throws <see cref="ServiceBrokerConfigurationException"/>
    /// when any configured value is invalid.
    /// </summary>
    public void Validate()
    {
        if (MaxConcurrencyRetries < 0)
        {
            throw new ServiceBrokerConfigurationException(
                $"{nameof(MaxConcurrencyRetries)} must be non-negative, but was {MaxConcurrencyRetries}.");
        }

        if (RetryBaseDelay < TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException(
                $"{nameof(RetryBaseDelay)} must be non-negative, but was {RetryBaseDelay}.");
        }

        if (RetryMaxDelay < RetryBaseDelay)
        {
            throw new ServiceBrokerConfigurationException(
                $"{nameof(RetryMaxDelay)} ({RetryMaxDelay}) must be greater than or equal to {nameof(RetryBaseDelay)} ({RetryBaseDelay}).");
        }

        if (LockStrategyKind == SagaLockStrategyKind.Custom && CustomLockStrategyType is null)
        {
            throw new ServiceBrokerConfigurationException(
                $"{nameof(CustomLockStrategyType)} must be specified when {nameof(LockStrategyKind)} is {nameof(SagaLockStrategyKind.Custom)}.");
        }
    }

    internal static TimeSpan ComputeRetryDelay(
        int attemptNumber,
        TimeSpan baseDelay,
        TimeSpan maxDelay)
    {
        if (baseDelay <= TimeSpan.Zero || maxDelay <= TimeSpan.Zero)
        {
            return TimeSpan.Zero;
        }

        int exponent = Math.Clamp(attemptNumber - 1, 0, MaxBackoffExponent);
        double scaledTicks = baseDelay.Ticks * Math.Pow(2, exponent);
        double cappedTicks = Math.Min(maxDelay.Ticks, scaledTicks);
        double jitter = MinJitterFactor + (Random.Shared.NextDouble() * (MaxJitterFactor - MinJitterFactor));
        long jitteredTicks = (long)Math.Round(Math.Clamp(cappedTicks * jitter, 0, maxDelay.Ticks));
        return TimeSpan.FromTicks(jitteredTicks);
    }
}
