using System.Data;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Outbox;

namespace ServiceBroker.Net.EntityFrameworkCore.Configuration;

/// <summary>
/// Configuration options for the EF Core transactional outbox and consumer inbox integration.
/// </summary>
public sealed class EfCoreOutboxOptions : OutboxOptions
{
    /// <summary>Maximum permitted value for <see cref="OutboxOptions.QueryMessageLimit"/>.</summary>
    public const int MaxQueryMessageLimit = 10_000;

    /// <summary>Maximum permitted value for <see cref="OutboxOptions.CleanupBatchSize"/>.</summary>
    public const int MaxCleanupBatchSize = 50_000;

    /// <summary>Gets or sets the transaction isolation level used by the consumer inbox filter.</summary>
    public IsolationLevel IsolationLevel { get; set; } = IsolationLevel.ReadCommitted;

    /// <summary>
    /// Gets or sets whether scoped <c>IPublishEndpoint</c> and <c>ISendEndpointProvider</c> registrations
    /// are decorated to capture outgoing messages in the transactional outbox.
    /// </summary>
    public bool UseBusOutbox { get; set; }

    /// <summary>Gets or sets the selected outbox row-claiming lock strategy kind.</summary>
    public OutboxLockStrategyKind LockStrategyKind { get; set; } = OutboxLockStrategyKind.AutoDetect;

    /// <summary>
    /// Gets or sets the custom lock strategy CLR type when <see cref="LockStrategyKind"/> is
    /// <see cref="OutboxLockStrategyKind.Custom"/>.
    /// </summary>
    public Type? CustomLockStrategyType { get; set; }

    /// <summary>
    /// Validates all option bounds and throws <see cref="ServiceBrokerConfigurationException"/>
    /// when any configured value is invalid.
    /// </summary>
    public void Validate()
    {
        if (QueryDelay <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException(
                $"{nameof(QueryDelay)} must be greater than zero, but was {QueryDelay}.");
        }

        if (QueryMessageLimit is < 1 or > MaxQueryMessageLimit)
        {
            throw new ServiceBrokerConfigurationException(
                $"{nameof(QueryMessageLimit)} must be between 1 and {MaxQueryMessageLimit}, but was {QueryMessageLimit}.");
        }

        if (LockDuration <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException(
                $"{nameof(LockDuration)} must be greater than zero, but was {LockDuration}.");
        }

        if (DuplicateDetectionWindow <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException(
                $"{nameof(DuplicateDetectionWindow)} must be greater than zero, but was {DuplicateDetectionWindow}.");
        }

        if (OutboxRetentionWindow is { } retention && retention < TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException(
                $"{nameof(OutboxRetentionWindow)} must be null or non-negative, but was {retention}.");
        }

        if (InboxCleanupInterval <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException(
                $"{nameof(InboxCleanupInterval)} must be greater than zero, but was {InboxCleanupInterval}.");
        }

        if (CleanupBatchSize is < 1 or > MaxCleanupBatchSize)
        {
            throw new ServiceBrokerConfigurationException(
                $"{nameof(CleanupBatchSize)} must be between 1 and {MaxCleanupBatchSize}, but was {CleanupBatchSize}.");
        }

        if (DeliveryRetryBaseDelay <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException(
                $"{nameof(DeliveryRetryBaseDelay)} must be greater than zero, but was {DeliveryRetryBaseDelay}.");
        }

        if (DeliveryRetryMaxDelay < DeliveryRetryBaseDelay)
        {
            throw new ServiceBrokerConfigurationException(
                $"{nameof(DeliveryRetryMaxDelay)} ({DeliveryRetryMaxDelay}) must be greater than or equal to {nameof(DeliveryRetryBaseDelay)} ({DeliveryRetryBaseDelay}).");
        }

        if (LockStrategyKind == OutboxLockStrategyKind.Custom && CustomLockStrategyType is null)
        {
            throw new ServiceBrokerConfigurationException(
                $"{nameof(CustomLockStrategyType)} must be specified when {nameof(LockStrategyKind)} is {nameof(OutboxLockStrategyKind.Custom)}.");
        }
    }
}
