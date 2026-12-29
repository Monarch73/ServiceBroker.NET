using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Configuration;

internal sealed class SqlServerTransportOptionsValidator(
    ILogger<SqlServerTransportOptionsValidator>? logger = null) : IValidateOptions<SqlServerTransportOptions>
{
    private const int MinSystemWorkerReceiveBatchSize = 1;
    private const int MinClientCreditsPerStream = 1;

    private int _poolWarningLogged;

    public ValidateOptionsResult Validate(string? name, SqlServerTransportOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        if (string.IsNullOrWhiteSpace(options.ConnectionString))
        {
            return ValidateOptionsResult.Fail("SqlServerTransportOptions.ConnectionString must not be empty.");
        }

        if (options.MaxMessageSizeBytes <= 0 || options.MaxBatchPayloadBytes <= 0)
        {
            return ValidateOptionsResult.Fail("MaxMessageSizeBytes and MaxBatchPayloadBytes must be positive.");
        }

        if (options.DeliveryLeaseTimeout <= TimeSpan.Zero)
        {
            return ValidateOptionsResult.Fail("DeliveryLeaseTimeout must be greater than zero.");
        }

        if (options.MaxDeliveryLeaseDuration < options.DeliveryLeaseTimeout)
        {
            return ValidateOptionsResult.Fail("MaxDeliveryLeaseDuration must be greater than or equal to DeliveryLeaseTimeout.");
        }

        if (options.ShutdownTimeout < TimeSpan.Zero)
        {
            return ValidateOptionsResult.Fail("ShutdownTimeout must not be negative.");
        }

        if (options.SqlStartupLoginRetryTimeout < TimeSpan.Zero)
        {
            return ValidateOptionsResult.Fail("SqlStartupLoginRetryTimeout must not be negative.");
        }

        if (options.DefaultRequestTimeout <= TimeSpan.Zero)
        {
            return ValidateOptionsResult.Fail("DefaultRequestTimeout must be greater than zero.");
        }

        if (options.SystemWorkerReceiveBatchSize is < MinSystemWorkerReceiveBatchSize or > ServiceBrokerServiceDefaults.MaxReceiveBatchSize)
        {
            return ValidateOptionsResult.Fail(
                $"SystemWorkerReceiveBatchSize must be between {MinSystemWorkerReceiveBatchSize} and {ServiceBrokerServiceDefaults.MaxReceiveBatchSize}.");
        }

        if (options.DefaultPoisonRollbackThreshold is < ServiceBrokerServiceDefaults.MinPoisonRollbackThreshold or > ServiceBrokerServiceDefaults.MaxPoisonRollbackThreshold)
        {
            return ValidateOptionsResult.Fail(
                $"DefaultPoisonRollbackThreshold must be between {ServiceBrokerServiceDefaults.MinPoisonRollbackThreshold} and {ServiceBrokerServiceDefaults.MaxPoisonRollbackThreshold}.");
        }

        if (options.MaxClientCreditsPerStream < MinClientCreditsPerStream)
        {
            return ValidateOptionsResult.Fail(
                $"MaxClientCreditsPerStream must be at least {MinClientCreditsPerStream}.");
        }

        if (options.DialogPoolSize is < ServiceBrokerServiceDefaults.MinDialogPoolSize or > ServiceBrokerServiceDefaults.MaxDialogPoolSize)
        {
            return ValidateOptionsResult.Fail(
                $"DialogPoolSize must be between {ServiceBrokerServiceDefaults.MinDialogPoolSize} and {ServiceBrokerServiceDefaults.MaxDialogPoolSize} (configured: {options.DialogPoolSize}).");
        }

        if (options.MaxDialogAge <= TimeSpan.Zero)
        {
            return ValidateOptionsResult.Fail("MaxDialogAge must be greater than zero.");
        }

        if (options.MaxMessagesPerDialog < 1)
        {
            return ValidateOptionsResult.Fail("MaxMessagesPerDialog must be at least 1.");
        }

        if (options.MaxTotalSqlReceiveWorkers < 1)
        {
            return ValidateOptionsResult.Fail("MaxTotalSqlReceiveWorkers must be at least 1.");
        }

        if (options.SubscriptionCacheTtl < TimeSpan.Zero)
        {
            return ValidateOptionsResult.Fail("SubscriptionCacheTtl cannot be negative.");
        }

        if (options.MaxMulticastBatchSize is < ServiceBrokerServiceDefaults.MinMulticastBatchSize or > ServiceBrokerServiceDefaults.MaxMulticastBatchSize)
        {
            return ValidateOptionsResult.Fail(
                $"MaxMulticastBatchSize must be between {ServiceBrokerServiceDefaults.MinMulticastBatchSize} and {ServiceBrokerServiceDefaults.MaxMulticastBatchSize} (configured: {options.MaxMulticastBatchSize}).");
        }

        if (options.MaxTemporaryEndpoints is < ServiceBrokerServiceDefaults.MinMaxTemporaryEndpoints or > ServiceBrokerServiceDefaults.MaxAllowedTemporaryEndpoints)
        {
            return ValidateOptionsResult.Fail(
                $"MaxTemporaryEndpoints must be between {ServiceBrokerServiceDefaults.MinMaxTemporaryEndpoints} and {ServiceBrokerServiceDefaults.MaxAllowedTemporaryEndpoints} (configured: {options.MaxTemporaryEndpoints}).");
        }

        if (options.TemporaryEndpointReaperInterval < ServiceBrokerServiceDefaults.MinTemporaryEndpointReaperInterval)
        {
            return ValidateOptionsResult.Fail(
                $"TemporaryEndpointReaperInterval must be at least {ServiceBrokerServiceDefaults.MinTemporaryEndpointReaperInterval.TotalSeconds} second(s).");
        }

        TimeSpan minTtl = TimeSpan.FromSeconds(ServiceBrokerServiceDefaults.MinTemporaryEndpointTtlSeconds);
        TimeSpan maxTtl = TimeSpan.FromSeconds(ServiceBrokerServiceDefaults.MaxTemporaryEndpointTtlSeconds);
        if (options.MaxTemporaryEndpointTtl < minTtl || options.MaxTemporaryEndpointTtl > maxTtl)
        {
            return ValidateOptionsResult.Fail(
                $"MaxTemporaryEndpointTtl must be between {minTtl} and {maxTtl} (configured: {options.MaxTemporaryEndpointTtl}).");
        }

        if (options.RecurringMisfireGracePeriod < ServiceBrokerServiceDefaults.MinRecurringMisfireGracePeriod
            || options.RecurringMisfireGracePeriod > ServiceBrokerServiceDefaults.MaxRecurringMisfireGracePeriod)
        {
            return ValidateOptionsResult.Fail(
                $"RecurringMisfireGracePeriod must be between {ServiceBrokerServiceDefaults.MinRecurringMisfireGracePeriod} and {ServiceBrokerServiceDefaults.MaxRecurringMisfireGracePeriod} (configured: {options.RecurringMisfireGracePeriod}).");
        }

        ValidateOptionsResult deadLetterRoutingResult = DeadLetterRoutingValidator.ValidateTransportOptions(options);
        if (deadLetterRoutingResult.Failed)
        {
            return deadLetterRoutingResult;
        }

        ValidateOptionsResult alternateEndpointResult = AlternateEndpointValidator.ValidateTransportOptions(options);
        if (alternateEndpointResult.Failed)
        {
            return alternateEndpointResult;
        }

        if (options.MaxAlternateRoutingHops is < AlternateRoutingHops.MinMaxHops or > AlternateRoutingHops.MaxAllowedHops)
        {
            return ValidateOptionsResult.Fail(
                $"MaxAlternateRoutingHops must be between {AlternateRoutingHops.MinMaxHops} and {AlternateRoutingHops.MaxAllowedHops} (configured: {options.MaxAlternateRoutingHops}).");
        }

        ILogger? warningLogger = logger is not null && Volatile.Read(ref _poolWarningLogged) == 0
            ? new PoolWarningOnceLogger(this, logger)
            : null;

        try
        {
            ConnectionPoolGuard.Validate(options.ConnectionString, options.MaxTotalSqlReceiveWorkers, warningLogger);
        }
        catch (ServiceBrokerConfigurationException ex)
        {
            return ValidateOptionsResult.Fail(ex.Message);
        }

        return ValidateOptionsResult.Success;
    }

    private sealed class PoolWarningOnceLogger(SqlServerTransportOptionsValidator owner, ILogger inner) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => inner.BeginScope(state);

        public bool IsEnabled(LogLevel logLevel) =>
            Volatile.Read(ref owner._poolWarningLogged) == 0 && inner.IsEnabled(logLevel);

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            if (Interlocked.Exchange(ref owner._poolWarningLogged, 1) == 0)
            {
                inner.Log(logLevel, eventId, state, exception, formatter);
            }
        }
    }
}
