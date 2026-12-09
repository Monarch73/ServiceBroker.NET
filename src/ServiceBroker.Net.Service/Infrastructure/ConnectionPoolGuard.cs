using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Service.Infrastructure;

/// <summary>
/// Validates ADO.NET SQL connection pool sizing and MARS constraints at startup (<c>NFR-018</c>, <c>SPEC-09</c> Section 3.2).
/// </summary>
public static partial class ConnectionPoolGuard
{
    /// <summary>
    /// Reserved background worker connections: 1 bus cleaner + 1 delayed retry worker + 1 reply endpoint worker (<c>SPEC-09</c> §3.1).
    /// </summary>
    public const int ReservedSystemWorkerConnections = 3;

    private const double PoolUtilizationWarningRatio = 0.7;

    /// <summary>
    /// Validates <paramref name="options"/> against the SQL connection string pool configuration.
    /// Throws <see cref="ServiceBrokerConfigurationException"/> on guaranteed pool starvation or MARS enabled;
    /// logs a warning when utilization exceeds 70% of <c>Max Pool Size</c>.
    /// </summary>
    /// <param name="options">The service transport options to validate.</param>
    /// <param name="logger">Optional logger receiving pool utilization warnings.</param>
    public static void Validate(SqlServerTransportOptions options, ILogger? logger = null)
    {
        ArgumentNullException.ThrowIfNull(options);

        if (options.DialogPoolSize is < ServiceBrokerServiceDefaults.MinDialogPoolSize or > ServiceBrokerServiceDefaults.MaxDialogPoolSize)
        {
            throw new ServiceBrokerConfigurationException(
                $"DialogPoolSize must be between {ServiceBrokerServiceDefaults.MinDialogPoolSize} and {ServiceBrokerServiceDefaults.MaxDialogPoolSize} (configured: {options.DialogPoolSize}).");
        }

        if (options.MaxDialogAge <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException("MaxDialogAge must be greater than zero.");
        }

        if (options.MaxMessagesPerDialog < 1)
        {
            throw new ServiceBrokerConfigurationException("MaxMessagesPerDialog must be at least 1.");
        }

        if (options.MaxTotalSqlReceiveWorkers < 1)
        {
            throw new ServiceBrokerConfigurationException("MaxTotalSqlReceiveWorkers must be at least 1.");
        }

        if (options.SubscriptionCacheTtl < TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException("SubscriptionCacheTtl cannot be negative.");
        }

        if (options.MaxMulticastBatchSize is < ServiceBrokerServiceDefaults.MinMulticastBatchSize or > ServiceBrokerServiceDefaults.MaxMulticastBatchSize)
        {
            throw new ServiceBrokerConfigurationException(
                $"MaxMulticastBatchSize must be between {ServiceBrokerServiceDefaults.MinMulticastBatchSize} and {ServiceBrokerServiceDefaults.MaxMulticastBatchSize} (configured: {options.MaxMulticastBatchSize}).");
        }

        if (string.IsNullOrWhiteSpace(options.ConnectionString))
        {
            return;
        }

        SqlConnectionStringBuilder builder;
        try
        {
            builder = new SqlConnectionStringBuilder(options.ConnectionString);
        }
        catch (Exception ex) when (ex is ArgumentException or FormatException or KeyNotFoundException)
        {
            throw new ServiceBrokerConfigurationException(
                "SQL Server connection string is invalid. (Connection details redacted.)",
                ex);
        }

        string safeTarget = SqlConnectionFactory.RedactConnectionString(options.ConnectionString);

        if (builder.MultipleActiveResultSets)
        {
            throw new ServiceBrokerConfigurationException(
                $"SQL Server connection string for {safeTarget} must not enable MultipleActiveResultSets=True (MARS is unsupported for transactional Service Broker receive workers per SPEC-09).");
        }

        if (!builder.Pooling)
        {
            return;
        }

        int maxPoolSize = builder.MaxPoolSize;
        int dedicatedWorkers = options.MaxTotalSqlReceiveWorkers + ReservedSystemWorkerConnections;

        if (dedicatedWorkers >= maxPoolSize)
        {
            throw new ServiceBrokerConfigurationException(
                $"SQL connection pool starvation detected for {safeTarget}: dedicated Service Broker worker budget ({dedicatedWorkers} = {options.MaxTotalSqlReceiveWorkers} receive workers + {ReservedSystemWorkerConnections} system workers) meets or exceeds Max Pool Size ({maxPoolSize}). Increase 'Max Pool Size' in the SQL connection string or lower MaxTotalSqlReceiveWorkers.");
        }

        if (dedicatedWorkers > maxPoolSize * PoolUtilizationWarningRatio && logger is not null)
        {
            LogPoolUtilizationWarning(logger, safeTarget, dedicatedWorkers, maxPoolSize);
        }
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.PoolUtilizationWarning,
        Level = LogLevel.Warning,
        Message = "SQL connection pool utilization for {Target} is high: {DedicatedWorkers} dedicated worker connections exceed 70% of Max Pool Size ({MaxPoolSize}). Consider increasing 'Max Pool Size'.")]
    private static partial void LogPoolUtilizationWarning(ILogger logger, string target, int dedicatedWorkers, int maxPoolSize);
}
