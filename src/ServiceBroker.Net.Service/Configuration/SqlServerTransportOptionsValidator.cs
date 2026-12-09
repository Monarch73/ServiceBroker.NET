using Microsoft.Extensions.Options;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Configuration;

internal sealed class SqlServerTransportOptionsValidator : IValidateOptions<SqlServerTransportOptions>
{
    private const int MinSystemWorkerReceiveBatchSize = 1;
    private const int MinClientCreditsPerStream = 1;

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

        if (options.DefaultRequestTimeout <= TimeSpan.Zero)
        {
            return ValidateOptionsResult.Fail("DefaultRequestTimeout must be greater than zero.");
        }

        if (options.SystemWorkerReceiveBatchSize is < MinSystemWorkerReceiveBatchSize or > SqlServiceBrokerTransport.MaxReceiveBatchSize)
        {
            return ValidateOptionsResult.Fail(
                $"SystemWorkerReceiveBatchSize must be between {MinSystemWorkerReceiveBatchSize} and {SqlServiceBrokerTransport.MaxReceiveBatchSize}.");
        }

        if (options.DefaultPoisonRollbackThreshold is < PoisonMessageGuard.MinRollbackThreshold or > PoisonMessageGuard.MaxRollbackThreshold)
        {
            return ValidateOptionsResult.Fail(
                $"DefaultPoisonRollbackThreshold must be between {PoisonMessageGuard.MinRollbackThreshold} and {PoisonMessageGuard.MaxRollbackThreshold}.");
        }

        if (options.MaxClientCreditsPerStream < MinClientCreditsPerStream)
        {
            return ValidateOptionsResult.Fail(
                $"MaxClientCreditsPerStream must be at least {MinClientCreditsPerStream}.");
        }

        try
        {
            ConnectionPoolGuard.Validate(options);
        }
        catch (ServiceBrokerConfigurationException ex)
        {
            return ValidateOptionsResult.Fail(ex.Message);
        }

        return ValidateOptionsResult.Success;
    }
}
