using Microsoft.Extensions.Options;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Configuration;

internal sealed class SqlServerTransportOptionsValidator : IValidateOptions<SqlServerTransportOptions>
{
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
