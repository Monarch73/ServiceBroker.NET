using Microsoft.Extensions.Options;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Configuration;

/// <summary>
/// Validates the alternate endpoints that receive publishes without a matching subscriber.
/// </summary>
internal static class AlternateEndpointValidator
{
    /// <summary>
    /// Validates <see cref="SqlServerTransportOptions.AlternateEndpoint"/> and
    /// <see cref="SqlServerTransportOptions.AlternateEndpointsByMessageType"/>. A blank global endpoint means "not configured".
    /// </summary>
    public static ValidateOptionsResult ValidateTransportOptions(SqlServerTransportOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        try
        {
            if (!string.IsNullOrWhiteSpace(options.AlternateEndpoint))
            {
                ValidateDurableEndpoint(options.AlternateEndpoint);
            }

            foreach ((string messageTypeUrn, string endpointName) in options.AlternateEndpointsByMessageType)
            {
                DefaultMessageTypeNameFormatter.ValidateUrn(messageTypeUrn, requireCanonicalMessageFormat: false);
                ValidateDurableEndpoint(endpointName);
            }
        }
        catch (ServiceBrokerConfigurationException ex)
        {
            return ValidateOptionsResult.Fail($"Invalid alternate endpoint configuration: {ex.Message}");
        }

        return ValidateOptionsResult.Success;
    }

    private static void ValidateDurableEndpoint(string? endpointName)
    {
        string validEndpoint = SqlIdentifierValidator.ValidateEndpointName(endpointName);
        if (validEndpoint.StartsWith(ServiceBrokerServiceDefaults.TemporaryEndpointPrefix, StringComparison.OrdinalIgnoreCase))
        {
            throw new ServiceBrokerConfigurationException(
                $"Endpoint '{validEndpoint}' is a temporary endpoint. Alternate endpoints must be durable.");
        }
    }
}
