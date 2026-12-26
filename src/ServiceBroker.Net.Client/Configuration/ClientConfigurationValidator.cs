using System.Text.RegularExpressions;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Client.Configuration;

internal static partial class ClientConfigurationValidator
{
    internal const string EndpointNamePattern = "^[a-z0-9][a-z0-9\\-_]{0,63}$";

    [GeneratedRegex(EndpointNamePattern, RegexOptions.CultureInvariant)]
    private static partial Regex EndpointNameRegex();

    public static void ValidateEndpointName(string? endpointName)
    {
        if (string.IsNullOrWhiteSpace(endpointName) || !EndpointNameRegex().IsMatch(endpointName))
        {
            throw new ServiceBrokerConfigurationException(
                $"Invalid receive endpoint name '{endpointName}'. Endpoint names must match '{EndpointNamePattern}'.");
        }
    }

    public static void ValidateOptions(ServiceBrokerClientOptions options, bool hasCredentialsProvider = false)
    {
        ArgumentNullException.ThrowIfNull(options);

        if (options.ServiceAddress is null)
        {
            throw new ServiceBrokerConfigurationException("ServiceBrokerClientOptions.ServiceAddress is required.");
        }

        if (options.MaxMessageSizeBytes <= 0)
        {
            throw new ServiceBrokerConfigurationException("ServiceBrokerClientOptions.MaxMessageSizeBytes must be greater than zero.");
        }

        if (options.MaxBatchPayloadBytes <= 0)
        {
            throw new ServiceBrokerConfigurationException("ServiceBrokerClientOptions.MaxBatchPayloadBytes must be greater than zero.");
        }

        if (options.ShutdownTimeout <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException("ServiceBrokerClientOptions.ShutdownTimeout must be greater than zero.");
        }

        if (options.DefaultRequestTimeout <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException("ServiceBrokerClientOptions.DefaultRequestTimeout must be greater than zero.");
        }

        if (options.GrpcKeepAlivePingDelay <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException("ServiceBrokerClientOptions.GrpcKeepAlivePingDelay must be greater than zero.");
        }

        if (options.GrpcKeepAlivePingTimeout <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException("ServiceBrokerClientOptions.GrpcKeepAlivePingTimeout must be greater than zero.");
        }

        bool hasAnyCredentials = options.CredentialsProvider is not null || hasCredentialsProvider;
        if (hasAnyCredentials
            && options.ServiceAddress.IsAbsoluteUri
            && string.Equals(options.ServiceAddress.Scheme, Uri.UriSchemeHttp, StringComparison.OrdinalIgnoreCase)
            && !options.AllowInsecureCredentials)
        {
            throw new ServiceBrokerConfigurationException(
                "Client credentials cannot be sent over an insecure 'http://' ServiceAddress unless ServiceBrokerClientOptions.AllowInsecureCredentials is explicitly set to true.");
        }

        if (options.ClientCertificate is not null)
        {
            if (!options.ServiceAddress.IsAbsoluteUri
                || !string.Equals(options.ServiceAddress.Scheme, Uri.UriSchemeHttps, StringComparison.OrdinalIgnoreCase))
            {
                throw new ServiceBrokerConfigurationException(
                    "ServiceBrokerClientOptions.ClientCertificate requires an 'https://' ServiceAddress.");
            }

            if (!options.ClientCertificate.HasPrivateKey)
            {
                throw new ServiceBrokerConfigurationException(
                    "ServiceBrokerClientOptions.ClientCertificate must include a private key.");
            }
        }
    }

    public static void ValidateEndpoint(ReceiveEndpointConfigurator endpoint)
    {
        ArgumentNullException.ThrowIfNull(endpoint);

        if (endpoint.ConcurrencyLimit < 1)
        {
            throw new ServiceBrokerConfigurationException(
                $"Endpoint '{endpoint.EndpointName}' ConcurrencyLimit must be >= 1.");
        }

        if (endpoint.ReceiveBatchSize < 1 || endpoint.ReceiveBatchSize > ServiceBrokerClientDefaults.MaxReceiveBatchSize)
        {
            throw new ServiceBrokerConfigurationException(
                $"Endpoint '{endpoint.EndpointName}' ReceiveBatchSize must be between 1 and {ServiceBrokerClientDefaults.MaxReceiveBatchSize}.");
        }

        if (endpoint.PoisonRollbackThreshold < 1 || endpoint.PoisonRollbackThreshold >= ServiceBrokerClientDefaults.SqlServerPoisonRollbackLimit)
        {
            throw new ServiceBrokerConfigurationException(
                $"Endpoint '{endpoint.EndpointName}' PoisonRollbackThreshold must be between 1 and {ServiceBrokerClientDefaults.MaxPoisonRollbackThreshold} (strictly below SQL Server's {ServiceBrokerClientDefaults.SqlServerPoisonRollbackLimit}-rollback queue shutdown threshold).");
        }

        if (endpoint.ReceiveWaitTimeout <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException(
                $"Endpoint '{endpoint.EndpointName}' ReceiveWaitTimeout must be greater than zero.");
        }

        if (endpoint.IsTemporary
            && (endpoint.TtlAfterDisconnect < ServiceBrokerClientDefaults.MinTemporaryEndpointTtl
                || endpoint.TtlAfterDisconnect > ServiceBrokerClientDefaults.MaxTemporaryEndpointTtl))
        {
            throw new ServiceBrokerConfigurationException(
                $"Temporary endpoint '{endpoint.EndpointName}' TtlAfterDisconnect must be between " +
                $"{ServiceBrokerClientDefaults.MinTemporaryEndpointTtl} and {ServiceBrokerClientDefaults.MaxTemporaryEndpointTtl}.");
        }
    }

    public static List<Type> GetConsumedMessageTypes(Type consumerType)
    {
        ArgumentNullException.ThrowIfNull(consumerType);
        return consumerType.GetInterfaces()
            .Where(static i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IConsumer<>))
            .Select(static i => i.GetGenericArguments()[0])
            .ToList();
    }

    public static List<Type> ValidateAndGetConsumedMessageTypes(Type consumerType)
    {
        ArgumentNullException.ThrowIfNull(consumerType);
        List<Type> consumedTypes = GetConsumedMessageTypes(consumerType);
        if (consumerType.IsAbstract || consumerType.IsInterface || consumedTypes.Count == 0)
        {
            throw new ServiceBrokerConfigurationException(
                $"Type '{consumerType.FullName}' must be a concrete class implementing at least one IConsumer<TMessage> interface.");
        }

        return consumedTypes;
    }
}
