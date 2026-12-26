using Microsoft.Extensions.Configuration;
using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Client.Configuration;

/// <summary>
/// Configuration-binding convenience extensions for <see cref="ServiceBrokerClientOptions"/>.
/// </summary>
public static class ServiceBrokerClientOptionsConfigurationExtensions
{
    /// <summary>
    /// The default connection string name inspected under <c>ConnectionStrings</c>.
    /// </summary>
    public const string DefaultConnectionName = "servicebroker";

    /// <summary>
    /// The fallback configuration key for the broker gRPC address.
    /// </summary>
    public const string GrpcAddressConfigKey = "ServiceBroker:GrpcAddress";

    /// <summary>
    /// The secondary fallback configuration key for the broker service address.
    /// </summary>
    public const string ServiceAddressConfigKey = "ServiceBroker:ServiceAddress";

    /// <summary>
    /// Configures <see cref="ServiceBrokerClientOptions.ServiceAddress"/> from <paramref name="configuration"/>
    /// using the precedence <c>ConnectionStrings:{connectionName}</c>, then <c>ServiceBroker:GrpcAddress</c>,
    /// then <c>ServiceBroker:ServiceAddress</c>. Leaves <see cref="ServiceBrokerClientOptions.ServiceAddress"/>
    /// unchanged when none of the keys contain a non-whitespace value.
    /// </summary>
    /// <param name="options">The client options instance to update.</param>
    /// <param name="configuration">The configuration source to read from.</param>
    /// <param name="connectionName">The connection string name under <c>ConnectionStrings</c> (defaults to <see cref="DefaultConnectionName"/>).</param>
    /// <returns>The updated <see cref="ServiceBrokerClientOptions"/> instance.</returns>
    /// <exception cref="ServiceBrokerConfigurationException">
    /// Thrown when the selected configuration value is not a valid absolute <c>http://</c> or <c>https://</c> URI.
    /// </exception>
    public static ServiceBrokerClientOptions UseServiceAddressFromConfiguration(
        this ServiceBrokerClientOptions options,
        IConfiguration configuration,
        string connectionName = DefaultConnectionName)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(configuration);
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionName);

        (string ConfigKey, string? RawValue)[] candidates =
        [
            ($"ConnectionStrings:{connectionName}", configuration.GetConnectionString(connectionName)),
            (GrpcAddressConfigKey, configuration[GrpcAddressConfigKey]),
            (ServiceAddressConfigKey, configuration[ServiceAddressConfigKey]),
        ];

        foreach ((string configKey, string? rawValue) in candidates)
        {
            if (string.IsNullOrWhiteSpace(rawValue))
            {
                continue;
            }

            string trimmed = rawValue.Trim();
            if (!Uri.TryCreate(trimmed, UriKind.Absolute, out Uri? uri)
                || (!string.Equals(uri.Scheme, Uri.UriSchemeHttp, StringComparison.OrdinalIgnoreCase)
                    && !string.Equals(uri.Scheme, Uri.UriSchemeHttps, StringComparison.OrdinalIgnoreCase)))
            {
                throw new ServiceBrokerConfigurationException(
                    $"Configuration key '{configKey}' must contain a valid absolute http or https URI.");
            }

            options.ServiceAddress = uri;
            return options;
        }

        return options;
    }
}
