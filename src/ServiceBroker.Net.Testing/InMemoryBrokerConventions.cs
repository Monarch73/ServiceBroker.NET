namespace ServiceBroker.Net.Testing;

internal static class InMemoryBrokerConventions
{
    public const string ServiceUriPrefix = "//servicebroker.net/services/";
    public const string MessageContractUri = "//servicebroker.net/v1/contracts/message";

    public static string ExtractEndpointName(string serviceName)
    {
        if (string.IsNullOrWhiteSpace(serviceName))
        {
            return string.Empty;
        }

        if (serviceName.StartsWith(ServiceUriPrefix, StringComparison.OrdinalIgnoreCase))
        {
            return serviceName[ServiceUriPrefix.Length..];
        }

        int lastSlash = serviceName.LastIndexOf('/');
        return lastSlash >= 0 && lastSlash + 1 < serviceName.Length
            ? serviceName[(lastSlash + 1)..]
            : serviceName;
    }
}
