namespace ServiceBroker.Net.Security;

/// <summary>
/// Canonical HTTP/2-safe lowercase authentication header names and scheme prefixes shared across
/// <c>ServiceBroker.Net.Client</c> and <c>ServiceBroker.Net.Service</c>.
/// </summary>
public static class BrokerSecurityHeaders
{
    /// <summary>Data-plane gRPC API key header name (<c>"x-sb-api-key"</c>).</summary>
    public const string ApiKeyHeaderName = "x-sb-api-key";

    /// <summary>Management API key header name (<c>"x-api-key"</c>).</summary>
    public const string ManagementApiKeyHeaderName = "x-api-key";

    /// <summary>Standard HTTP/gRPC authorization header name (<c>"authorization"</c>).</summary>
    public const string AuthorizationHeaderName = "authorization";

    /// <summary>Standard OAuth 2.0 Bearer scheme prefix including trailing space (<c>"Bearer "</c>).</summary>
    public const string BearerSchemePrefix = "Bearer ";
}
