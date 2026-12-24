using ServiceBroker.Net.Security;

namespace ServiceBroker.Net.Client.Security;

/// <summary>
/// Built-in <see cref="IClientCredentialsProvider"/> that attaches a static API key using
/// <see cref="BrokerSecurityHeaders.ApiKeyHeaderName"/> on every outgoing gRPC call.
/// </summary>
internal sealed class StaticApiKeyCredentialsProvider : IClientCredentialsProvider
{
    private readonly string _apiKey;

    public StaticApiKeyCredentialsProvider(string apiKey)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(apiKey);
        _apiKey = apiKey;
    }

    public ValueTask ApplyCredentialsAsync(
        IDictionary<string, string> headers,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(headers);
        headers[BrokerSecurityHeaders.ApiKeyHeaderName] = _apiKey;
        return ValueTask.CompletedTask;
    }
}
