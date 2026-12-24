using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Security;

namespace ServiceBroker.Net.Client.Security;

/// <summary>
/// Built-in <see cref="IClientCredentialsProvider"/> that invokes a caller-supplied delegate on every outgoing
/// gRPC call to attach a freshly resolved Bearer token without recreating the underlying <c>GrpcChannel</c>.
/// </summary>
internal sealed class DelegateBearerTokenCredentialsProvider : IClientCredentialsProvider
{
    private const string BearerSchemeName = "Bearer";

    private readonly Func<CancellationToken, ValueTask<string>> _tokenProvider;

    public DelegateBearerTokenCredentialsProvider(Func<CancellationToken, ValueTask<string>> tokenProvider)
    {
        ArgumentNullException.ThrowIfNull(tokenProvider);
        _tokenProvider = tokenProvider;
    }

    public async ValueTask ApplyCredentialsAsync(
        IDictionary<string, string> headers,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(headers);

        string? rawToken = await _tokenProvider(cancellationToken).ConfigureAwait(false);
        string candidate = rawToken?.Trim() ?? string.Empty;
        if (candidate.Length >= BearerSchemeName.Length
            && candidate.StartsWith(BearerSchemeName, StringComparison.OrdinalIgnoreCase)
            && (candidate.Length == BearerSchemeName.Length || char.IsWhiteSpace(candidate[BearerSchemeName.Length])))
        {
            candidate = candidate[BearerSchemeName.Length..].Trim();
        }

        if (string.IsNullOrWhiteSpace(candidate))
        {
            throw new BrokerAuthenticationException("Bearer token provider returned an empty or whitespace token.");
        }

        headers[BrokerSecurityHeaders.AuthorizationHeaderName] = $"{BrokerSecurityHeaders.BearerSchemePrefix}{candidate}";
    }
}
