using System.Security.Claims;
using System.Text.Encodings.Web;
using Microsoft.AspNetCore.Authentication;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Primitives;
using ServiceBroker.Net.Security;
using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// ASP.NET Core authentication handler that validates the <c>x-sb-api-key</c> header
/// against configured SHA-256 digests using constant-time comparison.
/// </summary>
internal sealed class GrpcApiKeyAuthenticationHandler(
    IOptionsMonitor<GrpcApiKeyAuthenticationOptions> options,
    ILoggerFactory logger,
    UrlEncoder encoder,
    IOptions<BrokerSecurityOptions> securityOptions)
    : AuthenticationHandler<GrpcApiKeyAuthenticationOptions>(options, logger, encoder)
{
    private const string GenericFailureReason = "Invalid or missing API key.";

    private readonly IOptions<BrokerSecurityOptions> _securityOptions =
        securityOptions ?? throw new ArgumentNullException(nameof(securityOptions));

    protected override Task<AuthenticateResult> HandleAuthenticateAsync()
    {
        if (!Request.Headers.TryGetValue(BrokerSecurityHeaders.ApiKeyHeaderName, out StringValues headerValues)
            || headerValues.Count != 1)
        {
            return Task.FromResult(AuthenticateResult.Fail(GenericFailureReason));
        }

        string? rawApiKey = headerValues[0];
        if (string.IsNullOrWhiteSpace(rawApiKey))
        {
            return Task.FromResult(AuthenticateResult.Fail(GenericFailureReason));
        }

        IReadOnlyList<ApiKeyCredentialOptions> configuredKeys = _securityOptions.Value.Grpc.ApiKeys;
        if (!ApiKeyHashVerifier.TryVerify(rawApiKey, configuredKeys, out ApiKeyCredentialOptions? matchedKey)
            || matchedKey is null)
        {
            return Task.FromResult(AuthenticateResult.Fail(GenericFailureReason));
        }

        var claims = new List<Claim>(matchedKey.Roles.Count + 2)
        {
            new(ClaimTypes.NameIdentifier, matchedKey.Principal),
            new(ClaimTypes.Name, matchedKey.Principal),
        };

        for (int i = 0; i < matchedKey.Roles.Count; i++)
        {
            string role = matchedKey.Roles[i];
            if (!string.IsNullOrWhiteSpace(role))
            {
                claims.Add(new Claim(ClaimTypes.Role, role.Trim()));
            }
        }

        var identity = new ClaimsIdentity(claims, Scheme.Name);
        var principal = new ClaimsPrincipal(identity);
        var ticket = new AuthenticationTicket(principal, Scheme.Name);
        return Task.FromResult(AuthenticateResult.Success(ticket));
    }
}
