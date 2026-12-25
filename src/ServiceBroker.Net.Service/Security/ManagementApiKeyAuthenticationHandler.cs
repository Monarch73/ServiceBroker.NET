using System.Security.Claims;
using System.Text.Encodings.Web;
using Microsoft.AspNetCore.Authentication;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Primitives;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Security;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// ASP.NET Core authentication handler validating the <c>x-api-key</c> header against
/// configured Management API SHA-256 digests using constant-time comparison.
/// </summary>
internal sealed partial class ManagementApiKeyAuthenticationHandler(
    IOptionsMonitor<ManagementApiKeyAuthenticationOptions> options,
    ILoggerFactory logger,
    UrlEncoder encoder,
    IOptions<BrokerSecurityOptions> securityOptions)
    : AuthenticationHandler<ManagementApiKeyAuthenticationOptions>(options, logger, encoder)
{
    private const string AuthOutcomeSucceeded = "succeeded";
    private const string AuthOutcomeFailed = "failed";
    private const string GenericFailureReason = "Invalid or missing API key.";

    private readonly IOptions<BrokerSecurityOptions> _securityOptions =
        securityOptions ?? throw new ArgumentNullException(nameof(securityOptions));

    protected override Task<AuthenticateResult> HandleAuthenticateAsync()
    {
        if (!Request.Headers.TryGetValue(BrokerSecurityHeaders.ManagementApiKeyHeaderName, out StringValues headerValues)
            || headerValues.Count != 1)
        {
            return Task.FromResult(Fail("missing_or_duplicate_header"));
        }

        string? rawApiKey = headerValues[0];
        if (string.IsNullOrWhiteSpace(rawApiKey))
        {
            return Task.FromResult(Fail("empty_header"));
        }

        IReadOnlyList<ApiKeyCredentialOptions> configuredKeys = _securityOptions.Value.Management.ApiKeys;
        if (!ApiKeyHashVerifier.TryVerify(rawApiKey, configuredKeys, out ApiKeyCredentialOptions? matchedKey)
            || matchedKey is null)
        {
            return Task.FromResult(Fail("invalid_api_key"));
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

        LogAuthenticationSucceeded(Logger, matchedKey.Principal, Scheme.Name, Request.Method, Request.Path.Value ?? string.Empty);
        ServiceBrokerMetrics.RecordAuthenticationAttempt(Scheme.Name, AuthOutcomeSucceeded);

        return Task.FromResult(AuthenticateResult.Success(ticket));
    }

    private AuthenticateResult Fail(string reason)
    {
        LogAuthenticationFailed(Logger, Scheme.Name, reason, Request.Method, Request.Path.Value ?? string.Empty);
        ServiceBrokerMetrics.RecordAuthenticationAttempt(Scheme.Name, AuthOutcomeFailed);
        return AuthenticateResult.Fail(GenericFailureReason);
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.ManagementAuthenticationSucceeded,
        EventName = "ManagementAuthenticationSucceeded",
        Level = LogLevel.Debug,
        Message = "Management principal '{PrincipalId}' authenticated via scheme '{Scheme}' for {Method} {Path}.")]
    private static partial void LogAuthenticationSucceeded(ILogger logger, string principalId, string scheme, string method, string path);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.ManagementAuthenticationFailed,
        EventName = "ManagementAuthenticationFailed",
        Level = LogLevel.Warning,
        Message = "Management authentication failed for scheme '{Scheme}' (reason='{Reason}') on {Method} {Path}.")]
    private static partial void LogAuthenticationFailed(ILogger logger, string scheme, string reason, string method, string path);
}
