using System.Net;
using System.Security.Claims;
using System.Text.Encodings.Web;
using Microsoft.AspNetCore.Authentication;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Primitives;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Fail-closed ASP.NET Core authentication handler that trusts identity headers only when the
/// raw TCP peer IP (captured prior to <c>UseForwardedHeaders</c>) matches <see cref="TrustedProxyMatcher"/>.
/// </summary>
internal sealed partial class ManagementForwardedHeadersAuthenticationHandler(
    IOptionsMonitor<ManagementForwardedHeadersAuthenticationOptions> options,
    ILoggerFactory logger,
    UrlEncoder encoder,
    IOptions<BrokerSecurityOptions> securityOptions,
    TrustedProxyMatcher trustedProxyMatcher)
    : AuthenticationHandler<ManagementForwardedHeadersAuthenticationOptions>(options, logger, encoder)
{
    public const string RawRemoteIpItemKey = "ServiceBroker.Management.RawRemoteIpAddress";

    private const string AuthOutcomeSucceeded = "succeeded";
    private const string AuthOutcomeFailed = "failed";
    private const string GenericFailureReason = "Trusted reverse-proxy identity verification failed.";

    private readonly IOptions<BrokerSecurityOptions> _securityOptions =
        securityOptions ?? throw new ArgumentNullException(nameof(securityOptions));
    private readonly TrustedProxyMatcher _trustedProxyMatcher =
        trustedProxyMatcher ?? throw new ArgumentNullException(nameof(trustedProxyMatcher));

    protected override Task<AuthenticateResult> HandleAuthenticateAsync()
    {
        ForwardedHeadersSecurityOptions? forwarded = _securityOptions.Value.Management.ForwardedHeaders;
        if (forwarded is null)
        {
            return Task.FromResult(Fail("forwarded_headers_not_configured"));
        }

        IPAddress? rawRemoteIp = Context.Items.TryGetValue(RawRemoteIpItemKey, out object? captured)
            ? captured as IPAddress
            : Context.Connection.RemoteIpAddress;

        if (!_trustedProxyMatcher.IsTrusted(rawRemoteIp))
        {
            return Task.FromResult(Fail("untrusted_proxy"));
        }

        if (forwarded.RequireHttpsForwardedProto && !HasValidHttpsForwardedProto())
        {
            return Task.FromResult(Fail("https_forwarded_proto_required"));
        }

        if (!Request.Headers.TryGetValue(forwarded.UserHeaderName, out StringValues userValues)
            || userValues.Count != 1)
        {
            return Task.FromResult(Fail("missing_or_duplicate_user_header"));
        }

        string? rawUser = userValues[0];
        if (string.IsNullOrWhiteSpace(rawUser) || ContainsControlCharacters(rawUser))
        {
            return Task.FromResult(Fail("invalid_user_header"));
        }

        string principalId = rawUser.Trim();
        var claims = new List<Claim>
        {
            new(ClaimTypes.NameIdentifier, principalId),
            new(ClaimTypes.Name, principalId),
        };

        if (!string.IsNullOrWhiteSpace(forwarded.RolesHeaderName)
            && Request.Headers.TryGetValue(forwarded.RolesHeaderName, out StringValues roleValues)
            && !TryAppendRoles(claims, roleValues, forwarded.RoleDelimiters))
        {
            return Task.FromResult(Fail("invalid_roles_header"));
        }

        var identity = new ClaimsIdentity(claims, Scheme.Name);
        var principal = new ClaimsPrincipal(identity);
        var ticket = new AuthenticationTicket(principal, Scheme.Name);

        LogAuthenticationSucceeded(Logger, principalId, Scheme.Name, Request.Method, Request.Path.Value ?? string.Empty);
        ServiceBrokerMetrics.RecordAuthenticationAttempt(Scheme.Name, AuthOutcomeSucceeded);

        return Task.FromResult(AuthenticateResult.Success(ticket));
    }

    private bool HasValidHttpsForwardedProto() =>
        string.Equals(Request.Scheme, Uri.UriSchemeHttps, StringComparison.OrdinalIgnoreCase);

    private static bool TryAppendRoles(List<Claim> claims, StringValues roleValues, List<string> delimiters)
    {
        string[] separators = delimiters.Count > 0
            ? [.. delimiters.Where(static d => !string.IsNullOrEmpty(d))]
            : [",", ";", " "];

        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        for (int i = 0; i < roleValues.Count; i++)
        {
            string? headerValue = roleValues[i];
            if (headerValue is null)
            {
                continue;
            }

            if (ContainsControlCharacters(headerValue))
            {
                return false;
            }

            string[] tokens = headerValue.Split(separators, StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
            for (int j = 0; j < tokens.Length; j++)
            {
                string role = tokens[j];
                if (!string.IsNullOrWhiteSpace(role) && seen.Add(role))
                {
                    claims.Add(new Claim(ClaimTypes.Role, role));
                }
            }
        }

        return true;
    }

    private static bool ContainsControlCharacters(string value)
    {
        foreach (char c in value)
        {
            if (c is '\r' or '\n' or '\0' || char.IsControl(c))
            {
                return true;
            }
        }

        return false;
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
