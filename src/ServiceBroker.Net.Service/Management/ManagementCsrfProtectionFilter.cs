using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Primitives;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Security;

namespace ServiceBroker.Net.Service.Management;

/// <summary>
/// Endpoint filter enforcing CSRF defenses on cookie-authenticated state-changing Management API requests
/// (<c>POST</c>, <c>PUT</c>, <c>PATCH</c>, <c>DELETE</c>).
/// </summary>
internal sealed partial class ManagementCsrfProtectionFilter(
    ILogger<ManagementCsrfProtectionFilter> logger,
    IOptions<BrokerSecurityOptions>? securityOptions = null) : IEndpointFilter
{
    private const string CsrfDeniedOperation = "management.csrf";
    private const string CsrfProblemTitle = "CSRF validation failed";
    private const string SecFetchSiteHeaderName = "Sec-Fetch-Site";
    private const string OriginHeaderName = "Origin";

    private readonly ILogger<ManagementCsrfProtectionFilter> _logger =
        logger ?? throw new ArgumentNullException(nameof(logger));
    private readonly IOptions<BrokerSecurityOptions>? _securityOptions = securityOptions;

    public ValueTask<object?> InvokeAsync(EndpointFilterInvocationContext context, EndpointFilterDelegate next)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(next);

        HttpContext httpContext = context.HttpContext;
        if (!IsMutatingMethod(httpContext.Request.Method) || !RequiresCsrfCheck(httpContext))
        {
            return next(context);
        }

        string? failureReason = ValidateCsrfHeaders(httpContext.Request);
        if (failureReason is null)
        {
            return next(context);
        }

        LogCsrfRejected(
            _logger,
            failureReason,
            httpContext.Request.Method,
            httpContext.Request.Path.Value ?? string.Empty);
        ServiceBrokerMetrics.RecordAuthorizationDenied(CsrfDeniedOperation, BrokerSecuritySchemes.ManagementCookie);

        return ValueTask.FromResult<object?>(Results.Problem(
            title: CsrfProblemTitle,
            detail: "The request failed cross-site request forgery (CSRF) protection checks.",
            statusCode: StatusCodes.Status403Forbidden));
    }

    internal static bool IsMutatingMethod(string method) =>
        HttpMethods.IsPost(method)
        || HttpMethods.IsPut(method)
        || HttpMethods.IsPatch(method)
        || HttpMethods.IsDelete(method);

    private bool RequiresCsrfCheck(HttpContext httpContext)
    {
        if (string.Equals(
            httpContext.User.Identity?.AuthenticationType,
            BrokerSecuritySchemes.ManagementCookie,
            StringComparison.Ordinal))
        {
            return true;
        }

        ManagementSecurityOptions? management = _securityOptions?.Value.Management;
        if (management?.Mode == ManagementAuthMode.OpenIdConnect
            && management.OpenIdConnect is { } oidc
            && httpContext.Request.Cookies.ContainsKey(oidc.CookieName))
        {
            return true;
        }

        return false;
    }

    private static string? ValidateCsrfHeaders(HttpRequest request)
    {
        if (request.Headers.TryGetValue(SecFetchSiteHeaderName, out StringValues secFetchSiteValues))
        {
            if (secFetchSiteValues.Count != 1)
            {
                return "duplicate_sec_fetch_site";
            }

            string? secFetchSite = secFetchSiteValues[0]?.Trim();
            if (!string.Equals(secFetchSite, "same-origin", StringComparison.OrdinalIgnoreCase)
                && !string.Equals(secFetchSite, "none", StringComparison.OrdinalIgnoreCase))
            {
                return "invalid_sec_fetch_site";
            }
        }

        if (request.Headers.TryGetValue(OriginHeaderName, out StringValues originValues))
        {
            if (originValues.Count != 1)
            {
                return "duplicate_origin";
            }

            if (!IsMatchingOrigin(originValues[0], request))
            {
                return "origin_mismatch";
            }
        }

        if (!request.Headers.TryGetValue(ServiceBrokerServiceDefaults.ManagementCsrfHeaderName, out StringValues requestedWithValues)
            || requestedWithValues.Count != 1
            || !string.Equals(requestedWithValues[0], ServiceBrokerServiceDefaults.ManagementCsrfHeaderValue, StringComparison.Ordinal))
        {
            return "missing_or_invalid_requested_with";
        }

        return null;
    }

    private static bool IsMatchingOrigin(string? originHeader, HttpRequest request)
    {
        if (!Uri.TryCreate(originHeader, UriKind.Absolute, out Uri? originUri)
            || !string.Equals(originUri.Scheme, request.Scheme, StringComparison.OrdinalIgnoreCase)
            || !request.Host.HasValue)
        {
            return false;
        }

        string requestHost = request.Host.Host;
        if (!string.Equals(originUri.Host, requestHost, StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        int originPort = originUri.IsDefaultPort ? GetDefaultPort(originUri.Scheme) : originUri.Port;
        int requestPort = request.Host.Port ?? GetDefaultPort(request.Scheme);
        return originPort == requestPort;
    }

    private static int GetDefaultPort(string scheme) =>
        string.Equals(scheme, Uri.UriSchemeHttps, StringComparison.OrdinalIgnoreCase) ? 443 : 80;

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.ManagementCsrfRejected,
        EventName = "ManagementCsrfRejected",
        Level = LogLevel.Warning,
        Message = "Management CSRF check rejected request (reason='{Reason}') for {Method} {Path}.")]
    private static partial void LogCsrfRejected(ILogger logger, string reason, string method, string path);
}
