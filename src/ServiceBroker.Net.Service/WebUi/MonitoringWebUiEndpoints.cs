using Microsoft.Extensions.Options;
using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Service.WebUi;

/// <summary>
/// Maps the embedded, unauthenticated Pipeline Monitoring &amp; Operations WebUI SPA at <c>/</c>
/// (<c>FR-048</c>, <c>OQ-08</c>, <c>ADR-012</c>, <c>NFR-011</c>).
/// </summary>
public static class MonitoringWebUiEndpoints
{
    private const string RootPath = "/";
    private const string HtmlContentType = "text/html; charset=utf-8";
    private const string WebUiResourceName = "ServiceBroker.Net.Service.WebUi.monitoring.html";
    private const string XFrameOptionsHeader = "X-Frame-Options";
    private const string XFrameOptionsValue = "DENY";
    private const string XContentTypeOptionsHeader = "X-Content-Type-Options";
    private const string XContentTypeOptionsValue = "nosniff";
    private const string ReferrerPolicyHeader = "Referrer-Policy";
    private const string ReferrerPolicyValue = "no-referrer";
    private const string ContentSecurityPolicyHeader = "Content-Security-Policy";
    private const string ContentSecurityPolicyValue =
        "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'";

    private static readonly string WebUiHtml = LoadEmbeddedWebUiHtml();

    /// <summary>
    /// Maps <c>GET /</c> returning the self-contained Pipeline Monitoring &amp; Operations WebUI when
    /// <see cref="ManagementOptions.EnableWebUi"/> is <see langword="true"/>.
    /// </summary>
    public static IEndpointRouteBuilder MapServiceBrokerWebUi(this IEndpointRouteBuilder endpoints)
    {
        ArgumentNullException.ThrowIfNull(endpoints);

        endpoints.MapGet(RootPath, (HttpContext httpContext, IOptions<ManagementOptions>? options) =>
        {
            ManagementOptions opts = options?.Value ?? new ManagementOptions();
            if (!opts.EnableWebUi)
            {
                return Results.NotFound();
            }

            httpContext.Response.Headers[XFrameOptionsHeader] = XFrameOptionsValue;
            httpContext.Response.Headers[XContentTypeOptionsHeader] = XContentTypeOptionsValue;
            httpContext.Response.Headers[ReferrerPolicyHeader] = ReferrerPolicyValue;
            httpContext.Response.Headers[ContentSecurityPolicyHeader] = ContentSecurityPolicyValue;

            return Results.Content(WebUiHtml, HtmlContentType);
        })
        .ExcludeFromDescription();

        return endpoints;
    }

    private static string LoadEmbeddedWebUiHtml()
    {
        using Stream stream = typeof(MonitoringWebUiEndpoints).Assembly.GetManifestResourceStream(WebUiResourceName)
            ?? throw new InvalidOperationException($"Embedded WebUI resource '{WebUiResourceName}' was not found.");

        using var reader = new StreamReader(stream);
        return reader.ReadToEnd();
    }
}
