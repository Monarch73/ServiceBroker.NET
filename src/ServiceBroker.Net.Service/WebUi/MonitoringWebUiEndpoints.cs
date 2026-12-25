using System.Security.Cryptography;
using System.Text;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Service.WebUi;

/// <summary>
/// Maps the embedded Pipeline Monitoring &amp; Operations WebUI SPA shell at <c>/</c> with a strict
/// startup-computed SHA-256 script-hash CSP and <c>Cache-Control: no-store</c>
/// (<c>FR-048</c>, <c>OQ-08</c>, <c>ADR-012</c>, <c>NFR-011</c>).
/// </summary>
public static class MonitoringWebUiEndpoints
{
    private const string RootPath = "/";
    private const string HtmlContentType = "text/html; charset=utf-8";
    private const string WebUiResourceName = "ServiceBroker.Net.Service.WebUi.monitoring.html";
    private const string ScriptOpenTag = "<script>";
    private const string ScriptCloseTag = "</script>";
    private const string XFrameOptionsHeader = "X-Frame-Options";
    private const string XFrameOptionsValue = "DENY";
    private const string XContentTypeOptionsHeader = "X-Content-Type-Options";
    private const string XContentTypeOptionsValue = "nosniff";
    private const string ReferrerPolicyHeader = "Referrer-Policy";
    private const string ReferrerPolicyValue = "no-referrer";
    private const string CacheControlHeader = "Cache-Control";
    private const string CacheControlValue = "no-store";
    private const string ContentSecurityPolicyHeader = "Content-Security-Policy";

    private static readonly string WebUiHtml = LoadEmbeddedWebUiHtml();
    private static readonly string ContentSecurityPolicyValue = BuildContentSecurityPolicy(WebUiHtml);

    /// <summary>
    /// Maps <c>GET /</c> returning the self-contained, data-free Pipeline Monitoring &amp; Operations WebUI shell when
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
            httpContext.Response.Headers[CacheControlHeader] = CacheControlValue;
            httpContext.Response.Headers[ContentSecurityPolicyHeader] = ContentSecurityPolicyValue;

            return Results.Content(WebUiHtml, HtmlContentType);
        })
        .AllowAnonymous()
        .ExcludeFromDescription();

        return endpoints;
    }

    private static string LoadEmbeddedWebUiHtml()
    {
        using Stream stream = typeof(MonitoringWebUiEndpoints).Assembly.GetManifestResourceStream(WebUiResourceName)
            ?? throw new InvalidOperationException($"Embedded WebUI resource '{WebUiResourceName}' was not found.");

        using var reader = new StreamReader(stream, Encoding.UTF8);
        return reader.ReadToEnd();
    }

    private static string BuildContentSecurityPolicy(string html)
    {
        int openIndex = html.IndexOf(ScriptOpenTag, StringComparison.Ordinal);
        if (openIndex < 0)
        {
            throw new InvalidOperationException($"Embedded WebUI resource '{WebUiResourceName}' is missing an inline <script> block.");
        }

        int contentStart = openIndex + ScriptOpenTag.Length;
        if (html.IndexOf(ScriptOpenTag, contentStart, StringComparison.Ordinal) >= 0)
        {
            throw new InvalidOperationException($"Embedded WebUI resource '{WebUiResourceName}' must contain exactly one inline <script> block.");
        }

        int closeIndex = html.IndexOf(ScriptCloseTag, contentStart, StringComparison.Ordinal);
        if (closeIndex < 0)
        {
            throw new InvalidOperationException($"Embedded WebUI resource '{WebUiResourceName}' is missing a closing </script> tag.");
        }

        if (html.IndexOf(ScriptCloseTag, closeIndex + ScriptCloseTag.Length, StringComparison.Ordinal) >= 0)
        {
            throw new InvalidOperationException($"Embedded WebUI resource '{WebUiResourceName}' must contain exactly one closing </script> tag.");
        }

        string scriptContent = html[contentStart..closeIndex];
        byte[] hash = SHA256.HashData(Encoding.UTF8.GetBytes(scriptContent));
        string base64Hash = Convert.ToBase64String(hash);

        return $"default-src 'self'; script-src 'self' 'sha256-{base64Hash}'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'";
    }
}
