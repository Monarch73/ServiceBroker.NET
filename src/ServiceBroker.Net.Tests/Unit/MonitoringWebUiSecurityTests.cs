using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.RegularExpressions;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.WebUi;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests verifying strict script-hash CSP, cache headers, anonymous shell metadata,
/// inline-handler removal, credential-storage hygiene, and auth UX elements for the embedded Monitoring WebUI.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed partial class MonitoringWebUiSecurityTests
{
    private const string WebUiResourceName = "ServiceBroker.Net.Service.WebUi.monitoring.html";
    private const string ScriptOpenTag = "<script>";
    private const string ScriptCloseTag = "</script>";

    /// <summary>
    /// Gets or sets the MSTest execution context.
    /// </summary>
    public TestContext TestContext { get; set; } = null!;

    /// <summary>
    /// Verifies that <c>GET /</c> is explicitly <c>AllowAnonymous</c>, emits <c>Cache-Control: no-store</c>,
    /// and computes a CSP <c>script-src</c> SHA-256 hash matching the served inline script bytes with no <c>'unsafe-inline'</c>.
    /// </summary>
    [TestMethod]
    public async Task MapServiceBrokerWebUi_EmitsStrictScriptHashCspMatchingEmbeddedScriptBytesAndNoStore()
    {
        CancellationToken ct = TestContext.CancellationToken;
        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.WebHost.UseUrls("http://127.0.0.1:0");

        await using WebApplication app = builder.Build();
        app.MapServiceBrokerWebUi();
        await app.StartAsync(ct);

        EndpointDataSource dataSource = app.Services.GetRequiredService<EndpointDataSource>();
        RouteEndpoint rootEndpoint = dataSource.Endpoints
            .OfType<RouteEndpoint>()
            .Single(static e => string.Equals(e.RoutePattern.RawText, "/", StringComparison.Ordinal));
        Assert.IsNotNull(
            rootEndpoint.Metadata.GetMetadata<IAllowAnonymous>(),
            "GET / must explicitly allow anonymous access for the static SPA shell.");

        string baseAddress = app.Services.GetRequiredService<IServer>().Features
            .Get<IServerAddressesFeature>()!.Addresses.Single();
        using var http = new HttpClient { BaseAddress = new Uri(baseAddress) };

        using HttpResponseMessage response = await http.GetAsync("/", ct);
        Assert.AreEqual(HttpStatusCode.OK, response.StatusCode);

        Assert.IsTrue(
            response.Headers.CacheControl?.NoStore == true,
            "GET / must emit Cache-Control: no-store.");
        Assert.IsTrue(
            response.Headers.TryGetValues("X-Frame-Options", out IEnumerable<string>? xfo)
            && xfo.Contains("DENY", StringComparer.Ordinal));
        Assert.IsTrue(
            response.Headers.TryGetValues("X-Content-Type-Options", out IEnumerable<string>? xcto)
            && xcto.Contains("nosniff", StringComparer.Ordinal));
        Assert.IsTrue(
            response.Headers.TryGetValues("Referrer-Policy", out IEnumerable<string>? rp)
            && rp.Contains("no-referrer", StringComparer.Ordinal));

        Assert.IsTrue(
            response.Headers.TryGetValues("Content-Security-Policy", out IEnumerable<string>? cspValues),
            "GET / must emit a Content-Security-Policy header.");
        string csp = cspValues.Single();

        byte[] bodyBytes = await response.Content.ReadAsByteArrayAsync(ct);
        string html = Encoding.UTF8.GetString(bodyBytes);
        string scriptInner = ExtractSingleInlineScript(html);
        string expectedHash = Convert.ToBase64String(SHA256.HashData(Encoding.UTF8.GetBytes(scriptInner)));

        string[] directives = csp.Split(';', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries);
        string scriptSrc = directives.Single(static d => d.StartsWith("script-src ", StringComparison.Ordinal));

        Assert.AreEqual($"script-src 'self' 'sha256-{expectedHash}'", scriptSrc);
        Assert.DoesNotContain("'unsafe-inline'", scriptSrc, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("default-src 'self'", directives);
        Assert.Contains("style-src 'self' 'unsafe-inline'", directives);
        Assert.Contains("img-src 'self' data:", directives);
        Assert.Contains("connect-src 'self'", directives);
        Assert.Contains("frame-ancestors 'none'", directives);
        Assert.Contains("base-uri 'none'", directives);
        Assert.Contains("form-action 'self'", directives);

        await app.StopAsync(ct);
    }

    /// <summary>
    /// Verifies that <c>GET /</c> returns <c>404 Not Found</c> when <see cref="ManagementOptions.EnableWebUi"/> is disabled.
    /// </summary>
    [TestMethod]
    public async Task MapServiceBrokerWebUi_WhenDisabled_ReturnsNotFound()
    {
        CancellationToken ct = TestContext.CancellationToken;
        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.WebHost.UseUrls("http://127.0.0.1:0");
        builder.Services.Configure<ManagementOptions>(static opts => opts.EnableWebUi = false);

        await using WebApplication app = builder.Build();
        app.MapServiceBrokerWebUi();
        await app.StartAsync(ct);

        string baseAddress = app.Services.GetRequiredService<IServer>().Features
            .Get<IServerAddressesFeature>()!.Addresses.Single();
        using var http = new HttpClient { BaseAddress = new Uri(baseAddress) };

        using HttpResponseMessage response = await http.GetAsync("/", ct);
        Assert.AreEqual(HttpStatusCode.NotFound, response.StatusCode);

        await app.StopAsync(ct);
    }

    /// <summary>
    /// Verifies that the embedded SPA contains zero inline DOM event handler attributes.
    /// </summary>
    [TestMethod]
    public void MonitoringHtml_HasZeroInlineEventHandlers()
    {
        string html = LoadEmbeddedHtml();

        Assert.DoesNotContain("onclick=", html, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("onchange=", html, StringComparison.OrdinalIgnoreCase);
        Assert.IsFalse(
            InlineEventHandlerRegex().IsMatch(html),
            "monitoring.html must not contain any inline HTML event handler attributes.");
    }

    /// <summary>
    /// Verifies that the embedded SPA never writes or reads credentials via <c>localStorage</c> or <c>document.cookie</c>.
    /// </summary>
    [TestMethod]
    public void MonitoringHtml_NeverUsesLocalStorageOrDocumentCookie()
    {
        string html = LoadEmbeddedHtml();

        Assert.DoesNotContain("localStorage", html, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("document.cookie", html, StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// Verifies that the embedded SPA contains zero external HTTP/HTTPS script, link, or CSS import references.
    /// </summary>
    [TestMethod]
    public void MonitoringHtml_HasNoExternalScriptLinkOrImportReferences()
    {
        string html = LoadEmbeddedHtml();

        Assert.DoesNotContain("<script src=", html, StringComparison.OrdinalIgnoreCase);
        Assert.IsFalse(
            ExternalResourceRegex().IsMatch(html),
            "monitoring.html must not reference external http:// or https:// scripts, stylesheets, links, or @import rules.");
    }

    /// <summary>
    /// Verifies that required auth UI elements, storage keys, CSRF header, OpenAPI Blob handling,
    /// capability-gated buttons, and Feature #04's <c>Principal</c> column are present in <c>monitoring.html</c>.
    /// </summary>
    [TestMethod]
    public void MonitoringHtml_ContainsAuthUiStorageKeysCsrfAndFeature04PrincipalColumn()
    {
        string html = LoadEmbeddedHtml();

        string[] requiredTokens =
        [
            "id=\"authOverlay\"",
            "role=\"dialog\"",
            "aria-modal=\"true\"",
            "id=\"authBadge\"",
            "id=\"btnSignOut\"",
            "id=\"authCredentialInput\"",
            "type=\"password\"",
            "autocomplete=\"off\"",
            "sb_mgmt_api_key",
            "sb_mgmt_bearer_token",
            "X-Requested-With",
            "ServiceBrokerWebUi",
            "X-Api-Key",
            "Authorization",
            "Bearer ",
            "authError",
            "oidc_failed",
            "URL.createObjectURL",
            "/openapi/v1.json",
            "/api/v1/auth/me",
            "/api/v1/auth/login",
            "/api/v1/auth/logout",
            "btnReplayAll",
            "btnPurgeDlq",
            "btnValidateTopology",
            "btnCleanup",
            "<th>Principal</th>",
            "colspan=\"6\"",
            "esc(c.authenticationScheme || 'None')",
            "esc(c.principalId || '(anonymous)')",
        ];

        foreach (string token in requiredTokens)
        {
            Assert.Contains(token, html, StringComparison.Ordinal);
        }
    }

    /// <summary>
    /// Verifies that embedded <c>monitoring.html</c> uses UTF-8 without BOM, pure LF line endings,
    /// a trailing LF, zero trailing whitespace, and contains exactly one inline <c>&lt;script&gt;</c> block.
    /// </summary>
    [TestMethod]
    public void MonitoringHtml_UsesLfLineEndingsWithoutBomAndSingleScriptBlock()
    {
        byte[] bytes = LoadEmbeddedHtmlBytes();

        bool hasUtf8Bom = bytes.Length >= 3 && bytes[0] == 0xEF && bytes[1] == 0xBB && bytes[2] == 0xBF;
        Assert.IsFalse(hasUtf8Bom, "monitoring.html must be UTF-8 without BOM.");

        string html = Encoding.UTF8.GetString(bytes);
        Assert.DoesNotContain("\r", html, StringComparison.Ordinal);
        Assert.IsTrue(html.EndsWith('\n'), "monitoring.html must end with a trailing LF.");

        string[] lines = html.Split('\n');
        for (int i = 0; i < lines.Length; i++)
        {
            Assert.IsFalse(
                lines[i].EndsWith(' ') || lines[i].EndsWith('\t'),
                $"Line {i + 1} in monitoring.html must not contain trailing whitespace.");
        }

        _ = ExtractSingleInlineScript(html);
    }

    private static string LoadEmbeddedHtml() => Encoding.UTF8.GetString(LoadEmbeddedHtmlBytes());

    private static byte[] LoadEmbeddedHtmlBytes()
    {
        using Stream stream = typeof(MonitoringWebUiEndpoints).Assembly.GetManifestResourceStream(WebUiResourceName)
            ?? throw new InvalidOperationException($"Embedded WebUI resource '{WebUiResourceName}' was not found.");
        using var memory = new MemoryStream();
        stream.CopyTo(memory);
        return memory.ToArray();
    }

    private static string ExtractSingleInlineScript(string html)
    {
        int openIndex = html.IndexOf(ScriptOpenTag, StringComparison.Ordinal);
        Assert.IsGreaterThanOrEqualTo(0, openIndex, "Expected a single <script> tag in monitoring.html.");

        int contentStart = openIndex + ScriptOpenTag.Length;
        Assert.AreEqual(
            -1,
            html.IndexOf(ScriptOpenTag, contentStart, StringComparison.Ordinal),
            "Expected only one <script> tag in monitoring.html.");

        int closeIndex = html.IndexOf(ScriptCloseTag, contentStart, StringComparison.Ordinal);
        Assert.IsGreaterThan(contentStart, closeIndex, "Expected a closing </script> tag in monitoring.html.");

        Assert.AreEqual(
            -1,
            html.IndexOf(ScriptCloseTag, closeIndex + ScriptCloseTag.Length, StringComparison.Ordinal),
            "Expected only one closing </script> tag in monitoring.html.");

        return html[contentStart..closeIndex];
    }

    [GeneratedRegex(@"\bon[a-z]+\s*=", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex InlineEventHandlerRegex();

    [GeneratedRegex(@"(?:<(?:script|link)\b[^>]*\b(?:src|href)\s*=\s*[""']https?://|@import\s+(?:url\()?[""']?https?://)", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex ExternalResourceRegex();
}
