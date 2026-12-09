using System.Text.RegularExpressions;

namespace ServiceBroker.Net.Diagnostics;

/// <summary>
/// Redacts connection string passwords, bearer tokens, and URI credentials from diagnostic messages,
/// logs, traces, and health checks (<c>NFR-011</c>, <c>SPEC-10</c> Section 6).
/// </summary>
public static partial class SensitiveDataRedactor
{
    /// <summary>
    /// Replacement placeholder used when redacting sensitive values from diagnostic output.
    /// </summary>
    public const string RedactedPlaceholder = "[REDACTED]";

    /// <summary>
    /// Scrubs common secret patterns (SQL <c>Password</c>/<c>Pwd</c>, <c>Secret</c>, <c>Bearer</c>/<c>Basic</c> tokens,
    /// and URI <c>userinfo@</c> credentials) from free-form diagnostic text.
    /// </summary>
    /// <param name="input">The text to sanitize.</param>
    /// <returns>Sanitized text safe for logs, traces, and health checks.</returns>
    public static string ScrubSecrets(string? input)
    {
        if (string.IsNullOrEmpty(input))
        {
            return string.Empty;
        }

        string scrubbed = LeadingSqlPasswordRegex().Replace(input, $"$1={RedactedPlaceholder}");
        scrubbed = SemicolonSqlPasswordRegex().Replace(scrubbed, $";$1={RedactedPlaceholder}");
        scrubbed = KeyValueSecretRegex().Replace(scrubbed, $"$1={RedactedPlaceholder}");
        scrubbed = JsonSecretRegex().Replace(scrubbed, $"\"$1\":\"{RedactedPlaceholder}\"");
        scrubbed = AuthSchemeTokenRegex().Replace(scrubbed, $"$1 {RedactedPlaceholder}");
        scrubbed = UriCredentialsRegex().Replace(scrubbed, $"$1{RedactedPlaceholder}@");
        return scrubbed;
    }

    /// <summary>
    /// Strips any <c>userinfo</c> credentials and query string from a <see cref="Uri"/> for safe logging/health reporting.
    /// </summary>
    /// <param name="uri">The URI to sanitize.</param>
    /// <returns>A sanitized <c>scheme://host:port/path</c> representation.</returns>
    public static string SanitizeUri(Uri? uri)
    {
        if (uri is null)
        {
            return "(unconfigured)";
        }

        if (!uri.IsAbsoluteUri)
        {
            return ScrubSecrets(uri.OriginalString);
        }

        var builder = new UriBuilder(uri)
        {
            UserName = string.Empty,
            Password = string.Empty,
            Query = string.Empty,
            Fragment = string.Empty,
        };
        return builder.Uri.GetLeftPart(UriPartial.Path);
    }

    [GeneratedRegex(@"(?i)^(\s*(?:Password|Pwd))\s*=\s*(?!\s*['""])[^;\r\n]+(?=;)", RegexOptions.CultureInvariant)]
    private static partial Regex LeadingSqlPasswordRegex();

    [GeneratedRegex(@"(?i);(\s*(?:Password|Pwd))\s*=\s*(?!\s*['""])[^;\r\n]+(?=;|\r|\n|$)", RegexOptions.CultureInvariant)]
    private static partial Regex SemicolonSqlPasswordRegex();

    [GeneratedRegex(@"(?i)\b(Password|Pwd|Secret|ClientSecret|AccessToken|SharedAccessKey|ApiKey)\s*=\s*(?:""[^""]*""|'[^']*'|[^;,\s""']+)", RegexOptions.CultureInvariant)]
    private static partial Regex KeyValueSecretRegex();

    [GeneratedRegex(@"(?i)""(Password|Pwd|Secret|ClientSecret|AccessToken|SharedAccessKey|ApiKey)""\s*:\s*""(?:\\.|[^""\\])*""", RegexOptions.CultureInvariant)]
    private static partial Regex JsonSecretRegex();

    [GeneratedRegex(@"(?i)\b(Bearer|Basic)\s+[A-Za-z0-9\-._~+/]+=*", RegexOptions.CultureInvariant)]
    private static partial Regex AuthSchemeTokenRegex();

    [GeneratedRegex(@"(?i)(\b[a-z][a-z0-9+.\-]*://)[^/\s]+@", RegexOptions.CultureInvariant)]
    private static partial Regex UriCredentialsRegex();
}
