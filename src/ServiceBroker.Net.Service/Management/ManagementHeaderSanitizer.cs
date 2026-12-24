using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Service.Management;

internal static class ManagementHeaderSanitizer
{
    private static readonly HashSet<string> SensitiveHeaderExactNames = new(StringComparer.OrdinalIgnoreCase)
    {
        "authorization",
        "proxy-authorization",
        "cookie",
        "set-cookie",
        "x-api-key",
        "api-key",
        "x-auth-token",
        "x-access-token",
        ServiceBrokerHeaders.FaultStackTrace,
    };

    private static readonly string[] SensitiveHeaderSubstrings =
    [
        "secret",
        "password",
        "token",
    ];

    internal static IReadOnlyDictionary<string, string>? SanitizeHeadersForDto(
        IReadOnlyDictionary<string, string>? headers,
        bool includePayload)
    {
        if (headers is null || headers.Count == 0)
        {
            return headers;
        }

        var sanitized = new Dictionary<string, string>(headers.Count, StringComparer.OrdinalIgnoreCase);
        foreach (KeyValuePair<string, string> kvp in headers)
        {
            sanitized[kvp.Key] = !includePayload && IsSensitiveHeaderKey(kvp.Key)
                ? SensitiveDataRedactor.RedactedPlaceholder
                : SensitiveDataRedactor.ScrubSecrets(kvp.Value);
        }

        return sanitized;
    }

    internal static bool IsSensitiveHeaderKey(string key) =>
        SensitiveHeaderExactNames.Contains(key)
        || SensitiveHeaderSubstrings.Any(s => key.Contains(s, StringComparison.OrdinalIgnoreCase));
}
