using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Service.Management;

internal static class ManagementHeaderSanitizer
{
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
        SensitiveDataRedactor.IsSensitiveHeaderName(key)
        || string.Equals(key, ServiceBrokerHeaders.FaultStackTrace, StringComparison.OrdinalIgnoreCase);
}
