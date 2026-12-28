using System.Text.Json;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Converts header filters from and to the <c>HeaderFiltersJson</c> column.
/// </summary>
internal static class SubscriptionHeaderFiltersJson
{
    /// <summary>Serializes header filters with sorted keys, or returns <see langword="null"/> when there are none.</summary>
    public static string? Serialize(IReadOnlyDictionary<string, string>? headerFilters) =>
        headerFilters is null
            ? null
            : JsonSerializer.Serialize(new SortedDictionary<string, string>(headerFilters.ToDictionary(), StringComparer.OrdinalIgnoreCase));

    /// <summary>Deserializes header filters with case-insensitive keys; <see langword="null"/> means there are none.</summary>
    /// <exception cref="JsonException">Thrown when the value is not a JSON object with at least one filter.</exception>
    public static IReadOnlyDictionary<string, string>? Deserialize(string? json)
    {
        if (json is null)
        {
            return null;
        }

        if (JsonSerializer.Deserialize<Dictionary<string, string>>(json) is not { Count: > 0 } storedFilters)
        {
            throw new JsonException("The header filters of a subscription row must be a JSON object with at least one entry.");
        }

        var filters = new Dictionary<string, string>(storedFilters.Count, StringComparer.OrdinalIgnoreCase);
        foreach ((string key, string value) in storedFilters)
        {
            if (!filters.TryAdd(key, value))
            {
                throw new JsonException($"The header filters of a subscription row contain key '{key}' more than once.");
            }
        }

        return filters;
    }
}
