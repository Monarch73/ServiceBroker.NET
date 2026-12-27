using System.Text.RegularExpressions;
using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Validates recurring schedule keys against the strict URL-safe allowlist
/// (<c>^[a-zA-Z0-9][a-zA-Z0-9._:\-]{0,127}$</c>).
/// </summary>
public static partial class RecurringScheduleKeyValidator
{
    /// <summary>
    /// Maximum allowed length in characters for a recurring schedule key.
    /// </summary>
    public const int MaxScheduleKeyLength = 128;

    /// <summary>
    /// Validates that <paramref name="scheduleKey"/> is non-empty, within <see cref="MaxScheduleKeyLength"/>,
    /// and matches the URL-safe allowlist. Throws <see cref="ServiceBrokerConfigurationException"/> when invalid.
    /// </summary>
    /// <param name="scheduleKey">The recurring schedule key to validate.</param>
    /// <returns>The validated <paramref name="scheduleKey"/> value unchanged.</returns>
    /// <exception cref="ServiceBrokerConfigurationException">Thrown when <paramref name="scheduleKey"/> is null, empty, or violates the allowlist.</exception>
    public static string Validate(string? scheduleKey)
    {
        if (string.IsNullOrEmpty(scheduleKey))
        {
            throw new ServiceBrokerConfigurationException(
                "Recurring schedule key cannot be null or empty.");
        }

        if (scheduleKey.Length > MaxScheduleKeyLength)
        {
            throw new ServiceBrokerConfigurationException(
                $"Recurring schedule key '{scheduleKey}' exceeds the maximum length of {MaxScheduleKeyLength} characters.");
        }

        if (!ScheduleKeyRegex().IsMatch(scheduleKey))
        {
            throw new ServiceBrokerConfigurationException(
                $"Recurring schedule key '{scheduleKey}' is invalid. Keys must start with an ASCII letter or digit and contain only ASCII letters, digits, '.', '_', ':', or '-'.");
        }

        return scheduleKey;
    }

    /// <summary>
    /// Returns <see langword="true"/> if <paramref name="scheduleKey"/> satisfies the recurring schedule key allowlist;
    /// otherwise <see langword="false"/>.
    /// </summary>
    /// <param name="scheduleKey">The recurring schedule key to check.</param>
    /// <returns><see langword="true"/> when valid; otherwise <see langword="false"/>.</returns>
    public static bool IsValid(string? scheduleKey) =>
        !string.IsNullOrEmpty(scheduleKey)
        && scheduleKey.Length <= MaxScheduleKeyLength
        && ScheduleKeyRegex().IsMatch(scheduleKey);

    [GeneratedRegex("^[a-zA-Z0-9][a-zA-Z0-9._:\\-]{0,127}$", RegexOptions.CultureInvariant)]
    private static partial Regex ScheduleKeyRegex();
}
