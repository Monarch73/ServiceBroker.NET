using System.Text.RegularExpressions;
using Microsoft.Data.SqlClient;
using ServiceBroker.Net.TestBench.Configuration;

namespace ServiceBroker.Net.TestBench.Services;

/// <summary>
/// Exception thrown when a destructive TestBench operation is rejected by <c>NFR-022</c> database safety guards.
/// </summary>
public sealed class TestBenchSafetyException(string message) : ServiceBrokerException(message);

/// <summary>
/// Enforces <c>NFR-022</c> destructive-action safety guards and strict identifier validation across all
/// TestBench REST endpoints and MCP tools (<c>ADR-013</c>, <c>NFR-010</c>, <c>NFR-022</c>).
/// </summary>
public static partial class TestBenchSafetyGuard
{
    /// <summary>
    /// Verifies that the target database in <paramref name="sqlConnectionString"/> is permitted for destructive fault injection.
    /// Rejects non-test databases unless <see cref="TestBenchOptions.AllowDestructiveOperations"/> is explicitly enabled.
    /// </summary>
    /// <returns>The validated database name.</returns>
    public static string EnsureDestructiveAllowed(
        string actionName,
        string? sqlConnectionString,
        TestBenchOptions options)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(actionName);
        ArgumentNullException.ThrowIfNull(options);

        if (string.IsNullOrWhiteSpace(sqlConnectionString))
        {
            throw new TestBenchSafetyException(
                $"Cannot execute destructive action '{actionName}': TestBench SqlConnectionString is not configured.");
        }

        SqlConnectionStringBuilder builder;
        try
        {
            builder = new SqlConnectionStringBuilder(sqlConnectionString);
        }
        catch (Exception ex) when (ex is ArgumentException or FormatException or KeyNotFoundException)
        {
            throw new TestBenchSafetyException(
                $"Cannot execute destructive action '{actionName}': SQL Server connection string is invalid. (Connection details redacted.)");
        }

        string databaseName = builder.InitialCatalog;
        if (string.IsNullOrWhiteSpace(databaseName))
        {
            throw new TestBenchSafetyException(
                $"Destructive TestBench action '{actionName}' rejected: connection string must specify an explicit Initial Catalog / Database name (NFR-022).");
        }

        if (options.AllowDestructiveOperations)
        {
            return databaseName;
        }

        string requiredPrefix = string.IsNullOrWhiteSpace(options.AllowedTestDatabasePrefix)
            ? "sb_test_"
            : options.AllowedTestDatabasePrefix;

        if (!databaseName.StartsWith(requiredPrefix, StringComparison.OrdinalIgnoreCase))
        {
            throw new TestBenchSafetyException(
                $"Destructive TestBench action '{actionName}' refused against database '{databaseName}': database name must start with '{requiredPrefix}' (or set TestBench:AllowDestructiveOperations = true; NFR-022).");
        }

        return databaseName;
    }

    /// <summary>Validates a SQL schema or queue identifier strictly against an allowlist regex (<c>NFR-010</c>).</summary>
    public static string ValidateSqlIdentifier(string identifier, string paramName)
    {
        if (string.IsNullOrWhiteSpace(identifier) || !SqlIdentifierRegex().IsMatch(identifier))
        {
            throw new ServiceBrokerConfigurationException($"Invalid SQL identifier '{identifier}' for {paramName}.");
        }

        return identifier;
    }

    /// <summary>Validates a logical endpoint slug and converts it into a SQL queue suffix.</summary>
    public static string EndpointToQueueName(string endpointName, bool isDlq = false)
    {
        if (string.IsNullOrWhiteSpace(endpointName) || !EndpointSlugRegex().IsMatch(endpointName))
        {
            throw new ServiceBrokerConfigurationException($"Invalid endpoint name '{endpointName}'.");
        }

        string normalized = endpointName.Replace('-', '_');
        return isDlq ? $"q_{normalized}_dlq" : $"q_{normalized}";
    }

    /// <summary>Escapes a validated SQL identifier inside square brackets.</summary>
    public static string EscapeBracket(string identifier) => $"[{identifier.Replace("]", "]]", StringComparison.Ordinal)}]";

    [GeneratedRegex(@"^[A-Za-z_][A-Za-z0-9_]{0,127}$", RegexOptions.CultureInvariant)]
    private static partial Regex SqlIdentifierRegex();

    [GeneratedRegex(@"^[a-z0-9][a-z0-9\-_]{0,62}$", RegexOptions.CultureInvariant)]
    private static partial Regex EndpointSlugRegex();
}
