using System.Text.RegularExpressions;
using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Service.Infrastructure;

/// <summary>
/// Validates and safely escapes SQL Server identifiers and Service Broker URI names
/// against strict allowlist patterns (<c>NFR-010</c>, <c>SPEC-04</c>).
/// </summary>
public static partial class SqlIdentifierValidator
{
    private const int MaxBracketIdentifierLength = 256;

    [GeneratedRegex("^[a-zA-Z_][a-zA-Z0-9_]{0,63}$", RegexOptions.CultureInvariant)]
    private static partial Regex SchemaNameRegex();

    [GeneratedRegex("^[a-z0-9][a-z0-9\\-_]{0,63}$", RegexOptions.CultureInvariant)]
    private static partial Regex EndpointNameRegex();

    [GeneratedRegex("^[a-zA-Z_][a-zA-Z0-9_]{0,127}$", RegexOptions.CultureInvariant)]
    private static partial Regex SqlObjectNameRegex();

    [GeneratedRegex("^//[a-z0-9][a-z0-9._\\-/]{0,127}$", RegexOptions.CultureInvariant)]
    private static partial Regex ServicePrefixRegex();

    [GeneratedRegex("^//[a-z0-9][a-z0-9._\\-/]{0,254}$", RegexOptions.CultureInvariant)]
    private static partial Regex ServiceBrokerUriRegex();

    /// <summary>
    /// Validates a SQL Server schema name (e.g., <c>sb</c>).
    /// </summary>
    /// <param name="schemaName">The schema name to validate.</param>
    /// <returns>The validated schema name.</returns>
    /// <exception cref="ServiceBrokerConfigurationException">Thrown when <paramref name="schemaName"/> violates the allowlist.</exception>
    public static string ValidateSchemaName(string? schemaName)
    {
        if (string.IsNullOrWhiteSpace(schemaName) || !SchemaNameRegex().IsMatch(schemaName))
        {
            throw new ServiceBrokerConfigurationException(
                $"Invalid SQL schema name '{schemaName}'. Schema names must match '^[a-zA-Z_][a-zA-Z0-9_]{{0,63}}$'.");
        }

        return schemaName;
    }

    /// <summary>
    /// Validates a logical receive endpoint, application, or broker service slug (lowercase alphanumeric, hyphen, underscore).
    /// </summary>
    /// <param name="endpointName">The endpoint name to validate.</param>
    /// <returns>The validated endpoint name.</returns>
    /// <exception cref="ServiceBrokerConfigurationException">Thrown when <paramref name="endpointName"/> violates the allowlist.</exception>
    public static string ValidateEndpointName(string? endpointName)
    {
        if (string.IsNullOrWhiteSpace(endpointName) || !EndpointNameRegex().IsMatch(endpointName))
        {
            throw new ServiceBrokerConfigurationException(
                $"Invalid endpoint name '{endpointName}'. Endpoint names must match '^[a-z0-9][a-z0-9-_]{{0,63}}$'.");
        }

        return endpointName;
    }

    /// <summary>
    /// Validates a SQL Server object name such as a queue or metadata table identifier.
    /// </summary>
    /// <param name="objectName">The SQL object identifier to validate.</param>
    /// <returns>The validated SQL object identifier.</returns>
    /// <exception cref="ServiceBrokerConfigurationException">Thrown when <paramref name="objectName"/> violates the allowlist.</exception>
    public static string ValidateSqlObjectName(string? objectName)
    {
        if (string.IsNullOrWhiteSpace(objectName) || !SqlObjectNameRegex().IsMatch(objectName))
        {
            throw new ServiceBrokerConfigurationException(
                $"Invalid SQL object name '{objectName}'. Object names must match '^[a-zA-Z_][a-zA-Z0-9_]{{0,127}}$'.");
        }

        return objectName;
    }

    /// <summary>
    /// Validates a Service Broker URI prefix (default <c>//servicebroker.net</c>).
    /// </summary>
    /// <param name="servicePrefix">The Service Broker URI prefix to validate.</param>
    /// <returns>The validated prefix.</returns>
    /// <exception cref="ServiceBrokerConfigurationException">Thrown when <paramref name="servicePrefix"/> violates the allowlist.</exception>
    public static string ValidateServicePrefix(string? servicePrefix)
    {
        if (string.IsNullOrWhiteSpace(servicePrefix)
            || !ServicePrefixRegex().IsMatch(servicePrefix)
            || servicePrefix.EndsWith('/')
            || servicePrefix.Contains("//", StringComparison.Ordinal) && servicePrefix.IndexOf("//", 2, StringComparison.Ordinal) >= 0
            || servicePrefix.Contains("..", StringComparison.Ordinal))
        {
            throw new ServiceBrokerConfigurationException(
                $"Invalid Service Broker prefix '{servicePrefix}'. Prefix must start with '//' and contain only lowercase URI characters without trailing '/' or '..'.");
        }

        return servicePrefix;
    }

    /// <summary>
    /// Validates a full Service Broker service, contract, or message type URI
    /// (e.g., <c>//servicebroker.net/services/orders</c>).
    /// </summary>
    /// <param name="uri">The Service Broker URI to validate.</param>
    /// <returns>The validated URI.</returns>
    /// <exception cref="ServiceBrokerConfigurationException">Thrown when <paramref name="uri"/> violates the allowlist.</exception>
    public static string ValidateServiceBrokerUri(string? uri)
    {
        if (string.IsNullOrWhiteSpace(uri)
            || !ServiceBrokerUriRegex().IsMatch(uri)
            || uri.EndsWith('/')
            || uri.IndexOf("//", 2, StringComparison.Ordinal) >= 0
            || uri.Contains("..", StringComparison.Ordinal))
        {
            throw new ServiceBrokerConfigurationException(
                $"Invalid Service Broker URI '{uri}'. URIs must start with '//' and match the lowercase URI allowlist.");
        }

        return uri;
    }

    /// <summary>
    /// Normalizes a validated endpoint name for use inside a SQL queue object identifier by replacing hyphens with underscores.
    /// </summary>
    /// <param name="endpointName">The endpoint name to validate and normalize.</param>
    /// <returns>A safe SQL identifier suffix.</returns>
    public static string NormalizeEndpointToQueueSuffix(string? endpointName)
    {
        string validated = ValidateEndpointName(endpointName);
        return validated.Replace('-', '_');
    }

    /// <summary>
    /// Escapes a SQL Server identifier using bracket quoting (<c>QUOTENAME</c>-equivalent, doubling closing brackets).
    /// Rejects null, empty, or identifiers containing NUL characters or exceeding 256 characters.
    /// </summary>
    /// <param name="identifier">The identifier to bracket-escape.</param>
    /// <returns>The bracket-escaped T-SQL identifier.</returns>
    /// <exception cref="ServiceBrokerConfigurationException">Thrown when <paramref name="identifier"/> is invalid.</exception>
    public static string EscapeBracketIdentifier(string? identifier)
    {
        if (string.IsNullOrWhiteSpace(identifier)
            || identifier.Length > MaxBracketIdentifierLength
            || identifier.Contains('\0', StringComparison.Ordinal))
        {
            throw new ServiceBrokerConfigurationException(
                $"SQL identifier cannot be null, whitespace, exceed {MaxBracketIdentifierLength} characters, or contain NUL characters.");
        }

        return $"[{identifier.Replace("]", "]]", StringComparison.Ordinal)}]";
    }

    /// <summary>
    /// Validates and formats a schema-qualified SQL object identifier such as <c>[sb].[q_orders]</c>.
    /// </summary>
    /// <param name="schemaName">The validated SQL schema name.</param>
    /// <param name="objectName">The validated SQL object name.</param>
    /// <returns>The bracket-escaped two-part T-SQL identifier.</returns>
    public static string FormatSchemaQualifiedObject(string? schemaName, string? objectName)
    {
        string validSchema = ValidateSchemaName(schemaName);
        string validObject = ValidateSqlObjectName(objectName);
        return $"{EscapeBracketIdentifier(validSchema)}.{EscapeBracketIdentifier(validObject)}";
    }
}
