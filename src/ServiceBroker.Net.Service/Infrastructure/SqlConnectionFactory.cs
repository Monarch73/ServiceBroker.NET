using System.Data;
using Microsoft.Data.SqlClient;
using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Service.Infrastructure;

/// <summary>
/// Default <see cref="ISqlConnectionFactory"/> backed by a SQL Server connection string or a custom
/// <see cref="SqlConnection"/> creation callback (supporting Entra ID / Managed Identity authentication).
/// </summary>
public sealed class SqlConnectionFactory : ISqlConnectionFactory
{
    private readonly string? _connectionString;
    private readonly Func<CancellationToken, ValueTask<SqlConnection>>? _customFactory;
    private readonly string _sanitizedTarget;

    /// <summary>
    /// Initializes a new instance of the <see cref="SqlConnectionFactory"/> class using a SQL Server connection string.
    /// </summary>
    /// <param name="connectionString">The SQL Server connection string.</param>
    /// <exception cref="ServiceBrokerConfigurationException">Thrown when <paramref name="connectionString"/> is empty or malformed.</exception>
    public SqlConnectionFactory(string connectionString)
    {
        if (string.IsNullOrWhiteSpace(connectionString))
        {
            throw new ServiceBrokerConfigurationException("SQL Server connection string must be configured.");
        }

        SqlConnectionStringBuilder builder;
        try
        {
            builder = new SqlConnectionStringBuilder(connectionString);
        }
        catch (Exception ex) when (ex is ArgumentException or FormatException or KeyNotFoundException)
        {
            throw new ServiceBrokerConfigurationException("SQL Server connection string is invalid.");
        }

        _connectionString = connectionString;
        _sanitizedTarget = FormatSanitizedTarget(builder.DataSource, builder.InitialCatalog);
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="SqlConnectionFactory"/> class using a custom connection factory callback.
    /// </summary>
    /// <param name="customFactory">Callback creating (and optionally opening) a <see cref="SqlConnection"/>.</param>
    /// <param name="targetDescription">Optional sanitized description (<c>DataSource/Database</c>) for diagnostics.</param>
    public SqlConnectionFactory(
        Func<CancellationToken, ValueTask<SqlConnection>> customFactory,
        string? targetDescription = null)
    {
        ArgumentNullException.ThrowIfNull(customFactory);
        _customFactory = customFactory;
        _sanitizedTarget = string.IsNullOrWhiteSpace(targetDescription)
            ? "custom-sql-connection-factory"
            : targetDescription;
    }

    /// <inheritdoc />
    public async ValueTask<SqlConnection> CreateOpenConnectionAsync(CancellationToken cancellationToken = default)
    {
        SqlConnection connection = (_customFactory is not null
            ? await _customFactory(cancellationToken).ConfigureAwait(false)
            : new SqlConnection(_connectionString))
            ?? throw new ServiceBrokerConfigurationException("Configured SQL connection factory returned null.");

        if (connection.State != ConnectionState.Open)
        {
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
        }

        return connection;
    }

    /// <inheritdoc />
    public string DescribeTarget() => _sanitizedTarget;

    /// <summary>
    /// Extracts only <c>DataSource</c> and <c>InitialCatalog</c> from a connection string, scrubbing all secrets (<c>NFR-011</c>).
    /// </summary>
    /// <param name="connectionString">The connection string to redact.</param>
    /// <returns>A safe <c>DataSource/InitialCatalog</c> string.</returns>
    public static string RedactConnectionString(string? connectionString)
    {
        if (string.IsNullOrWhiteSpace(connectionString))
        {
            return "(unconfigured)";
        }

        try
        {
            var builder = new SqlConnectionStringBuilder(connectionString);
            return FormatSanitizedTarget(builder.DataSource, builder.InitialCatalog);
        }
        catch (Exception ex) when (ex is ArgumentException or FormatException or KeyNotFoundException)
        {
            return "(invalid-connection-string)";
        }
    }

    private static string FormatSanitizedTarget(string? dataSource, string? initialCatalog)
    {
        string server = string.IsNullOrWhiteSpace(dataSource) ? "(default-server)" : dataSource;
        string database = string.IsNullOrWhiteSpace(initialCatalog) ? "(default-db)" : initialCatalog;
        return $"{server}/{database}";
    }
}
