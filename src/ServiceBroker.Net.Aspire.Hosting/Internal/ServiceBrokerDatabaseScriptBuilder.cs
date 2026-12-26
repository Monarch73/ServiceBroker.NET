namespace Aspire.Hosting.Internal;

/// <summary>
/// Builds idempotent single-batch T-SQL scripts that ensure SQL Server Service Broker is enabled for a database.
/// </summary>
internal static class ServiceBrokerDatabaseScriptBuilder
{
    public const int MaxSqlIdentifierLength = 128;

    /// <summary>
    /// Builds a single-batch idempotent script that creates <paramref name="databaseName"/> if absent
    /// and enables Service Broker (<c>ENABLE_BROKER</c>) if currently disabled.
    /// </summary>
    public static string BuildEnableBrokerScript(string databaseName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(databaseName);
        if (databaseName.Length > MaxSqlIdentifierLength)
        {
            throw new ArgumentException(
                $"SQL Server database name must not exceed {MaxSqlIdentifierLength} characters.",
                nameof(databaseName));
        }

        string literal = databaseName.Replace("'", "''", StringComparison.Ordinal);
        string bracketed = databaseName.Replace("]", "]]", StringComparison.Ordinal);
        return string.Join(
            '\n',
            $"IF DB_ID(N'{literal}') IS NULL",
            "BEGIN",
            $"    CREATE DATABASE [{bracketed}];",
            "END;",
            $"IF (SELECT is_broker_enabled FROM sys.databases WHERE name = N'{literal}') = 0",
            "BEGIN",
            $"    ALTER DATABASE [{bracketed}] SET ENABLE_BROKER WITH ROLLBACK IMMEDIATE;",
            "END;");
    }
}
