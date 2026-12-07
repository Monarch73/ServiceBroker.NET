using System.Data;
using Microsoft.Data.SqlClient;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Tests.Fixtures;

/// <summary>
/// Represents an isolated ephemeral SQL Server database with Service Broker enabled, automatically dropped on disposal.
/// </summary>
public sealed class IsolatedTestDatabase : IAsyncDisposable
{
    private readonly string _masterConnectionString;
    private bool _disposed;

    internal IsolatedTestDatabase(string masterConnectionString, string databaseName, string connectionString)
    {
        _masterConnectionString = masterConnectionString;
        DatabaseName = databaseName;
        ConnectionString = connectionString;
    }

    public string DatabaseName { get; }

    public string ConnectionString { get; }

    public SqlConnectionFactory CreateConnectionFactory() => new(ConnectionString);

    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        string escapedDatabase = SqlIdentifierValidator.EscapeBracketIdentifier(DatabaseName);

        using (var poolTarget = new SqlConnection(ConnectionString))
        {
            SqlConnection.ClearPool(poolTarget);
        }

        await using var masterConnection = new SqlConnection(_masterConnectionString);
        await masterConnection.OpenAsync().ConfigureAwait(false);

        string dropSql = $"""
            IF DB_ID(@DatabaseName) IS NOT NULL
            BEGIN
                ALTER DATABASE {escapedDatabase} SET SINGLE_USER WITH ROLLBACK IMMEDIATE;
                DROP DATABASE {escapedDatabase};
            END
            """;

        await using var dropCommand = new SqlCommand(dropSql, masterConnection);
        dropCommand.Parameters.Add("@DatabaseName", SqlDbType.NVarChar, 128).Value = DatabaseName;
        await dropCommand.ExecuteNonQueryAsync().ConfigureAwait(false);
    }
}
