using Microsoft.Data.SqlClient;
using ServiceBroker.Net.Service.Infrastructure;
using Testcontainers.MsSql;

namespace ServiceBroker.Net.Tests.Fixtures;

/// <summary>
/// Manages a shared SQL Server instance (via <c>SERVICEBROKER_TEST_SQL_CONNECTION</c> or <c>Testcontainers.MsSql</c>)
/// and provisions isolated, Service-Broker-enabled ephemeral databases (<c>sb_test_*</c>) for real SQL Server integration tests (<c>SPEC-11</c>).
/// Lazily initialized so <c>TestCategory=Unit</c> executes with zero Docker or SQL overhead.
/// </summary>
[TestClass]
public sealed class SqlServerTestFixture
{
    private const string ConnectionEnvVar = "SERVICEBROKER_TEST_SQL_CONNECTION";

    private static readonly SemaphoreSlim InitGate = new(1, 1);
    private static MsSqlContainer? s_container;
    private static string? s_masterConnectionString;

    [AssemblyCleanup]
    public static async Task AssemblyCleanupAsync()
    {
        if (s_container is not null)
        {
            await s_container.DisposeAsync().ConfigureAwait(false);
            s_container = null;
        }

        Volatile.Write(ref s_masterConnectionString, null);
    }

    public static async Task<IsolatedTestDatabase> CreateIsolatedDatabaseAsync(CancellationToken cancellationToken = default)
    {
        string masterConnectionString = await EnsureServerAsync(cancellationToken).ConfigureAwait(false);
        string databaseName = $"sb_test_{Guid.NewGuid():N}";
        string escapedDatabase = SqlIdentifierValidator.EscapeBracketIdentifier(databaseName);

        await using (var masterConnection = new SqlConnection(masterConnectionString))
        {
            await masterConnection.OpenAsync(cancellationToken).ConfigureAwait(false);

            await using var createCommand = new SqlCommand(
                $"CREATE DATABASE {escapedDatabase}; ALTER DATABASE {escapedDatabase} SET ENABLE_BROKER WITH ROLLBACK IMMEDIATE;",
                masterConnection);
            await createCommand.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        var dbBuilder = new SqlConnectionStringBuilder(masterConnectionString)
        {
            InitialCatalog = databaseName,
        };

        return new IsolatedTestDatabase(masterConnectionString, databaseName, dbBuilder.ConnectionString);
    }

    private static async Task<string> EnsureServerAsync(CancellationToken cancellationToken)
    {
        string? existingMaster = Volatile.Read(ref s_masterConnectionString);
        if (existingMaster is not null)
        {
            return existingMaster;
        }

        await InitGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            existingMaster = Volatile.Read(ref s_masterConnectionString);
            if (existingMaster is not null)
            {
                return existingMaster;
            }

            string? configuredConnection = Environment.GetEnvironmentVariable(ConnectionEnvVar);
            if (!string.IsNullOrWhiteSpace(configuredConnection))
            {
                var builder = new SqlConnectionStringBuilder(configuredConnection)
                {
                    InitialCatalog = "master",
                };

                Volatile.Write(ref s_masterConnectionString, builder.ConnectionString);
                return builder.ConnectionString;
            }

            MsSqlContainer container = new MsSqlBuilder("mcr.microsoft.com/mssql/server:2022-latest")
                .Build();
            try
            {
                await container.StartAsync(cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                await container.DisposeAsync().ConfigureAwait(false);
                throw;
            }

            s_container = container;

            var containerBuilder = new SqlConnectionStringBuilder(container.GetConnectionString())
            {
                InitialCatalog = "master",
            };

            Volatile.Write(ref s_masterConnectionString, containerBuilder.ConnectionString);
            return containerBuilder.ConnectionString;
        }
        finally
        {
            InitGate.Release();
        }
    }
}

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
        dropCommand.Parameters.Add("@DatabaseName", System.Data.SqlDbType.NVarChar, 128).Value = DatabaseName;
        await dropCommand.ExecuteNonQueryAsync().ConfigureAwait(false);
    }
}
