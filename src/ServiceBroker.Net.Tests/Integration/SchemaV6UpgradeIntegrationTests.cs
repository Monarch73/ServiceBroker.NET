using System.Globalization;
using System.Text.RegularExpressions;
using Microsoft.Data.SqlClient;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Tests.Fixtures;

namespace ServiceBroker.Net.Tests.Integration;

/// <summary>
/// Verifies the in-place upgrade of a schema v5 database with existing subscriptions to schema v6 against SQL Server 2022,
/// through <see cref="TopologyProvisioner"/> and the generated script, including a failure during the primary key swap.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed partial class SchemaV6UpgradeIntegrationTests
{
    private const string EndpointName = "v6-upgrade";

    // Frozen copy of the schema v5 table, independent of the current generator.
    private const string SchemaV5SubscriptionsSql = """
        CREATE TABLE [sb].[Subscriptions] (
            [MessageType]       NVARCHAR(256) NOT NULL,
            [SubscriberService] NVARCHAR(256) NOT NULL,
            [EndpointName]      NVARCHAR(128) NOT NULL,
            [RegisteredAtUtc]   DATETIME2(3)  NOT NULL,
            [LastSeenAtUtc]     DATETIME2(3)  NOT NULL,
            CONSTRAINT [PK_sb_Subscriptions] PRIMARY KEY CLUSTERED ([MessageType], [SubscriberService])
        );
        INSERT INTO [sb].[Subscriptions]
        VALUES
            (N'urn:message:v5:one:v1', N'//servicebroker.net/services/v6-upgrade', N'v6-upgrade', '2026-01-02T03:04:05', '2026-01-03T03:04:05'),
            (N'urn:message:v5:two:v1', N'//servicebroker.net/services/v6-upgrade', N'v6-upgrade', '2026-01-02T03:04:05', '2026-01-03T03:04:05');
        """;

    private const string ReadPrimaryKeySql = """
        SELECT STRING_AGG(c.name, N',') WITHIN GROUP (ORDER BY ic.key_ordinal)
        FROM sys.indexes AS i
        INNER JOIN sys.index_columns AS ic ON ic.object_id = i.object_id AND ic.index_id = i.index_id
        INNER JOIN sys.columns AS c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
        WHERE i.object_id = OBJECT_ID(N'[sb].[Subscriptions]') AND i.is_primary_key = 1;
        """;

    private const string UpgradedPrimaryKey = "MessageType,SubscriberService,BindingKey";

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    [DataRow(false, DisplayName = "TopologyProvisioner")]
    [DataRow(true, DisplayName = "Generated script")]
    public async Task Upgrade_SchemaV5WithRows_PreservesRowsAndIsIdempotent(bool useGeneratedScript)
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        TopologyOptions options = CreateOptions(ProvisioningMode.AutoCreate);
        TopologyModel model = TopologyModel.Build(options);
        await SeedSchemaV5Async(testDb.ConnectionString, model, ct);
        var provisioner = new TopologyProvisioner(testDb.CreateConnectionFactory());

        TopologyValidationException missing = await Assert.ThrowsExactlyAsync<TopologyValidationException>(
            () => provisioner.ProvisionAsync(model, CreateOptions(ProvisioningMode.ValidateOnly), ct));
        string[] expectedMissing =
        [
            "COLUMN:[sb].[Subscriptions].[BindingKey]",
            "COLUMN:[sb].[Subscriptions].[RoutingKeyPattern]",
            "COLUMN:[sb].[Subscriptions].[HeaderFiltersJson]",
            "COLUMN:[sb].[Subscriptions].[MatchAllHeaders]",
            "PRIMARY KEY:[sb].[Subscriptions].(BindingKey)",
            "FUNCTION:[sb].[fn_MatchRoutingKey]",
            "SCHEMA VERSION:6",
        ];
        CollectionAssert.AreEquivalent(expectedMissing, missing.MissingObjects.ToArray());

        for (int run = 0; run < 2; run++)
        {
            if (useGeneratedScript)
            {
                await ExecuteScriptAsync(testDb.ConnectionString, TopologyScriptGenerator.GenerateProvisioningScript(model), ct);
            }
            else
            {
                TopologyProvisioningResult result = await provisioner.ProvisionAsync(model, options, ct);
                Assert.AreEqual(6, result.SchemaVersion);
            }

            Assert.AreEqual(UpgradedPrimaryKey, await ScalarAsync<string>(testDb.ConnectionString, ReadPrimaryKeySql, ct));
            Assert.AreEqual(
                2,
                await ScalarAsync<int>(
                    testDb.ConnectionString,
                    """
                    SELECT COUNT(*) FROM [sb].[Subscriptions]
                    WHERE [BindingKey] = N'' AND [RoutingKeyPattern] IS NULL AND [HeaderFiltersJson] IS NULL AND [MatchAllHeaders] = 1
                        AND [EndpointName] = N'v6-upgrade' AND [RegisteredAtUtc] = '2026-01-02T03:04:05' AND [LastSeenAtUtc] = '2026-01-03T03:04:05';
                    """,
                    ct));
            Assert.AreEqual(1, await ScalarAsync<int>(testDb.ConnectionString, "SELECT COUNT(*) FROM [sb].[SchemaVersions] WHERE [Version] = 6;", ct));
        }

        TopologyProvisioningResult validated = await provisioner.ProvisionAsync(model, CreateOptions(ProvisioningMode.ValidateOnly), ct);
        Assert.AreEqual(6, validated.SchemaVersion);
    }

    [TestMethod]
    public async Task Upgrade_FailureBetweenDroppingAndAddingPrimaryKey_KeepsOldPrimaryKeyAndCanBeRepeated()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        TopologyOptions options = CreateOptions(ProvisioningMode.AutoCreate);
        TopologyModel model = TopologyModel.Build(options);
        await SeedSchemaV5Async(testDb.ConnectionString, model, ct);

        // A nullable BindingKey lets the drop succeed and makes adding the new primary key fail.
        await ExecuteAsync(testDb.ConnectionString, "ALTER TABLE [sb].[Subscriptions] ADD [BindingKey] NVARCHAR(64) NULL;", ct);

        SqlException scriptFailure = await Assert.ThrowsExactlyAsync<SqlException>(
            () => ExecuteScriptAsync(testDb.ConnectionString, TopologyScriptGenerator.GenerateProvisioningScript(model), ct));
        Assert.Contains("PRIMARY KEY", scriptFailure.Message);
        Assert.AreEqual("MessageType,SubscriberService", await ScalarAsync<string>(testDb.ConnectionString, ReadPrimaryKeySql, ct));

        // A tool that ignores errors runs the remaining batches too; they must not record the failed upgrade as applied.
        await ExecuteScriptAsync(testDb.ConnectionString, TopologyScriptGenerator.GenerateProvisioningScript(model), ct, continueOnError: true);
        Assert.AreEqual(5, await ScalarAsync<int>(testDb.ConnectionString, "SELECT MAX([Version]) FROM [sb].[SchemaVersions];", ct));

        var provisioner = new TopologyProvisioner(testDb.CreateConnectionFactory());
        await Assert.ThrowsExactlyAsync<SqlException>(() => provisioner.ProvisionAsync(model, options, ct));
        Assert.AreEqual("MessageType,SubscriberService", await ScalarAsync<string>(testDb.ConnectionString, ReadPrimaryKeySql, ct));
        Assert.AreEqual(2, await ScalarAsync<int>(testDb.ConnectionString, "SELECT COUNT(*) FROM [sb].[Subscriptions];", ct));

        await ExecuteAsync(testDb.ConnectionString, "ALTER TABLE [sb].[Subscriptions] DROP COLUMN [BindingKey];", ct);
        await provisioner.ProvisionAsync(model, options, ct);
        Assert.AreEqual(UpgradedPrimaryKey, await ScalarAsync<string>(testDb.ConnectionString, ReadPrimaryKeySql, ct));
    }

    private static TopologyOptions CreateOptions(ProvisioningMode mode)
    {
        var options = new TopologyOptions { ProvisioningMode = mode };
        options.Endpoints.Add(new EndpointTopologyDefinition(EndpointName));
        return options;
    }

    private static async Task SeedSchemaV5Async(string connectionString, TopologyModel model, CancellationToken ct)
    {
        foreach (string statement in TopologyScriptGenerator.GenerateProvisioningStatements(model))
        {
            string seedStatement = statement switch
            {
                _ when statement.Contains("CREATE OR ALTER FUNCTION", StringComparison.Ordinal) => string.Empty,
                _ when statement.Contains("CREATE OR ALTER PROCEDURE [sb].[sp_Send]", StringComparison.Ordinal) => "CREATE PROCEDURE [sb].[sp_Send] AS RETURN;",
                _ when statement.Contains("CREATE OR ALTER PROCEDURE [sb].[sp_Publish]", StringComparison.Ordinal) => "CREATE PROCEDURE [sb].[sp_Publish] AS RETURN;",
                _ when statement.Contains("CREATE TABLE [sb].[Subscriptions]", StringComparison.Ordinal) => SchemaV5SubscriptionsSql,
                _ => statement,
            };
            if (seedStatement.Length > 0)
            {
                await ExecuteAsync(connectionString, seedStatement, ct);
            }
        }

        await ExecuteAsync(
            connectionString,
            """
            INSERT INTO [sb].[SchemaVersions] ([Version], [Description], [LibraryVersion], [ServiceBrokerGuid], [AppliedAtUtc])
            SELECT 5, N'Schema v5 baseline', N'2.4.0', d.service_broker_guid, SYSUTCDATETIME()
            FROM sys.databases AS d WHERE d.database_id = DB_ID();
            """,
            ct);
    }

    private static async Task ExecuteScriptAsync(string connectionString, string script, CancellationToken ct, bool continueOnError = false)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(ct);
        foreach (string batch in BatchSeparator().Split(script).Where(static b => !string.IsNullOrWhiteSpace(b)))
        {
            await using var command = new SqlCommand(batch, connection);
            try
            {
                await command.ExecuteNonQueryAsync(ct);
            }
            catch (SqlException) when (continueOnError)
            {
                // Like sqlcmd without -b.
            }
        }
    }

    private static async Task ExecuteAsync(string connectionString, string sql, CancellationToken ct)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = new SqlCommand(sql, connection);
        await command.ExecuteNonQueryAsync(ct);
    }

    private static async Task<T> ScalarAsync<T>(string connectionString, string sql, CancellationToken ct)
    {
        await using var connection = new SqlConnection(connectionString);
        await connection.OpenAsync(ct);
        await using var command = new SqlCommand(sql, connection);
        return (T)Convert.ChangeType(await command.ExecuteScalarAsync(ct), typeof(T), CultureInfo.InvariantCulture)!;
    }

    [GeneratedRegex(@"^GO\s*$", RegexOptions.Multiline)]
    private static partial Regex BatchSeparator();
}
