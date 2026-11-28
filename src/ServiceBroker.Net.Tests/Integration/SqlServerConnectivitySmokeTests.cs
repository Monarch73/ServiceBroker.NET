using Microsoft.Data.SqlClient;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Tests.Fixtures;

namespace ServiceBroker.Net.Tests.Integration;

/// <summary>
/// Phase 1 real SQL Server integration smoke test verifying ephemeral database creation,
/// <c>is_broker_enabled = 1</c>, supported <c>EngineEdition</c>, and clean teardown (<c>SPEC-12</c>).
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed class SqlServerConnectivitySmokeTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task IsolatedDatabaseCreatesWithServiceBrokerEnabledAndDropsCleanly()
    {
        string databaseName;
        string masterConnectionString;

        await using (IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken))
        {
            databaseName = testDb.DatabaseName;
            masterConnectionString = new SqlConnectionStringBuilder(testDb.ConnectionString)
            {
                InitialCatalog = "master",
            }.ConnectionString;

            SqlConnectionFactory factory = testDb.CreateConnectionFactory();
            StringAssert.Contains(factory.DescribeTarget(), databaseName, StringComparison.Ordinal);

            await using SqlConnection connection = await factory.CreateOpenConnectionAsync(TestContext.CancellationToken);
            await using var command = new SqlCommand(
                """
                SELECT
                    CAST(SERVERPROPERTY('EngineEdition') AS INT) AS EngineEdition,
                    d.is_broker_enabled,
                    d.name
                FROM sys.databases AS d
                WHERE d.database_id = DB_ID();
                """,
                connection);

            await using SqlDataReader reader = await command.ExecuteReaderAsync(TestContext.CancellationToken);
            Assert.IsTrue(await reader.ReadAsync(TestContext.CancellationToken), "Expected current database row from sys.databases.");

            int engineEdition = reader.GetInt32(0);
            bool isBrokerEnabled = reader.GetBoolean(1);
            string actualDbName = reader.GetString(2);

            Assert.IsTrue(
                engineEdition is 2 or 3 or 4 or 8,
                $"Expected supported Service Broker EngineEdition (2, 3, 4, or 8), got {engineEdition}.");
            Assert.IsTrue(isBrokerEnabled, $"Expected is_broker_enabled = 1 on '{actualDbName}'.");
            Assert.AreEqual(databaseName, actualDbName);
        }

        // Verify disposal dropped the isolated database cleanly
        await using var masterConnection = new SqlConnection(masterConnectionString);
        await masterConnection.OpenAsync(TestContext.CancellationToken);
        await using var verifyDroppedCommand = new SqlCommand("SELECT DB_ID(@DatabaseName);", masterConnection);
        verifyDroppedCommand.Parameters.Add("@DatabaseName", System.Data.SqlDbType.NVarChar, 128).Value = databaseName;
        object? dbId = await verifyDroppedCommand.ExecuteScalarAsync(TestContext.CancellationToken);

        Assert.IsTrue(dbId is null or DBNull, $"Expected database '{databaseName}' to be dropped after disposal.");
    }
}
