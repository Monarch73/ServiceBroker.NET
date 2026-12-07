using System.Data;
using System.Text.RegularExpressions;
using Microsoft.Data.SqlClient;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Tests.Fixtures;

namespace ServiceBroker.Net.Tests.Integration;

/// <summary>
/// Phase 2 real SQL Server integration tests verifying <c>IT-TOPO-01</c>, <c>IT-TOPO-02</c>, <c>IT-TOPO-03</c>,
/// and <c>IT-TOPO-04</c> (<c>FR-006</c>–<c>FR-009</c>, <c>NFR-009</c>, <c>NFR-020</c>).
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed partial class TopologyProvisioningIntegrationTests
{
    public TestContext TestContext { get; set; } = null!;

    [GeneratedRegex(@"^\s*GO\s*$", RegexOptions.Multiline | RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex GoBatchSplitRegex();

    [TestMethod]
    public async Task AutoCreateProvisionsAllObjectsIdempotentlyTracksSchemaVersionAndDetectsNewBroker()
    {
        // IT-TOPO-01: Fresh database AutoCreate + idempotency + SchemaVersions + IncompatibleSchemaVersion + NEW_BROKER
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);

        var options = new TopologyOptions
        {
            ProvisioningMode = ProvisioningMode.AutoCreate,
            ReplyEndpointName = "svc-0",
        };
        options.Endpoints.Add(new EndpointTopologyDefinition("orders"));
        options.Endpoints.Add(new EndpointTopologyDefinition("billing", EnableNativePoisonMessageHandling: false));

        TopologyModel model = TopologyModel.Build(options);
        SqlConnectionFactory factory = testDb.CreateConnectionFactory();
        var provisioner = new TopologyProvisioner(factory);

        // First provisioning on empty database
        TopologyProvisioningResult first = await provisioner.ProvisionAsync(model, options, TestContext.CancellationToken);
        Assert.AreEqual(ProvisioningMode.AutoCreate, first.Mode);
        Assert.AreEqual(testDb.DatabaseName, first.DatabaseName);
        Assert.AreEqual(TopologyModel.CurrentSchemaVersion, first.SchemaVersion);
        Assert.IsFalse(first.BrokerGuidChanged);
        Assert.IsNotNull(first.ServiceBrokerGuid);

        // Second provisioning is 100% idempotent
        TopologyProvisioningResult second = await provisioner.ProvisionAsync(model, options, TestContext.CancellationToken);
        Assert.AreEqual(first.ServiceBrokerGuid, second.ServiceBrokerGuid);
        Assert.IsFalse(second.BrokerGuidChanged);

        // Verify SQL Server catalog properties directly (no internal activation, RETENTION=OFF, poison flags)
        await using (SqlConnection conn = await factory.CreateOpenConnectionAsync(TestContext.CancellationToken))
        {
            await using var queueCmd = new SqlCommand(
                """
                SELECT q.name, q.is_activation_enabled, q.is_retention_enabled, q.is_poison_message_handling_enabled, q.is_receive_enabled
                FROM sys.service_queues AS q
                INNER JOIN sys.schemas AS s ON q.schema_id = s.schema_id
                WHERE s.name = N'sb';
                """,
                conn);

            var queues = new Dictionary<string, (bool Activation, bool Retention, bool Poison, bool Receive)>(StringComparer.Ordinal);
            await using (SqlDataReader reader = await queueCmd.ExecuteReaderAsync(TestContext.CancellationToken))
            {
                while (await reader.ReadAsync(TestContext.CancellationToken))
                {
                    queues[reader.GetString(0)] = (
                        reader.GetBoolean(1),
                        reader.GetBoolean(2),
                        reader.GetBoolean(3),
                        reader.GetBoolean(4));
                }
            }

            Assert.AreEqual(model.Queues.Count, queues.Count);
            foreach (KeyValuePair<string, (bool Activation, bool Retention, bool Poison, bool Receive)> entry in queues)
            {
                Assert.IsFalse(entry.Value.Activation, $"Queue '{entry.Key}' MUST NOT have internal activation enabled (ADR-010).");
                Assert.IsFalse(entry.Value.Retention, $"Queue '{entry.Key}' MUST have RETENTION = OFF.");
                Assert.IsTrue(entry.Value.Receive, $"Queue '{entry.Key}' MUST have STATUS = ON.");
            }

            Assert.IsTrue(queues["q_orders"].Poison);
            Assert.IsFalse(queues["q_billing"].Poison);

            // Seed a stale DialogPool row, then simulate a NEW_BROKER database restore
            await using var seedPoolCmd = new SqlCommand(
                """
                INSERT INTO [sb].[DialogPool]
                    ([InitiatorService], [TargetService], [SlotIndex], [ConversationHandle], [CreatedAtUtc], [ExpiresAtUtc], [MessageCount], [State])
                VALUES
                    (N'//servicebroker.net/services/broker/bus', N'//servicebroker.net/services/orders', 0, NEWID(), SYSUTCDATETIME(), DATEADD(HOUR, 1, SYSUTCDATETIME()), 5, 1);
                """,
                conn);
            await seedPoolCmd.ExecuteNonQueryAsync(TestContext.CancellationToken);
        }

        // Simulate restore with NEW_BROKER
        await ExecuteMasterDatabaseCommandAsync(
            testDb,
            $"ALTER DATABASE {SqlIdentifierValidator.EscapeBracketIdentifier(testDb.DatabaseName)} SET NEW_BROKER WITH ROLLBACK IMMEDIATE;");

        TopologyProvisioningResult postRestore = await provisioner.ProvisionAsync(model, options, TestContext.CancellationToken);
        Assert.IsTrue(postRestore.BrokerGuidChanged, "Expected NEW_BROKER restore to be detected via service_broker_guid.");
        Assert.AreNotEqual(first.ServiceBrokerGuid, postRestore.ServiceBrokerGuid);

        // Verify stale DialogPool rows were purged and newer DB schema version triggers IncompatibleSchemaVersionException
        await using (SqlConnection conn = await factory.CreateOpenConnectionAsync(TestContext.CancellationToken))
        {
            await using var countPoolCmd = new SqlCommand("SELECT COUNT(*) FROM [sb].[DialogPool];", conn);
            int remainingPoolRows = Convert.ToInt32(await countPoolCmd.ExecuteScalarAsync(TestContext.CancellationToken), System.Globalization.CultureInfo.InvariantCulture);
            Assert.AreEqual(0, remainingPoolRows, "Expected stale DialogPool rows to be purged after NEW_BROKER.");

            await using var futureVersionCmd = new SqlCommand(
                """
                INSERT INTO [sb].[SchemaVersions] ([Version], [Description], [LibraryVersion], [ServiceBrokerGuid], [AppliedAtUtc])
                VALUES (99, N'Future version', N'9.0.0', NEWID(), SYSUTCDATETIME());
                """,
                conn);
            await futureVersionCmd.ExecuteNonQueryAsync(TestContext.CancellationToken);
        }

        IncompatibleSchemaVersionException versionEx = await Assert.ThrowsExactlyAsync<IncompatibleSchemaVersionException>(
            async () => await provisioner.ProvisionAsync(model, options, TestContext.CancellationToken));
        Assert.AreEqual(99, versionEx.DatabaseVersion);
        Assert.AreEqual(TopologyModel.CurrentSchemaVersion, versionEx.MaxSupportedVersion);
    }

    [TestMethod]
    public async Task ConcurrentStartupProvisioningRaceSerializesCleanlyWithAppLock()
    {
        // IT-TOPO-02: 5 concurrent hosts start simultaneously against an empty database
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);

        var options = new TopologyOptions { ProvisioningMode = ProvisioningMode.AutoCreate };
        options.Endpoints.Add(new EndpointTopologyDefinition("orders"));
        options.Endpoints.Add(new EndpointTopologyDefinition("shipping"));
        TopologyModel model = TopologyModel.Build(options);
        SqlConnectionFactory factory = testDb.CreateConnectionFactory();

        Task<TopologyProvisioningResult>[] tasks = Enumerable.Range(0, 5)
            .Select(_ => Task.Run(async () =>
            {
                var provisioner = new TopologyProvisioner(factory);
                return await provisioner.ProvisionAsync(model, options, TestContext.CancellationToken);
            }, TestContext.CancellationToken))
            .ToArray();

        TopologyProvisioningResult[] results = await Task.WhenAll(tasks);

        Assert.AreEqual(5, results.Length);
        foreach (TopologyProvisioningResult result in results)
        {
            Assert.AreEqual(TopologyModel.CurrentSchemaVersion, result.SchemaVersion);
            Assert.AreEqual(testDb.DatabaseName, result.DatabaseName);
        }
    }

    [TestMethod]
    public async Task ValidateOnlySucceedsUnderLeastPrivilegeUserFailsOnMissingObjectsAndDisabledBrokerFailsFast()
    {
        // IT-TOPO-03: ValidateOnly under zero-DDL SQL principal (NFR-009) + missing object detection + disabled broker (FR-006)
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);

        var autoOptions = new TopologyOptions
        {
            ProvisioningMode = ProvisioningMode.AutoCreate,
            ReplyEndpointName = "static-0",
        };
        autoOptions.Endpoints.Add(new EndpointTopologyDefinition("orders"));
        TopologyModel model = TopologyModel.Build(autoOptions);

        SqlConnectionFactory adminFactory = testDb.CreateConnectionFactory();
        var adminProvisioner = new TopologyProvisioner(adminFactory);
        await adminProvisioner.ProvisionAsync(model, autoOptions, TestContext.CancellationToken);

        // Create a restricted SQL login/user with ONLY the least-privilege script grants (zero DDL rights)
        string loginName = $"sb_lp_{Guid.NewGuid():N}"[..24];
        const string loginPassword = "Lp!User#2026_Test";
        string escapedLogin = SqlIdentifierValidator.EscapeBracketIdentifier(loginName);
        string? lpConnectionString = null;

        try
        {
            await ExecuteMasterDatabaseCommandAsync(
                testDb,
                $"CREATE LOGIN {escapedLogin} WITH PASSWORD = N'{loginPassword}', CHECK_POLICY = OFF;");

            await using (SqlConnection conn = await adminFactory.CreateOpenConnectionAsync(TestContext.CancellationToken))
            {
                string grantScript = TopologyScriptGenerator.GenerateLeastPrivilegeGrantScript(model, loginName);
                await using var createUserCmd = new SqlCommand(
                    $"CREATE USER {escapedLogin} FOR LOGIN {escapedLogin};\n{grantScript}",
                    conn);
                await createUserCmd.ExecuteNonQueryAsync(TestContext.CancellationToken);
            }

            var lpBuilder = new SqlConnectionStringBuilder(testDb.ConnectionString)
            {
                IntegratedSecurity = false,
                UserID = loginName,
                Password = loginPassword,
            };
            lpConnectionString = lpBuilder.ConnectionString;
            var leastPrivilegeFactory = new SqlConnectionFactory(lpConnectionString);

            // Confirm restricted user genuinely has zero DDL permissions
            await using (SqlConnection lpConn = await leastPrivilegeFactory.CreateOpenConnectionAsync(TestContext.CancellationToken))
            {
                await using var forbiddenDdl = new SqlCommand("CREATE TABLE [sb].[UnauthorizedTable] (Id INT NOT NULL);", lpConn);
                await Assert.ThrowsExactlyAsync<SqlException>(
                    async () => await forbiddenDdl.ExecuteNonQueryAsync(TestContext.CancellationToken));
            }

            // ValidateOnly MUST succeed under least-privilege user
            var validateOptions = new TopologyOptions { ProvisioningMode = ProvisioningMode.ValidateOnly };
            var lpProvisioner = new TopologyProvisioner(leastPrivilegeFactory);
            TopologyProvisioningResult validated = await lpProvisioner.ProvisionAsync(model, validateOptions, TestContext.CancellationToken);
            Assert.AreEqual(ProvisioningMode.ValidateOnly, validated.Mode);
            Assert.AreEqual(TopologyModel.CurrentSchemaVersion, validated.SchemaVersion);

            // ProvisioningMode.None skips validation cleanly
            var noneOptions = new TopologyOptions { ProvisioningMode = ProvisioningMode.None };
            TopologyProvisioningResult noneResult = await lpProvisioner.ProvisionAsync(model, noneOptions, TestContext.CancellationToken);
            Assert.AreEqual(ProvisioningMode.None, noneResult.Mode);
            Assert.IsNull(noneResult.SchemaVersion);

            var skipAllOptions = new TopologyOptions
            {
                ProvisioningMode = ProvisioningMode.None,
                SkipBrokerReadinessCheck = true,
            };
            TopologyProvisioningResult skipped = await lpProvisioner.ProvisionAsync(model, skipAllOptions, TestContext.CancellationToken);
            Assert.IsNull(skipped.DatabaseName);

            // Drop one service + queue and verify ValidateOnly reports both missing objects
            await using (SqlConnection conn = await adminFactory.CreateOpenConnectionAsync(TestContext.CancellationToken))
            {
                await using var dropCmd = new SqlCommand(
                    "DROP SERVICE [//servicebroker.net/services/orders]; DROP QUEUE [sb].[q_orders];",
                    conn);
                await dropCmd.ExecuteNonQueryAsync(TestContext.CancellationToken);
            }

            TopologyValidationException validationEx = await Assert.ThrowsExactlyAsync<TopologyValidationException>(
                async () => await lpProvisioner.ProvisionAsync(model, validateOptions, TestContext.CancellationToken));
            Assert.IsTrue(validationEx.MissingObjects.Contains("QUEUE:[sb].[q_orders]"), "Missing queue should be listed.");
            Assert.IsTrue(validationEx.MissingObjects.Contains("SERVICE:[//servicebroker.net/services/orders]"), "Missing service should be listed.");

            // Disable Service Broker and verify fail-fast ServiceBrokerNotEnabledException (FR-006)
            await ExecuteMasterDatabaseCommandAsync(
                testDb,
                $"ALTER DATABASE {SqlIdentifierValidator.EscapeBracketIdentifier(testDb.DatabaseName)} SET DISABLE_BROKER WITH ROLLBACK IMMEDIATE;");

            ServiceBrokerNotEnabledException disabledEx = await Assert.ThrowsExactlyAsync<ServiceBrokerNotEnabledException>(
                async () => await adminProvisioner.ProvisionAsync(model, autoOptions, TestContext.CancellationToken));
            Assert.AreEqual(testDb.DatabaseName, disabledEx.DatabaseName);
            StringAssert.Contains(disabledEx.Message, $"ALTER DATABASE [{testDb.DatabaseName}] SET ENABLE_BROKER;", StringComparison.Ordinal);
        }
        finally
        {
            using (var testPool = new SqlConnection(testDb.ConnectionString))
            {
                SqlConnection.ClearPool(testPool);
            }

            if (lpConnectionString is not null)
            {
                using var lpPool = new SqlConnection(lpConnectionString);
                SqlConnection.ClearPool(lpPool);
            }

            await ExecuteMasterDatabaseCommandAsync(
                testDb,
                $"IF SUSER_ID(N'{loginName}') IS NOT NULL DROP LOGIN {escapedLogin};");
        }
    }

    [TestMethod]
    public async Task GeneratedOfflineProvisioningScriptExecutesIdempotentlyTwice()
    {
        // IT-TOPO-04 foundation (NFR-020): execute TopologyScriptGenerator output twice consecutively against a fresh DB
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);

        var options = new TopologyOptions { ReplyEndpointName = "pod-0" };
        options.Endpoints.Add(new EndpointTopologyDefinition("orders"));
        options.Endpoints.Add(new EndpointTopologyDefinition("inventory"));
        TopologyModel model = TopologyModel.Build(options);

        string script = TopologyScriptGenerator.GenerateProvisioningScript(model);
        string[] batches = GoBatchSplitRegex()
            .Split(script)
            .Select(static b => b.Trim())
            .Where(static b => !string.IsNullOrWhiteSpace(b))
            .ToArray();

        SqlConnectionFactory factory = testDb.CreateConnectionFactory();
        await using (SqlConnection conn = await factory.CreateOpenConnectionAsync(TestContext.CancellationToken))
        {
            // Execute twice consecutively
            for (int run = 0; run < 2; run++)
            {
                foreach (string batch in batches)
                {
                    await using var cmd = new SqlCommand(batch, conn);
                    await cmd.ExecuteNonQueryAsync(TestContext.CancellationToken);
                }
            }
        }

        // ValidateOnly confirms identical valid catalog state
        var provisioner = new TopologyProvisioner(factory);
        TopologyProvisioningResult result = await provisioner.ProvisionAsync(
            model,
            new TopologyOptions { ProvisioningMode = ProvisioningMode.ValidateOnly },
            TestContext.CancellationToken);

        Assert.AreEqual(TopologyModel.CurrentSchemaVersion, result.SchemaVersion);
    }

    private static async Task ExecuteMasterDatabaseCommandAsync(IsolatedTestDatabase testDb, string sql)
    {
        using (var testPool = new SqlConnection(testDb.ConnectionString))
        {
            SqlConnection.ClearPool(testPool);
        }

        var masterBuilder = new SqlConnectionStringBuilder(testDb.ConnectionString)
        {
            InitialCatalog = "master",
        };

        await using var masterConn = new SqlConnection(masterBuilder.ConnectionString);
        await masterConn.OpenAsync(CancellationToken.None);
        await using var cmd = new SqlCommand(sql, masterConn);
        await cmd.ExecuteNonQueryAsync(CancellationToken.None);
    }
}
