using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Text.Json;
using System.Text.RegularExpressions;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Security;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;
using ServiceBroker.Net.Tests.Fixtures;

namespace ServiceBroker.Net.Tests.Integration;

/// <summary>
/// Real SQL Server integration tests for Feature #20 Wave 2 recurring CRON scheduling:
/// Schema v3-to-v4 upgrade, <c>NEW_BROKER</c> handle reset &amp; orphan timer reconciliation,
/// read-only <c>ValidateOnly</c> index checks, least-privilege zero-DDL execution,
/// atomic fire-and-rearm delivery with zero leaked dialogs, misfire policies,
/// 8-replica concurrent upsert convergence, filtered unique index multi-NULL paused rows,
/// and strict <c>Grpc</c> vs <c>Manual</c> origin isolation.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed partial class RecurringSchedulingIntegrationTests
{
    private const string SchedulerServiceUri = "//servicebroker.net/services/system/scheduler";
    private const string TargetEndpoint = "rec-jobs";
    private const string MessageTypeUrn = "urn:message:it-rec:command:v1";

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task SchemaV3ToV4UpgradeAndNewBrokerReconciliation()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        var topoOptions = new TopologyOptions { ProvisioningMode = ProvisioningMode.AutoCreate };
        topoOptions.Endpoints.Add(new EndpointTopologyDefinition(TargetEndpoint));
        TopologyModel model = TopologyModel.Build(topoOptions);

        // 1. Seed Schema v3 database manually (omitting RecurringSchedules table/indexes and Schema v5 T-SQL bridge objects).
        await using (var conn = new SqlConnection(testDb.ConnectionString))
        {
            await conn.OpenAsync(ct);
            foreach (string statement in TopologyScriptGenerator.GenerateProvisioningStatements(model))
            {
                if (statement.Contains(TopologyModel.RecurringSchedulesTableName, StringComparison.OrdinalIgnoreCase)
                    || statement.Contains(TopologyModel.TSqlDialogPoolTableName, StringComparison.OrdinalIgnoreCase)
                    || statement.Contains(TopologyModel.DefaultTSqlInitiatorQueueName, StringComparison.OrdinalIgnoreCase)
                    || statement.Contains(TopologyModel.TSqlInitiatorServicePath, StringComparison.OrdinalIgnoreCase)
                    || statement.Contains(TopologyModel.SendStoredProcedureName, StringComparison.OrdinalIgnoreCase)
                    || statement.Contains(TopologyModel.PublishStoredProcedureName, StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                await using var cmd = new SqlCommand(statement, conn);
                await cmd.ExecuteNonQueryAsync(ct);
            }

            await using var seedV3 = new SqlCommand(
                """
                INSERT INTO [sb].[SchemaVersions] ([Version], [Description], [LibraryVersion], [ServiceBrokerGuid], [AppliedAtUtc])
                SELECT 3, N'Schema v3 baseline', N'2.2.0', d.service_broker_guid, SYSUTCDATETIME()
                FROM sys.databases AS d WHERE d.database_id = DB_ID();
                """,
                conn);
            await seedV3.ExecuteNonQueryAsync(ct);
        }

        // 2. AutoCreate upgrades cleanly to the current schema with recurring table/indexes and T-SQL bridge objects.
        SqlConnectionFactory factory = testDb.CreateConnectionFactory();
        var provisioner = new TopologyProvisioner(factory);
        TopologyProvisioningResult upgraded = await provisioner.ProvisionAsync(model, topoOptions, ct);
        Assert.AreEqual(6, upgraded.SchemaVersion);
        Assert.AreEqual(TopologyModel.CurrentSchemaVersion, upgraded.SchemaVersion);
        Assert.IsFalse(upgraded.BrokerGuidChanged);

        // 3. Upsert an active recurring schedule via live host, then stop host.
        await using (RecurringTestServerHost server1 = await RecurringTestServerHost.StartAsync(
            testDb.ConnectionString,
            opt => opt.Endpoints.Add(new EndpointTopologyDefinition(TargetEndpoint)),
            ct))
        {
            var recurringService = server1.Services.GetRequiredService<IRecurringScheduleService>();
            var serializer = server1.Services.GetRequiredService<IMessageSerializer>();
            await recurringService.UpsertAsync(
                BuildSendCommand("new-broker-job", "*/2 * * * * *", serializer, "nb-payload"),
                ct);
        }

        // 4. Simulate NEW_BROKER -> AutoCreate resets ConversationHandle = NULL while preserving row.
        await ExecuteMasterAsync(
            testDb,
            $"ALTER DATABASE {SqlIdentifierValidator.EscapeBracketIdentifier(testDb.DatabaseName)} SET NEW_BROKER WITH ROLLBACK IMMEDIATE;",
            ct);

        TopologyProvisioningResult postNewBroker = await provisioner.ProvisionAsync(model, topoOptions, ct);
        Assert.IsTrue(postNewBroker.BrokerGuidChanged);

        await using (var conn = new SqlConnection(testDb.ConnectionString))
        {
            await conn.OpenAsync(ct);
            await using var cmd = new SqlCommand(
                "SELECT [ConversationHandle], [IsPaused] FROM [sb].[RecurringSchedules] WHERE [ScheduleKey] = N'new-broker-job';",
                conn);
            await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct);
            Assert.IsTrue(await reader.ReadAsync(ct), "NEW_BROKER must preserve recurring schedule definition.");
            Assert.IsTrue(await reader.IsDBNullAsync(0, ct), "NEW_BROKER must reset ConversationHandle to NULL.");
            Assert.IsFalse(reader.GetBoolean(1));
        }

        // 5. Restart server + client -> ReconcileOrphanedTimersAsync re-arms fresh timer and delivers!
        var capture = new DeliveryCaptureState();
        await using RecurringTestServerHost server2 = await RecurringTestServerHost.StartAsync(
            testDb.ConnectionString,
            opt => opt.Endpoints.Add(new EndpointTopologyDefinition(TargetEndpoint)),
            ct);
        using IHost clientHost = BuildClientHost(server2.GrpcAddress, "it-rec-nb", capture);
        await clientHost.StartAsync(ct);
        try
        {
            await WaitUntilAsync(
                () => capture.Deliveries.Any(static d => d.Key == "nb-payload"),
                TimeSpan.FromSeconds(15),
                "Orphaned recurring schedule re-armed and delivered after NEW_BROKER",
                ct);

            var recurringService = server2.Services.GetRequiredService<IRecurringScheduleService>();
            Assert.IsTrue(await recurringService.DeleteAsync("new-broker-job", ct));
            await AssertZeroOpenSchedulerDialogsAsync(testDb.ConnectionString, ct);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task ValidateOnlyDetectsMissingRecurringTableOrIndex()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        var autoOptions = new TopologyOptions { ProvisioningMode = ProvisioningMode.AutoCreate };
        autoOptions.Endpoints.Add(new EndpointTopologyDefinition(TargetEndpoint));
        var validateOptions = new TopologyOptions { ProvisioningMode = ProvisioningMode.ValidateOnly };
        validateOptions.Endpoints.Add(new EndpointTopologyDefinition(TargetEndpoint));
        TopologyModel model = TopologyModel.Build(autoOptions);

        var provisioner = new TopologyProvisioner(testDb.CreateConnectionFactory());
        await provisioner.ProvisionAsync(model, autoOptions, ct);

        string uxIndex = TopologyModel.FormatRecurringConversationHandleIndexName(model.SchemaName);
        string ixIndex = TopologyModel.FormatRecurringListingIndexName(model.SchemaName);

        // 1. Drop filtered unique index -> ValidateOnly reports missing INDEX without recreating it.
        await using (var conn = new SqlConnection(testDb.ConnectionString))
        {
            await conn.OpenAsync(ct);
            await using var dropUx = new SqlCommand($"DROP INDEX [{uxIndex}] ON [sb].[RecurringSchedules];", conn);
            await dropUx.ExecuteNonQueryAsync(ct);
        }

        TopologyValidationException uxEx = await Assert.ThrowsExactlyAsync<TopologyValidationException>(() =>
            provisioner.ProvisionAsync(model, validateOptions, ct));
        Assert.IsTrue(uxEx.MissingObjects.Contains($"INDEX:[sb].[RecurringSchedules].[{uxIndex}]", StringComparer.Ordinal));

        // 2. Drop listing index too -> ValidateOnly reports both missing INDEX entries.
        await using (var conn = new SqlConnection(testDb.ConnectionString))
        {
            await conn.OpenAsync(ct);
            await using var dropIx = new SqlCommand($"DROP INDEX [{ixIndex}] ON [sb].[RecurringSchedules];", conn);
            await dropIx.ExecuteNonQueryAsync(ct);
        }

        TopologyValidationException bothEx = await Assert.ThrowsExactlyAsync<TopologyValidationException>(() =>
            provisioner.ProvisionAsync(model, validateOptions, ct));
        Assert.IsTrue(bothEx.MissingObjects.Contains($"INDEX:[sb].[RecurringSchedules].[{uxIndex}]", StringComparer.Ordinal));
        Assert.IsTrue(bothEx.MissingObjects.Contains($"INDEX:[sb].[RecurringSchedules].[{ixIndex}]", StringComparer.Ordinal));

        // 3. Drop table -> ValidateOnly reports missing TABLE.
        await using (var conn = new SqlConnection(testDb.ConnectionString))
        {
            await conn.OpenAsync(ct);
            await using var dropTbl = new SqlCommand("DROP TABLE [sb].[RecurringSchedules];", conn);
            await dropTbl.ExecuteNonQueryAsync(ct);
        }

        TopologyValidationException tblEx = await Assert.ThrowsExactlyAsync<TopologyValidationException>(() =>
            provisioner.ProvisionAsync(model, validateOptions, ct));
        Assert.IsTrue(tblEx.MissingObjects.Contains("TABLE:[sb].[RecurringSchedules]", StringComparer.Ordinal));
    }

    [TestMethod]
    public async Task LeastPrivilegeZeroDdlRoleExecutesRecurringLifecycle()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        const string roleName = "sb_service_runtime";
        string loginName = $"sb_rlp_{Guid.NewGuid():N}"[..24];
        const string loginPassword = "Lp!Rec#2026_Test";
        string escapedLogin = SqlIdentifierValidator.EscapeBracketIdentifier(loginName);

        var topoOptions = new TopologyOptions { ProvisioningMode = ProvisioningMode.AutoCreate };
        topoOptions.Endpoints.Add(new EndpointTopologyDefinition(TargetEndpoint));
        TopologyModel model = TopologyModel.Build(topoOptions);

        try
        {
            await ExecuteMasterAsync(
                testDb,
                $"CREATE LOGIN {escapedLogin} WITH PASSWORD = N'{loginPassword}', CHECK_POLICY = OFF;",
                ct);

            await using (var adminConn = new SqlConnection(testDb.ConnectionString))
            {
                await adminConn.OpenAsync(ct);
                await using (var createRoleCmd = new SqlCommand($"CREATE ROLE [{roleName}];", adminConn))
                {
                    await createRoleCmd.ExecuteNonQueryAsync(ct);
                }

                string script = TopologyScriptGenerator.GenerateProvisioningScript(model, grantRoleName: roleName);
                await ExecuteBatchedScriptAsync(testDb.ConnectionString, script, ct);

                await using var addMemberCmd = new SqlCommand(
                    $"CREATE USER {escapedLogin} FOR LOGIN {escapedLogin}; ALTER ROLE [{roleName}] ADD MEMBER {escapedLogin};",
                    adminConn);
                await addMemberCmd.ExecuteNonQueryAsync(ct);
            }

            var lpConnBuilder = new SqlConnectionStringBuilder(testDb.ConnectionString)
            {
                IntegratedSecurity = false,
                UserID = loginName,
                Password = loginPassword,
            };

            await using RecurringTestServerHost lpServer = await RecurringTestServerHost.StartAsync(
                lpConnBuilder.ConnectionString,
                opt =>
                {
                    opt.ProvisioningMode = ProvisioningMode.ValidateOnly;
                    opt.Endpoints.Add(new EndpointTopologyDefinition(TargetEndpoint));
                },
                ct);

            var capture = new DeliveryCaptureState();
            using IHost clientHost = BuildClientHost(lpServer.GrpcAddress, "it-rec-lp", capture);
            await clientHost.StartAsync(ct);
            try
            {
                var recurringService = lpServer.Services.GetRequiredService<IRecurringScheduleService>();
                var serializer = lpServer.Services.GetRequiredService<IMessageSerializer>();

                await recurringService.UpsertAsync(
                    BuildSendCommand("lp-job", "*/2 * * * * *", serializer, "lp-tick"),
                    ct);

                await WaitUntilAsync(
                    () => capture.Deliveries.Count >= 2,
                    TimeSpan.FromSeconds(15),
                    "At least 2 recurring ticks under zero-DDL role",
                    ct);

                Assert.IsGreaterThanOrEqualTo(2, capture.Deliveries.Select(static d => d.MessageId).Distinct().Count());
                Assert.IsTrue((await recurringService.PauseAsync("lp-job", ct)).Changed);

                RecurringScheduleTriggerOutcome triggered = await recurringService.TriggerNowAsync("lp-job", ct);
                Assert.IsTrue(triggered.Found);
                Assert.IsNotNull(triggered.MessageId);

                Assert.IsTrue((await recurringService.ResumeAsync("lp-job", ct)).Changed);
                Assert.IsTrue(await recurringService.DeleteAsync("lp-job", ct));
                await AssertZeroOpenSchedulerDialogsAsync(testDb.ConnectionString, ct);
            }
            finally
            {
                await clientHost.StopAsync(CancellationToken.None);
            }
        }
        finally
        {
            await TryDropLoginAsync(testDb, escapedLogin);
        }
    }

    [TestMethod]
    public async Task AtomicFireAndRearmDeliversDistinctMessageIdsAndHeaders()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using RecurringTestServerHost server = await RecurringTestServerHost.StartAsync(
            testDb.ConnectionString,
            opt => opt.Endpoints.Add(new EndpointTopologyDefinition(TargetEndpoint)),
            ct);

        var capture = new DeliveryCaptureState();
        using IHost clientHost = BuildClientHost(server.GrpcAddress, "it-rec-fire", capture);
        await clientHost.StartAsync(ct);
        try
        {
            var recurringService = server.Services.GetRequiredService<IRecurringScheduleService>();
            var serializer = server.Services.GetRequiredService<IMessageSerializer>();

            await recurringService.UpsertAsync(
                BuildSendCommand("fast-tick", "*/2 * * * * *", serializer, "tick-body", timeToLiveMs: 30_000),
                ct);

            await WaitUntilAsync(
                () => capture.Deliveries.Count >= 3,
                TimeSpan.FromSeconds(18),
                "At least 3 recurring deliveries with distinct MessageIds",
                ct);

            CapturedDelivery[] snapshot = capture.Deliveries.ToArray();
            Assert.IsGreaterThanOrEqualTo(3, snapshot.Select(static d => d.MessageId).Distinct().Count());

            foreach (CapturedDelivery delivery in snapshot)
            {
                Assert.AreEqual("fast-tick", delivery.Headers[ServiceBrokerHeaders.RecurringScheduleKey]);
                Assert.IsTrue(DateTimeOffset.TryParse(
                    delivery.Headers[ServiceBrokerHeaders.RecurringFireTimeUtc],
                    CultureInfo.InvariantCulture,
                    DateTimeStyles.RoundtripKind,
                    out _));
                Assert.IsNotNull(delivery.ExpiresAt);
                Assert.IsTrue(delivery.ExpiresAt.Value > delivery.SentAt);
            }

            var store = server.Services.GetRequiredService<IRecurringScheduleStore>();
            IReadOnlyList<RecurringScheduleRecord> rows = await store.ListAsync("sb", 10, ct);
            RecurringScheduleRecord row = rows.Single(static r => r.ScheduleKey == "fast-tick");
            Assert.IsGreaterThanOrEqualTo(3L, row.TotalFireCount);
            Assert.IsNotNull(row.LastFireTimeUtc);

            Assert.IsTrue(await recurringService.DeleteAsync("fast-tick", ct));
            await AssertZeroOpenSchedulerDialogsAsync(testDb.ConnectionString, ct);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task MisfirePoliciesSkipMissedVsFireOnceIfMissed()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        await using RecurringTestServerHost server = await RecurringTestServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.Endpoints.Add(new EndpointTopologyDefinition(TargetEndpoint));
                opt.RecurringMisfireGracePeriod = TimeSpan.FromSeconds(5);
            },
            ct);

        var recurringService = server.Services.GetRequiredService<IRecurringScheduleService>();
        var serializer = server.Services.GetRequiredService<IMessageSerializer>();
        var store = server.Services.GetRequiredService<IRecurringScheduleStore>();
        var txFactory = server.Services.GetRequiredService<IBrokerTransactionFactory>();

        await recurringService.UpsertAsync(
            BuildSendCommand("misfire-skip", "0 * * * * *", serializer, "skip-payload", misfirePolicy: RecurringMisfirePolicy.SkipMissed),
            ct);
        await recurringService.UpsertAsync(
            BuildSendCommand("misfire-catchup", "0 * * * * *", serializer, "catchup-payload", misfirePolicy: RecurringMisfirePolicy.FireOnceIfMissed),
            ct);

        // Push both NextFireTimeUtc 10 minutes into the past (well beyond the 5s grace period).
        await using (var conn = new SqlConnection(testDb.ConnectionString))
        {
            await conn.OpenAsync(ct);
            await using var cmd = new SqlCommand(
                "UPDATE [sb].[RecurringSchedules] SET [NextFireTimeUtc] = DATEADD(MINUTE, -10, SYSUTCDATETIME());",
                conn);
            await cmd.ExecuteNonQueryAsync(ct);
        }

        IReadOnlyList<RecurringScheduleRecord> rows = await store.ListAsync("sb", 10, ct);
        Guid skipHandle = rows.Single(static r => r.ScheduleKey == "misfire-skip").ConversationHandle!.Value;
        Guid catchupHandle = rows.Single(static r => r.ScheduleKey == "misfire-catchup").ConversationHandle!.Value;

        var capture = new DeliveryCaptureState();
        using IHost clientHost = BuildClientHost(server.GrpcAddress, "it-rec-misfire", capture);
        await clientHost.StartAsync(ct);
        try
        {
            bool skipRearmed = await txFactory.ExecuteAutonomousAsync(
                (tx, token) => recurringService.ProcessDialogTimerAsync(tx, "sb", skipHandle, [], token),
                ct);
            bool catchupRearmed = await txFactory.ExecuteAutonomousAsync(
                (tx, token) => recurringService.ProcessDialogTimerAsync(tx, "sb", catchupHandle, [], token),
                ct);

            Assert.IsTrue(skipRearmed);
            Assert.IsTrue(catchupRearmed);

            await WaitUntilAsync(
                () => capture.Deliveries.Any(static d => d.Key == "catchup-payload"),
                TimeSpan.FromSeconds(15),
                "FireOnceIfMissed catch-up delivery",
                ct);
            await Task.Delay(TimeSpan.FromMilliseconds(400), ct);

            Assert.IsFalse(capture.Deliveries.Any(static d => d.Key == "skip-payload"), "SkipMissed must not dispatch overdue execution.");
            Assert.AreEqual(1, capture.Deliveries.Count(static d => d.Key == "catchup-payload"));

            IReadOnlyList<RecurringScheduleRecord> after = await store.ListAsync("sb", 10, ct);
            RecurringScheduleRecord skipRow = after.Single(static r => r.ScheduleKey == "misfire-skip");
            RecurringScheduleRecord catchupRow = after.Single(static r => r.ScheduleKey == "misfire-catchup");

            Assert.AreEqual(0L, skipRow.TotalFireCount);
            Assert.IsTrue(skipRow.NextFireTimeUtc > DateTimeOffset.UtcNow.AddSeconds(-1));
            Assert.AreEqual(1L, catchupRow.TotalFireCount);
            Assert.IsTrue(catchupRow.NextFireTimeUtc > DateTimeOffset.UtcNow.AddSeconds(-1));

            Assert.IsTrue(await recurringService.DeleteAsync("misfire-skip", ct));
            Assert.IsTrue(await recurringService.DeleteAsync("misfire-catchup", ct));
            await AssertZeroOpenSchedulerDialogsAsync(testDb.ConnectionString, ct);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task EightConcurrentReplicasUpsertSameScheduleKeyConvergeToSingleTimer()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using RecurringTestServerHost server = await RecurringTestServerHost.StartAsync(
            testDb.ConnectionString,
            opt => opt.Endpoints.Add(new EndpointTopologyDefinition(TargetEndpoint)),
            ct);

        var recurringService = server.Services.GetRequiredService<IRecurringScheduleService>();
        var serializer = server.Services.GetRequiredService<IMessageSerializer>();

        Task<RecurringScheduleUpsertOutcome>[] tasks = Enumerable.Range(0, 8)
            .Select(i => recurringService.UpsertAsync(
                BuildSendCommand("shared-replica-job", "*/2 * * * * *", serializer, $"replica-{i}"),
                ct))
            .ToArray();

        RecurringScheduleUpsertOutcome[] outcomes = await Task.WhenAll(tasks);
        Assert.IsTrue(outcomes.All(static o => !o.IsPaused && o.NextFireTimeUtc.HasValue));

        var store = server.Services.GetRequiredService<IRecurringScheduleStore>();
        RecurringScheduleCounts counts = await store.GetCountsAsync("sb", ct);
        Assert.AreEqual(1L, counts.TotalCount);
        Assert.AreEqual(1L, counts.ActiveCount);

        Assert.IsTrue(await recurringService.DeleteAsync("shared-replica-job", ct));
        await AssertZeroOpenSchedulerDialogsAsync(testDb.ConnectionString, ct);
    }

    [TestMethod]
    public async Task MultiplePausedSchedulesAllowNullConversationHandles()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using RecurringTestServerHost server = await RecurringTestServerHost.StartAsync(
            testDb.ConnectionString,
            opt => opt.Endpoints.Add(new EndpointTopologyDefinition(TargetEndpoint)),
            ct);

        var recurringService = server.Services.GetRequiredService<IRecurringScheduleService>();
        var serializer = server.Services.GetRequiredService<IMessageSerializer>();
        var store = server.Services.GetRequiredService<IRecurringScheduleStore>();

        string[] keys = ["pause-a", "pause-b", "pause-c"];
        foreach (string key in keys)
        {
            await recurringService.UpsertAsync(BuildSendCommand(key, "0 * * * * *", serializer, key), ct);
        }

        await Task.WhenAll(keys.Select(k => recurringService.PauseAsync(k, ct)));

        RecurringScheduleCounts counts = await store.GetCountsAsync("sb", ct);
        Assert.AreEqual(3L, counts.TotalCount);
        Assert.AreEqual(0L, counts.ActiveCount);
        Assert.AreEqual(3L, counts.PausedCount);

        IReadOnlyList<RecurringScheduleRecord> rows = await store.ListAsync("sb", 10, ct);
        Assert.IsTrue(rows.All(static r => r.IsPaused && r.ConversationHandle is null));

        await AssertZeroOpenSchedulerDialogsAsync(testDb.ConnectionString, ct);
    }

    [TestMethod]
    public async Task OriginIsolationProtectsManualAndGrpcSchedules()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using RecurringTestServerHost server = await RecurringTestServerHost.StartAsync(
            testDb.ConnectionString,
            opt => opt.Endpoints.Add(new EndpointTopologyDefinition(TargetEndpoint)),
            ct);

        var recurringService = server.Services.GetRequiredService<IRecurringScheduleService>();
        var serializer = server.Services.GetRequiredService<IMessageSerializer>();
        var store = server.Services.GetRequiredService<IRecurringScheduleStore>();

        // 1. Create Manual schedule via CreateManualAsync.
        RecurringScheduleRecord manual = await recurringService.CreateManualAsync(
            BuildSendCommand(
                "manual-owned",
                "0 * * * * *",
                serializer,
                "orig-manual-key",
                headers: new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase) { ["x-origin-header"] = "keep-me" }),
            ct);
        Assert.AreEqual(RecurringScheduleOrigin.Manual, manual.Origin);

        // 2. Duplicate CreateManualAsync throws RecurringScheduleAlreadyExistsException.
        await Assert.ThrowsExactlyAsync<RecurringScheduleAlreadyExistsException>(() =>
            recurringService.CreateManualAsync(
                BuildSendCommand("manual-owned", "0 * * * * *", serializer, "dup"),
                ct));

        // 3. gRPC UpsertAsync targeting Manual row throws RecurringScheduleOriginConflictException without mutation.
        await Assert.ThrowsExactlyAsync<RecurringScheduleOriginConflictException>(() =>
            recurringService.UpsertAsync(
                BuildSendCommand("manual-owned", "*/5 * * * * *", serializer, "overwrite", origin: RecurringScheduleOrigin.Grpc),
                ct));

        RecurringScheduleRecord unchanged = (await store.ListAsync("sb", 10, ct)).Single(static r => r.ScheduleKey == "manual-owned");
        Assert.AreEqual("0 * * * * *", unchanged.CronExpression);
        Assert.AreEqual(RecurringScheduleOrigin.Manual, unchanged.Origin);

        // 4. Pause Manual schedule, then UpdateManualAsync omitting Payload & Headers preserves both.
        Assert.IsTrue((await recurringService.PauseAsync("manual-owned", ct)).Changed);
        RecurringScheduleRecord? updated = await recurringService.UpdateManualAsync(
            new UpdateManualRecurringScheduleCommand(
                "manual-owned",
                "*/15 * * * * *",
                "UTC",
                RecurringMisfirePolicy.FireOnceIfMissed,
                ScheduledMessageOperationKind.Send,
                TargetEndpoint,
                PartitionKey: "pk-edit",
                MessageType: MessageTypeUrn,
                MessageTypes: [MessageTypeUrn],
                TimeToLiveMs: 45_000,
                HasPayloadUpdate: false,
                Payload: null,
                HasHeadersUpdate: false,
                Headers: null),
            ct);

        Assert.IsNotNull(updated);
        Assert.IsTrue(updated.IsPaused);
        Assert.AreEqual(RecurringScheduleOrigin.Manual, updated.Origin);
        Assert.AreEqual("*/15 * * * * *", updated.CronExpression);
        MessageEnvelope updatedEnv = serializer.DeserializeEnvelope(updated.EnvelopeJsonUtf8);
        Assert.AreEqual("orig-manual-key", updatedEnv.Payload.GetProperty("key").GetString());
        Assert.AreEqual("keep-me", updatedEnv.Headers["x-origin-header"]);

        // 5. Create gRPC schedule; UpdateManualAsync throws RecurringScheduleOriginConflictException.
        await recurringService.UpsertAsync(
            BuildSendCommand("grpc-owned", "0 * * * * *", serializer, "orig-grpc-key", origin: RecurringScheduleOrigin.Grpc),
            ct);

        await Assert.ThrowsExactlyAsync<RecurringScheduleOriginConflictException>(() =>
            recurringService.UpdateManualAsync(
                new UpdateManualRecurringScheduleCommand(
                    "grpc-owned",
                    "*/5 * * * * *",
                    "UTC",
                    RecurringMisfirePolicy.SkipMissed,
                    ScheduledMessageOperationKind.Send,
                    TargetEndpoint,
                    null,
                    MessageTypeUrn,
                    [MessageTypeUrn],
                    null,
                    HasPayloadUpdate: false,
                    Payload: null,
                    HasHeadersUpdate: false,
                    Headers: null),
                ct));

        // 6. Operational controls work identically on both Manual and Grpc origins, with zero leaked dialogs on cleanup.
        Assert.IsTrue((await recurringService.ResumeAsync("manual-owned", ct)).Changed);
        Assert.IsTrue((await recurringService.TriggerNowAsync("manual-owned", ct)).Found);
        Assert.IsTrue((await recurringService.PauseAsync("grpc-owned", ct)).Changed);
        Assert.IsTrue((await recurringService.TriggerNowAsync("grpc-owned", ct)).Found);
        Assert.IsTrue((await recurringService.ResumeAsync("grpc-owned", ct)).Changed);
        Assert.IsTrue(await recurringService.DeleteAsync("manual-owned", ct));
        Assert.IsTrue(await recurringService.DeleteAsync("grpc-owned", ct));
        await AssertZeroOpenSchedulerDialogsAsync(testDb.ConnectionString, ct);
    }

    [TestMethod]
    public async Task EndToEndClientGrpcAclsStartupDeclarationAndOriginIsolation()
    {
        const string fullKey = "sb-e2e-rec-full-key-0123456789";
        const string manageOnlyKey = "sb-e2e-rec-manage-only-0123456789";
        const string sendOnlyKey = "sb-e2e-rec-send-only-0123456789";

        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        await using RecurringTestServerHost server = await RecurringTestServerHost.StartAsync(
            testDb.ConnectionString,
            opt => opt.Endpoints.Add(new EndpointTopologyDefinition(TargetEndpoint)),
            ct,
            configureSecurity: sec =>
            {
                sec.Grpc.Mode = GrpcAuthMode.ApiKey;
                sec.Grpc.RequireTls = false;
                sec.Grpc.ApiKeys =
                [
                    new ApiKeyCredentialOptions
                    {
                        Principal = "full-client",
                        KeySha256 = ComputeSha256Hex(fullKey),
                        Enabled = true,
                    },
                    new ApiKeyCredentialOptions
                    {
                        Principal = "manage-only",
                        KeySha256 = ComputeSha256Hex(manageOnlyKey),
                        Enabled = true,
                    },
                    new ApiKeyCredentialOptions
                    {
                        Principal = "send-only",
                        KeySha256 = ComputeSha256Hex(sendOnlyKey),
                        Enabled = true,
                    },
                ];
                sec.Grpc.Policies =
                [
                    new EndpointAclRule
                    {
                        Principal = "full-client",
                        AllowConsume = [TargetEndpoint],
                        AllowRegisterEndpoint = [TargetEndpoint],
                        AllowScheduleSend = [TargetEndpoint],
                        AllowManageRecurringSchedules = ["e2e-*"],
                    },
                    new EndpointAclRule
                    {
                        Principal = "manage-only",
                        AllowManageRecurringSchedules = ["e2e-*"],
                    },
                    new EndpointAclRule
                    {
                        Principal = "send-only",
                        AllowScheduleSend = [TargetEndpoint],
                    },
                ];
            });

        var capture = new DeliveryCaptureState();
        using IHost fullClient = BuildSecuredClientHost(
            server.GrpcAddress,
            "it-rec-e2e-full",
            fullKey,
            capture,
            configureStartup: cfg =>
                cfg.AddRecurringSend(
                    "e2e-startup",
                    TargetEndpoint,
                    "*/2 * * * * *",
                    new RecurringCommand("startup-tick"),
                    opt => opt.TimeToLive = TimeSpan.FromSeconds(30)));
        using IHost manageOnlyClient = BuildSecuredClientHost(server.GrpcAddress, "it-rec-e2e-mo", manageOnlyKey, capture: null);
        using IHost sendOnlyClient = BuildSecuredClientHost(server.GrpcAddress, "it-rec-e2e-so", sendOnlyKey, capture: null);

        await fullClient.StartAsync(ct);
        await manageOnlyClient.StartAsync(ct);
        await sendOnlyClient.StartAsync(ct);
        try
        {
            IRecurringMessageScheduler fullScheduler = fullClient.Services.GetRequiredService<IRecurringMessageScheduler>();
            IRecurringMessageScheduler manageOnlyScheduler = manageOnlyClient.Services.GetRequiredService<IRecurringMessageScheduler>();
            IRecurringMessageScheduler sendOnlyScheduler = sendOnlyClient.Services.GetRequiredService<IRecurringMessageScheduler>();

            // 1. Startup AddRecurringSend<T> delivered automatically over secured gRPC.
            await WaitUntilAsync(
                () => capture.Deliveries.Any(static d => d.Key == "startup-tick"),
                TimeSpan.FromSeconds(15),
                "Startup AddRecurringSend delivered over ApiKey-secured gRPC",
                ct);

            // 2. ACL denials: manage-only lacks AllowScheduleSend; send-only lacks AllowManageRecurringSchedules.
            await Assert.ThrowsExactlyAsync<BrokerAuthorizationException>(() =>
                manageOnlyScheduler.UpsertRecurringSendAsync("e2e-denied-send", TargetEndpoint, "0 * * * *", new RecurringCommand("no"), cancellationToken: ct));
            await Assert.ThrowsExactlyAsync<BrokerAuthorizationException>(() =>
                sendOnlyScheduler.UpsertRecurringSendAsync("e2e-denied-manage", TargetEndpoint, "0 * * * *", new RecurringCommand("no"), cancellationToken: ct));
            await Assert.ThrowsExactlyAsync<BrokerAuthorizationException>(() =>
                sendOnlyScheduler.PauseRecurringAsync("e2e-startup", ct));

            // 3. Cross-origin protection: gRPC UpsertRecurringSchedule against a Manual schedule returns FailedPrecondition.
            var recurringService = server.Services.GetRequiredService<IRecurringScheduleService>();
            var serializer = server.Services.GetRequiredService<IMessageSerializer>();
            await recurringService.CreateManualAsync(
                BuildSendCommand("e2e-manual", "0 * * * *", serializer, "manual-tick"),
                ct);

            BrokerUnavailableException conflictEx = await Assert.ThrowsExactlyAsync<BrokerUnavailableException>(() =>
                fullScheduler.UpsertRecurringSendAsync("e2e-manual", TargetEndpoint, "*/5 * * * *", new RecurringCommand("overwrite"), cancellationToken: ct));
            Assert.IsInstanceOfType<global::Grpc.Core.RpcException>(conflictEx.InnerException);
            Assert.AreEqual(
                global::Grpc.Core.StatusCode.FailedPrecondition,
                ((global::Grpc.Core.RpcException)conflictEx.InnerException!).StatusCode);

            // 4. Pause / TriggerNow / Resume / Delete work via gRPC on BOTH Grpc and Manual origins.
            Assert.IsTrue(await fullScheduler.PauseRecurringAsync("e2e-startup", ct));
            Assert.IsNotNull(await fullScheduler.TriggerRecurringNowAsync("e2e-startup", ct));
            Assert.IsTrue(await fullScheduler.ResumeRecurringAsync("e2e-startup", ct));
            Assert.IsTrue(await fullScheduler.DeleteRecurringAsync("e2e-startup", ct));

            Assert.IsTrue(await manageOnlyScheduler.PauseRecurringAsync("e2e-manual", ct));
            Assert.IsNotNull(await manageOnlyScheduler.TriggerRecurringNowAsync("e2e-manual", ct));
            Assert.IsTrue(await manageOnlyScheduler.ResumeRecurringAsync("e2e-manual", ct));
            Assert.IsTrue(await manageOnlyScheduler.DeleteRecurringAsync("e2e-manual", ct));

            await AssertZeroOpenSchedulerDialogsAsync(testDb.ConnectionString, ct);
        }
        finally
        {
            await sendOnlyClient.StopAsync(CancellationToken.None);
            await manageOnlyClient.StopAsync(CancellationToken.None);
            await fullClient.StopAsync(CancellationToken.None);
        }
    }

    private static UpsertRecurringScheduleCommand BuildSendCommand(
        string scheduleKey,
        string cronExpression,
        IMessageSerializer serializer,
        string payloadKey,
        long? timeToLiveMs = null,
        RecurringMisfirePolicy misfirePolicy = RecurringMisfirePolicy.SkipMissed,
        RecurringScheduleOrigin origin = RecurringScheduleOrigin.Grpc,
        IReadOnlyDictionary<string, string>? headers = null)
    {
        using JsonDocument doc = JsonDocument.Parse(JsonSerializer.Serialize(new { key = payloadKey }));
        var envelope = new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = Guid.CreateVersion7(),
            MessageType = MessageTypeUrn,
            MessageTypes = [MessageTypeUrn],
            SchemaVersion = 1,
            SentAt = DateTimeOffset.UtcNow,
            SourceService = "//servicebroker.net/services/broker/bus",
            DestinationService = TopologyModel.FormatEndpointServiceUri("//servicebroker.net", TargetEndpoint),
            ContentType = serializer.ContentType,
            Headers = headers ?? new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
            Payload = doc.RootElement.Clone(),
        };

        return new UpsertRecurringScheduleCommand(
            scheduleKey,
            cronExpression,
            "UTC",
            misfirePolicy,
            ScheduledMessageOperationKind.Send,
            TargetEndpoint,
            PartitionKey: null,
            MessageTypes: [],
            EnvelopeJsonUtf8: serializer.SerializeEnvelope(envelope),
            TimeToLiveMs: timeToLiveMs,
            Origin: origin);
    }

    private static IHost BuildClientHost(Uri grpcAddress, string applicationName, DeliveryCaptureState capture)
    {
        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.Services.AddSingleton(capture);
        builder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = grpcAddress;
                opt.ApplicationName = applicationName;
                opt.ShutdownTimeout = TimeSpan.FromSeconds(3);
            });
            cfg.ReceiveEndpoint(TargetEndpoint, ep => ep.ConfigureConsumer<CaptureCommandConsumer>());
        });
        return builder.Build();
    }

    private static IHost BuildSecuredClientHost(
        Uri grpcAddress,
        string applicationName,
        string apiKey,
        DeliveryCaptureState? capture,
        Action<IServiceBrokerClientConfigurator>? configureStartup = null)
    {
        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        if (capture is not null)
        {
            builder.Services.AddSingleton(capture);
        }

        builder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = grpcAddress;
                opt.ApplicationName = applicationName;
                opt.AllowInsecureCredentials = true;
                opt.CredentialsProvider = new ServiceBroker.Net.Client.Security.StaticApiKeyCredentialsProvider(apiKey);
                opt.ShutdownTimeout = TimeSpan.FromSeconds(3);
            });

            if (capture is not null)
            {
                cfg.ReceiveEndpoint(TargetEndpoint, ep => ep.ConfigureConsumer<CaptureCommandConsumer>());
            }

            configureStartup?.Invoke(cfg);
        });
        return builder.Build();
    }

    private static string ComputeSha256Hex(string rawKey) =>
        Convert.ToHexStringLower(System.Security.Cryptography.SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(rawKey)));

    private static async Task WaitUntilAsync(
        Func<bool> condition,
        TimeSpan timeout,
        string description,
        CancellationToken ct)
    {
        var sw = Stopwatch.StartNew();
        while (sw.Elapsed < timeout)
        {
            if (condition())
            {
                return;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(50), ct);
        }

        Assert.Fail($"Timed out after {timeout.TotalSeconds:F1}s waiting for: {description}.");
    }

    private static async Task AssertZeroOpenSchedulerDialogsAsync(string connectionString, CancellationToken ct)
    {
        var sw = Stopwatch.StartNew();
        long openDialogs = -1;
        while (sw.Elapsed < TimeSpan.FromSeconds(5))
        {
            await using var conn = new SqlConnection(connectionString);
            await conn.OpenAsync(ct);
            await using var cmd = new SqlCommand(
                """
                SELECT COUNT_BIG(*)
                FROM sys.conversation_endpoints
                WHERE far_service = @serviceUri AND state NOT IN ('CD');
                """,
                conn);
            cmd.Parameters.AddWithValue("@serviceUri", SchedulerServiceUri);
            openDialogs = Convert.ToInt64(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
            if (openDialogs == 0)
            {
                return;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(100), ct);
        }

        Assert.AreEqual(0L, openDialogs, $"Expected zero open scheduler dialogs in sys.conversation_endpoints, found {openDialogs}.");
    }

    private static async Task ExecuteMasterAsync(IsolatedTestDatabase testDb, string sql, CancellationToken ct)
    {
        var builder = new SqlConnectionStringBuilder(testDb.ConnectionString) { InitialCatalog = "master" };
        await using var conn = new SqlConnection(builder.ConnectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand(sql, conn);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task TryDropLoginAsync(IsolatedTestDatabase testDb, string escapedLogin)
    {
        try
        {
            await ExecuteMasterAsync(
                testDb,
                $"IF EXISTS (SELECT 1 FROM sys.server_principals WHERE name = N'{escapedLogin.Trim('[', ']')}') DROP LOGIN {escapedLogin};",
                CancellationToken.None);
        }
        catch (SqlException)
        {
            // Best-effort cleanup of test login.
        }
    }

    private static async Task ExecuteBatchedScriptAsync(string connectionString, string script, CancellationToken ct)
    {
        string[] batches = GoBatchSplitterRegex().Split(script);
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);

        foreach (string batch in batches)
        {
            if (string.IsNullOrWhiteSpace(batch))
            {
                continue;
            }

            await using var cmd = new SqlCommand(batch, conn);
            await cmd.ExecuteNonQueryAsync(ct);
        }
    }

    [GeneratedRegex(@"^\s*GO\s*$", RegexOptions.Multiline | RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex GoBatchSplitterRegex();

    private sealed class RecurringTestServerHost : IAsyncDisposable
    {
        private readonly WebApplication _app;

        private RecurringTestServerHost(WebApplication app, Uri grpcAddress)
        {
            _app = app;
            GrpcAddress = grpcAddress;
        }

        public Uri GrpcAddress { get; }
        public IServiceProvider Services => _app.Services;

        public static async Task<RecurringTestServerHost> StartAsync(
            string sqlConnectionString,
            Action<SqlServerTransportOptions> configureSql,
            CancellationToken ct,
            Action<BrokerSecurityOptions>? configureSecurity = null)
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.SetMinimumLevel(LogLevel.Warning);
            builder.WebHost.ConfigureKestrel(kestrel =>
            {
                kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
            });

            builder.Services.AddServiceBrokerService(
                opt =>
                {
                    opt.ConnectionString = sqlConnectionString;
                    opt.ProvisioningMode = ProvisioningMode.AutoCreate;
                    configureSql(opt);
                },
                configureManagement: null,
                configureSecurity: configureSecurity);

            WebApplication app = builder.Build();
            app.MapServiceBrokerGrpc();
            await app.StartAsync(ct).ConfigureAwait(false);

            IServer server = app.Services.GetRequiredService<IServer>();
            string address = server.Features.Get<IServerAddressesFeature>()!.Addresses.First();
            return new RecurringTestServerHost(app, new Uri(address));
        }

        public async ValueTask DisposeAsync()
        {
            await _app.StopAsync(CancellationToken.None).ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
        }
    }

    [MessageType(MessageTypeUrn)]
    private sealed record RecurringCommand(string Key);

    private sealed record CapturedDelivery(
        string Key,
        Guid MessageId,
        DateTimeOffset SentAt,
        DateTimeOffset? ExpiresAt,
        IReadOnlyDictionary<string, string> Headers);

    private sealed class DeliveryCaptureState
    {
        public ConcurrentQueue<CapturedDelivery> Deliveries { get; } = new();
    }

    private sealed class CaptureCommandConsumer(DeliveryCaptureState state) : IConsumer<RecurringCommand>
    {
        public Task ConsumeAsync(ConsumeContext<RecurringCommand> context, CancellationToken cancellationToken = default)
        {
            state.Deliveries.Enqueue(new CapturedDelivery(
                context.Message.Key,
                context.MessageId,
                context.SentAt,
                context.ExpiresAt,
                context.Headers));
            return Task.CompletedTask;
        }
    }
}
