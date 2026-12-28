using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using System.Text.RegularExpressions;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.EntityFrameworkCore;
using ServiceBroker.Net.EntityFrameworkCore.Entities;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Health;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Management;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;
using ServiceBroker.Net.Service.WebUi;
using ServiceBroker.Net.Tests.Fixtures;
using ServiceBroker.Net.Tests.Unit.Outbox;

namespace ServiceBroker.Net.Tests.Integration;

/// <summary>
/// Real SQL Server 2022 + ASP.NET Core gRPC/HTTP integration tests for Feature #03
/// public message scheduling, cancellation, restart durability, race safety, atomic consume-and-schedule,
/// schema v1-to-v2 upgrade, least-privilege <c>ValidateOnly</c>, scale/dialog-leak checks,
/// and transactional EF Core Outbox/Inbox scheduling.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed partial class MessageSchedulingIntegrationTests
{
    private const string SchedulerServiceUri = "//servicebroker.net/services/system/scheduler";
    private const string SchedulerQueueName = "q_scheduler";
    private const string OrdersEndpoint = "sched-orders";
    private const string AuditEndpointA = "sched-audit-a";
    private const string AuditEndpointB = "sched-audit-b";
    private const string CancelEndpoint = "sched-cancel";
    private const string RestartEndpoint = "sched-restart";
    private const string RaceEndpoint = "sched-race";
    private const string AtomicTriggerEndpoint = "sched-atomic-trigger";
    private const string AtomicFollowUpEndpoint = "sched-atomic-followup";
    private const string LeastPrivEndpoint = "sched-lp";
    private const string ScaleEndpoint = "sched-scale";
    private const string RetentionEndpoint = "sched-retention";
    private const string OutboxEndpoint = "sched-outbox";
    private const string InboxTriggerEndpoint = "sched-inbox-trigger";
    private const string InboxFollowUpEndpoint = "sched-inbox-followup";

    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task ScheduledSendAndPublishFireAccuratelyAfterDelay()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using SchedulingTestServerHost server = await SchedulingTestServerHost.StartAsync(
            testDb.ConnectionString,
            static _ => { },
            static _ => { },
            ct);

        var capture = new DeliveryCaptureState();
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-sched-basic",
            services => services.AddSingleton(capture),
            cfg =>
            {
                cfg.ReceiveEndpoint(OrdersEndpoint, ep => ep.ConfigureConsumer<CaptureCommandConsumer>());
                cfg.ReceiveEndpoint(AuditEndpointA, ep => ep.ConfigureConsumer<CaptureEventConsumerA>());
                cfg.ReceiveEndpoint(AuditEndpointB, ep => ep.ConfigureConsumer<CaptureEventConsumerB>());
            });

        await clientHost.StartAsync(ct);
        try
        {
            // Allow gRPC subscribe streams to register pub/sub endpoints before scheduling.
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);

            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            DateTimeOffset scheduledStart = DateTimeOffset.UtcNow;
            DateTimeOffset ctxTarget = scheduledStart.AddSeconds(2);
            var sw = Stopwatch.StartNew();

            ScheduledMessageHandle sendHandle = await bus.ScheduleSendAsync(
                OrdersEndpoint,
                TimeSpan.FromSeconds(2),
                new SchedCommand("cmd-delayed"),
                cancellationToken: ct);

            ScheduledMessageHandle pubHandle = await bus.SchedulePublishAsync(
                TimeSpan.FromSeconds(2),
                new SchedEvent("evt-delayed"),
                cancellationToken: ct);

            ISendEndpoint orders = await bus.GetSendEndpointAsync(OrdersEndpoint, ct);
            await orders.SendAsync(
                new SchedCommand("cmd-ctx-ttl"),
                ctx =>
                {
                    ctx.ScheduledEnqueueTime = ctxTarget;
                    ctx.TimeToLive = TimeSpan.FromSeconds(10);
                },
                ct);

            Assert.AreNotEqual(Guid.Empty, sendHandle.TokenId);
            Assert.AreNotEqual(Guid.Empty, pubHandle.TokenId);

            // Confirm none arrive prematurely within the initial window.
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
            Assert.IsEmpty(capture.Commands, "Scheduled commands must not arrive before delay elapses.");
            Assert.IsEmpty(capture.EventsA, "Scheduled event (subscriber A) must not arrive before delay elapses.");
            Assert.IsEmpty(capture.EventsB, "Scheduled event (subscriber B) must not arrive before delay elapses.");

            await WaitUntilAsync(
                () => capture.Commands.Count == 2 && capture.EventsA.Count == 1 && capture.EventsB.Count == 1,
                TimeSpan.FromSeconds(15),
                "All 4 scheduled deliveries (2 commands + 2 event subscribers)",
                ct);

            Assert.IsGreaterThanOrEqualTo(1.0, sw.Elapsed.TotalSeconds, "Expected scheduled delivery delay of ~2s.");

            CapturedDelivery cmdDelayed = capture.Commands.Values.Single(static c => c.Key == "cmd-delayed");
            CapturedDelivery cmdCtxTtl = capture.Commands.Values.Single(static c => c.Key == "cmd-ctx-ttl");
            CapturedDelivery evtA = capture.EventsA.Values.Single();
            CapturedDelivery evtB = capture.EventsB.Values.Single();

            AssertHasValidScheduledHeader(cmdDelayed.Headers);
            AssertHasValidScheduledHeader(cmdCtxTtl.Headers);
            AssertHasValidScheduledHeader(evtA.Headers);
            AssertHasValidScheduledHeader(evtB.Headers);
            Assert.IsNotNull(cmdCtxTtl.ExpiresAt, "Expected ExpiresAt to be populated when TimeToLive is set.");
            Assert.IsTrue(
                cmdCtxTtl.ExpiresAt.Value > ctxTarget.AddSeconds(5),
                $"Expected ExpiresAt ({cmdCtxTtl.ExpiresAt:O}) to be relative to ScheduledEnqueueTime ({ctxTarget:O}).");

            using var http = new HttpClient { BaseAddress = server.HttpAddress };
            PipelineOverviewDto? overview = await http.GetFromJsonAsync<PipelineOverviewDto>(
                "/api/v1/diagnostics/overview",
                JsonOptions,
                ct);
            Assert.IsNotNull(overview);
            Assert.AreEqual(0L, overview.PendingScheduledMessageCount);
            Assert.IsFalse(overview.Endpoints.Any(static e => string.Equals(e.QueueName, SchedulerQueueName, StringComparison.OrdinalIgnoreCase)));
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task ScheduledMessagesSurviveServiceHostRestart()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        ScheduledMessageHandle handle;
        var capture = new DeliveryCaptureState();

        // Phase 1: Start first server + client, schedule 4s in the future, verify DB row & redacted Management API, then stop both.
        await using (SchedulingTestServerHost server1 = await SchedulingTestServerHost.StartAsync(
            testDb.ConnectionString,
            static _ => { },
            mgmt => mgmt.EnablePayloadInspection = false,
            ct))
        {
            using IHost client1 = BuildClientHost(
                server1.GrpcAddress,
                "it-sched-restart-1",
                services => services.AddSingleton(capture),
                cfg => cfg.ReceiveEndpoint(RestartEndpoint, ep => ep.ConfigureConsumer<CaptureCommandConsumer>()));

            await client1.StartAsync(ct);
            try
            {
                IBus bus = client1.Services.GetRequiredService<IBus>();
                handle = await bus.ScheduleSendAsync(
                    RestartEndpoint,
                    TimeSpan.FromSeconds(4),
                    new SchedCommand("restart-secret-payload"),
                    cancellationToken: ct);

                long pendingRows = await CountScheduledRowsByStatusAsync(testDb.ConnectionString, ScheduledMessageStatus.Pending, ct);
                Assert.AreEqual(1L, pendingRows, "Expected pending row persisted in [sb].[ScheduledMessages].");

                using var http = new HttpClient { BaseAddress = server1.HttpAddress };
                ScheduledMessagesResponse? listing = await http.GetFromJsonAsync<ScheduledMessagesResponse>(
                    "/api/v1/scheduled",
                    JsonOptions,
                    ct);
                Assert.IsNotNull(listing);
                Assert.IsFalse(listing.PayloadInspectionEnabled);
                Assert.AreEqual(1, listing.Count);
                Assert.AreEqual(handle.TokenId, listing.Messages[0].TokenId);
                Assert.IsTrue(listing.Messages[0].PayloadRedacted);
                Assert.IsNull(listing.Messages[0].Payload);
            }
            finally
            {
                await client1.StopAsync(CancellationToken.None);
            }
        }

        // Phase 2: Start a completely fresh server + client against the same database and verify timer fires once.
        await using SchedulingTestServerHost server2 = await SchedulingTestServerHost.StartAsync(
            testDb.ConnectionString,
            static _ => { },
            static _ => { },
            ct);

        using IHost client2 = BuildClientHost(
            server2.GrpcAddress,
            "it-sched-restart-2",
            services => services.AddSingleton(capture),
            cfg => cfg.ReceiveEndpoint(RestartEndpoint, ep => ep.ConfigureConsumer<CaptureCommandConsumer>()));

        await client2.StartAsync(ct);
        try
        {
            await WaitUntilAsync(
                () => capture.Commands.ContainsKey("restart-secret-payload"),
                TimeSpan.FromSeconds(20),
                "Scheduled message delivery after ServiceBroker.Net.Service restart",
                ct);

            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
            Assert.AreEqual(1, capture.TotalCommandDeliveries, "Expected scheduled message to be delivered exactly once.");
        }
        finally
        {
            await client2.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task CancelScheduledMessagePreventsDeliveryAndHandlesIdempotentAndPostFireCancel()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using SchedulingTestServerHost writableServer = await SchedulingTestServerHost.StartAsync(
            testDb.ConnectionString,
            static _ => { },
            mgmt => mgmt.ReadOnlyMode = false,
            ct);
        await using SchedulingTestServerHost readOnlyServer = await SchedulingTestServerHost.StartAsync(
            testDb.ConnectionString,
            static _ => { },
            mgmt => mgmt.ReadOnlyMode = true,
            ct);

        var capture = new DeliveryCaptureState();
        using IHost clientHost = BuildClientHost(
            writableServer.GrpcAddress,
            "it-sched-cancel",
            services => services.AddSingleton(capture),
            cfg => cfg.ReceiveEndpoint(CancelEndpoint, ep => ep.ConfigureConsumer<CaptureCommandConsumer>()));

        await clientHost.StartAsync(ct);
        try
        {
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            using var writableHttp = new HttpClient { BaseAddress = writableServer.HttpAddress };
            using var readOnlyHttp = new HttpClient { BaseAddress = readOnlyServer.HttpAddress };

            // A: cancel via gRPC client
            ScheduledMessageHandle handleA = await bus.ScheduleSendAsync(
                CancelEndpoint,
                TimeSpan.FromSeconds(10),
                new SchedCommand("cancel-via-client"),
                cancellationToken: ct);

            ScheduledMessagesResponse? listBefore = await writableHttp.GetFromJsonAsync<ScheduledMessagesResponse>(
                "/api/v1/scheduled",
                JsonOptions,
                ct);
            Assert.IsNotNull(listBefore);
            Assert.IsTrue(listBefore.Messages.Any(m => m.TokenId == handleA.TokenId));

            Assert.IsTrue(await bus.CancelScheduledAsync(handleA.TokenId, ct));
            Assert.IsFalse(await bus.CancelScheduledAsync(handleA.TokenId, ct));

            // B: cancel via Management API (403 under ReadOnlyMode, 200 writable, 404 repeat)
            ScheduledMessageHandle handleB = await bus.ScheduleSendAsync(
                CancelEndpoint,
                TimeSpan.FromSeconds(10),
                new SchedCommand("cancel-via-http"),
                cancellationToken: ct);

            using HttpResponseMessage roResp = await readOnlyHttp.DeleteAsync(
                $"/api/v1/scheduled/{handleB.TokenId:D}",
                ct);
            Assert.AreEqual(HttpStatusCode.Forbidden, roResp.StatusCode);

            using HttpResponseMessage okResp = await writableHttp.DeleteAsync(
                $"/api/v1/scheduled/{handleB.TokenId:D}",
                ct);
            Assert.AreEqual(HttpStatusCode.OK, okResp.StatusCode);

            using HttpResponseMessage repeatResp = await writableHttp.DeleteAsync(
                $"/api/v1/scheduled/{handleB.TokenId:D}",
                ct);
            Assert.AreEqual(HttpStatusCode.NotFound, repeatResp.StatusCode);
            JsonElement repeatBody = await repeatResp.Content.ReadFromJsonAsync<JsonElement>(JsonOptions, ct);
            Assert.IsFalse(repeatBody.GetProperty("cancelled").GetBoolean());

            // C: let message fire, then confirm post-fire cancel returns false / 404
            ScheduledMessageHandle handleC = await bus.ScheduleSendAsync(
                CancelEndpoint,
                TimeSpan.FromSeconds(1),
                new SchedCommand("already-fired"),
                cancellationToken: ct);

            await WaitUntilAsync(
                () => capture.Commands.ContainsKey("already-fired"),
                TimeSpan.FromSeconds(15),
                "Short scheduled message delivery",
                ct);

            Assert.IsFalse(await bus.CancelScheduledAsync(handleC.TokenId, ct));
            using HttpResponseMessage postFireResp = await writableHttp.DeleteAsync(
                $"/api/v1/scheduled/{handleC.TokenId:D}",
                ct);
            Assert.AreEqual(HttpStatusCode.NotFound, postFireResp.StatusCode);

            // Confirm zero cancelled messages delivered and zero open scheduler dialogs.
            Assert.IsFalse(capture.Commands.ContainsKey("cancel-via-client"));
            Assert.IsFalse(capture.Commands.ContainsKey("cancel-via-http"));
            await AssertZeroOpenSchedulerDialogsAsync(testDb.ConnectionString, ct);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task ConcurrentCancelVsFireRaceExecutesExactlyOneOutcomeWithoutDeadlocks()
    {
        const int itemCount = 40;
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using SchedulingTestServerHost server = await SchedulingTestServerHost.StartAsync(
            testDb.ConnectionString,
            static _ => { },
            static _ => { },
            ct);

        var capture = new DeliveryCaptureState();
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-sched-race",
            services => services.AddSingleton(capture),
            cfg => cfg.ReceiveEndpoint(RaceEndpoint, ep => ep.ConfigureConsumer<CaptureCommandConsumer>()));

        await clientHost.StartAsync(ct);
        try
        {
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            var items = new (string Key, Guid TokenId)[itemCount];

            DateTimeOffset targetUtc = DateTimeOffset.UtcNow.AddSeconds(1.2);
            for (int i = 0; i < itemCount; i++)
            {
                string key = $"race-{i:D2}";
                ScheduledMessageHandle handle = await bus.ScheduleSendAsync(
                    RaceEndpoint,
                    targetUtc,
                    new SchedCommand(key),
                    cancellationToken: ct);
                items[i] = (key, handle.TokenId);
            }

            // Launch concurrent cancels right around the timer expiration boundary.
            TimeSpan waitUntilBoundary = targetUtc - DateTimeOffset.UtcNow - TimeSpan.FromMilliseconds(150);
            if (waitUntilBoundary > TimeSpan.Zero)
            {
                await Task.Delay(waitUntilBoundary, ct);
            }

            var cancelledByKey = new ConcurrentDictionary<string, bool>(StringComparer.Ordinal);
            Task[] cancelTasks = items.Select(async (item, index) =>
            {
                int staggerMs = (index % 8) * 35;
                if (staggerMs > 0)
                {
                    await Task.Delay(staggerMs, ct);
                }

                bool cancelled = await bus.CancelScheduledAsync(item.TokenId, ct);
                cancelledByKey[item.Key] = cancelled;
            }).ToArray();

            await Task.WhenAll(cancelTasks);

            // Wait generously for all non-cancelled timers to fire and deliver.
            int expectedDelivered = cancelledByKey.Values.Count(static c => !c);
            await WaitUntilAsync(
                () => capture.TotalCommandDeliveries >= expectedDelivered,
                TimeSpan.FromSeconds(20),
                $"Expected {expectedDelivered} race winners delivered",
                ct);

            await Task.Delay(TimeSpan.FromSeconds(1), ct);

            foreach ((string key, _) in items)
            {
                bool cancelled = cancelledByKey[key];
                int deliveredCount = capture.GetCommandDeliveryCount(key);
                bool xorValid = (deliveredCount == 1 && !cancelled) || (deliveredCount == 0 && cancelled);
                Assert.IsTrue(
                    xorValid,
                    $"Race invariant violated for '{key}': deliveredCount={deliveredCount}, cancelled={cancelled}.");
            }

            Assert.AreEqual(0L, await CountScheduledRowsByStatusAsync(testDb.ConnectionString, ScheduledMessageStatus.Pending, ct));
            await AssertZeroOpenSchedulerDialogsAsync(testDb.ConnectionString, ct);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task AtomicConsumeAndScheduleCommitsOnSuccessAndRollsBackOnThrow()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using SchedulingTestServerHost server = await SchedulingTestServerHost.StartAsync(
            testDb.ConnectionString,
            static _ => { },
            static _ => { },
            ct);

        var state = new AtomicConsumerState(testDb.ConnectionString);
        var capture = new DeliveryCaptureState();
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-sched-atomic",
            services =>
            {
                services.AddSingleton(state);
                services.AddSingleton(capture);
            },
            cfg =>
            {
                cfg.ReceiveEndpoint(AtomicTriggerEndpoint, ep =>
                {
                    ep.UseImmediateRetry(r => r.Interval(retryLimit: 2, interval: TimeSpan.FromMilliseconds(100)));
                    ep.ConfigureConsumer<AtomicScheduleTriggerConsumer>();
                });
                cfg.ReceiveEndpoint(AtomicFollowUpEndpoint, ep => ep.ConfigureConsumer<CaptureCommandConsumer>());
            });

        await clientHost.StartAsync(ct);
        try
        {
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            Guid correlationId = Guid.CreateVersion7();
            Guid triggerMessageId = Guid.CreateVersion7();

            ISendEndpoint triggerEndpoint = await bus.GetSendEndpointAsync(AtomicTriggerEndpoint, ct);
            await triggerEndpoint.SendAsync(
                new AtomicTrigger("trigger-1"),
                ctx =>
                {
                    ctx.MessageId = triggerMessageId;
                    ctx.CorrelationId = correlationId;
                },
                ct);

            await WaitUntilAsync(
                () => capture.Commands.ContainsKey("atomic-followup-ok"),
                TimeSpan.FromSeconds(20),
                "Atomic follow-up delivery after retry succeeded",
                ct);

            Assert.AreEqual(2, state.Attempts, "Expected attempt 1 to fail and attempt 2 to succeed.");
            Assert.AreEqual(0L, state.ScheduledRowsVisibleOnAttempt2Start, "Attempt 1 rollback must discard its buffered schedule.");
            Assert.IsFalse(capture.Commands.ContainsKey("atomic-followup-rolled-back"));

            CapturedDelivery followUp = capture.Commands["atomic-followup-ok"];
            Assert.AreEqual(correlationId, followUp.CorrelationId);
            Assert.AreEqual(triggerMessageId, followUp.CausationId);
            AssertHasValidScheduledHeader(followUp.Headers);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task SchemaV1ToV2UpgradeAndNewBrokerPurgeScheduledMessages()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        var options = new TopologyOptions { ProvisioningMode = ProvisioningMode.AutoCreate };
        options.Endpoints.Add(new EndpointTopologyDefinition("upgrade-orders"));
        TopologyModel model = TopologyModel.Build(options);

        // 1. Provision v1 subset manually (omitting ScheduledMessages, q_scheduler, scheduler contract & service).
        await using (var conn = new SqlConnection(testDb.ConnectionString))
        {
            await conn.OpenAsync(ct);
            IReadOnlyList<string> statements = TopologyScriptGenerator.GenerateProvisioningStatements(model);
            foreach (string statement in statements)
            {
                if (statement.Contains("ScheduledMessages", StringComparison.OrdinalIgnoreCase)
                    || statement.Contains("q_scheduler", StringComparison.OrdinalIgnoreCase)
                    || statement.Contains("/scheduler", StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                await using var cmd = new SqlCommand(statement, conn);
                await cmd.ExecuteNonQueryAsync(ct);
            }

            await using var seedV1 = new SqlCommand(
                """
                INSERT INTO [sb].[SchemaVersions] ([Version], [Description], [LibraryVersion], [ServiceBrokerGuid], [AppliedAtUtc])
                SELECT 1, N'Schema v1 baseline', N'1.0.0', d.service_broker_guid, SYSUTCDATETIME()
                FROM sys.databases AS d WHERE d.database_id = DB_ID();
                """,
                conn);
            await seedV1.ExecuteNonQueryAsync(ct);
        }

        // 2. Run AutoCreate to upgrade v1 -> current schema idempotently.
        SqlConnectionFactory factory = testDb.CreateConnectionFactory();
        var provisioner = new TopologyProvisioner(factory);
        TopologyProvisioningResult upgraded = await provisioner.ProvisionAsync(model, options, ct);
        Assert.AreEqual(TopologyModel.CurrentSchemaVersion, upgraded.SchemaVersion);
        Assert.IsFalse(upgraded.BrokerGuidChanged);

        // Verify v2 objects exist and seed a stale ScheduledMessages row.
        await using (var conn = new SqlConnection(testDb.ConnectionString))
        {
            await conn.OpenAsync(ct);
            await using var checkQueue = new SqlCommand(
                "SELECT COUNT(*) FROM sys.service_queues AS q INNER JOIN sys.schemas AS s ON s.schema_id = q.schema_id WHERE s.name = N'sb' AND q.name = N'q_scheduler';",
                conn);
            Assert.AreEqual(1, Convert.ToInt32(await checkQueue.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture));

            await using var seedSched = new SqlCommand(
                """
                INSERT INTO [sb].[ScheduledMessages]
                    ([TokenId], [ConversationHandle], [OperationKind], [TargetEndpoint], [PartitionKey],
                     [MessageTypesJson], [EnvelopeJsonUtf8], [ScheduledEnqueueTimeUtc], [Status], [CreatedAtUtc])
                VALUES
                    (NEWID(), NEWID(), 0, N'upgrade-orders', NULL, NULL, 0x7B7D, DATEADD(MINUTE, 5, SYSUTCDATETIME()), 0, SYSUTCDATETIME());
                """,
                conn);
            await seedSched.ExecuteNonQueryAsync(ct);
        }

        // 3. Simulate NEW_BROKER and re-run AutoCreate -> verifies BrokerGuidChanged == true & purge.
        await ExecuteMasterAsync(
            testDb,
            $"ALTER DATABASE {SqlIdentifierValidator.EscapeBracketIdentifier(testDb.DatabaseName)} SET NEW_BROKER WITH ROLLBACK IMMEDIATE;",
            ct);

        TopologyProvisioningResult postNewBroker = await provisioner.ProvisionAsync(model, options, ct);
        Assert.IsTrue(postNewBroker.BrokerGuidChanged);
        Assert.AreEqual(0L, await CountScheduledRowsByStatusAsync(testDb.ConnectionString, ScheduledMessageStatus.Pending, ct));
    }

    [TestMethod]
    public async Task LeastPrivilegeZeroDdlRoleExecutesSchedulingAndManagementInspection()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        const string roleName = "sb_service_runtime";
        string loginName = $"sb_lp_{Guid.NewGuid():N}"[..24];
        const string loginPassword = "Lp!Sched#2026_Test";
        string escapedLogin = SqlIdentifierValidator.EscapeBracketIdentifier(loginName);

        var topoOptions = new TopologyOptions { ProvisioningMode = ProvisioningMode.AutoCreate };
        topoOptions.Endpoints.Add(new EndpointTopologyDefinition(LeastPrivEndpoint));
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

                string provisioningScript = TopologyScriptGenerator.GenerateProvisioningScript(model, grantRoleName: roleName);
                await ExecuteBatchedScriptAsync(testDb.ConnectionString, provisioningScript, ct);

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

            await using SchedulingTestServerHost lpServer = await SchedulingTestServerHost.StartAsync(
                lpConnBuilder.ConnectionString,
                opt =>
                {
                    opt.ProvisioningMode = ProvisioningMode.ValidateOnly;
                    opt.Endpoints.Add(new EndpointTopologyDefinition(LeastPrivEndpoint));
                },
                static _ => { },
                ct);

            var capture = new DeliveryCaptureState();
            using IHost clientHost = BuildClientHost(
                lpServer.GrpcAddress,
                "it-sched-lp",
                services => services.AddSingleton(capture),
                cfg => cfg.ReceiveEndpoint(LeastPrivEndpoint, ep => ep.ConfigureConsumer<CaptureCommandConsumer>()));

            await clientHost.StartAsync(ct);
            try
            {
                IBus bus = clientHost.Services.GetRequiredService<IBus>();
                using var http = new HttpClient { BaseAddress = lpServer.HttpAddress };

                ScheduledMessageHandle toCancel = await bus.ScheduleSendAsync(
                    LeastPrivEndpoint,
                    TimeSpan.FromSeconds(30),
                    new SchedCommand("lp-cancel"),
                    cancellationToken: ct);

                ScheduledMessagesResponse? listing = await http.GetFromJsonAsync<ScheduledMessagesResponse>(
                    "/api/v1/scheduled",
                    JsonOptions,
                    ct);
                Assert.IsNotNull(listing);
                Assert.AreEqual(1, listing.Count);
                Assert.AreEqual(toCancel.TokenId, listing.Messages[0].TokenId);

                Assert.IsTrue(await bus.CancelScheduledAsync(toCancel.TokenId, ct));

                _ = await bus.ScheduleSendAsync(
                    LeastPrivEndpoint,
                    TimeSpan.FromSeconds(1),
                    new SchedCommand("lp-fire"),
                    cancellationToken: ct);

                await WaitUntilAsync(
                    () => capture.Commands.ContainsKey("lp-fire"),
                    TimeSpan.FromSeconds(15),
                    "Least-privilege scheduled delivery",
                    ct);

                Assert.IsFalse(capture.Commands.ContainsKey("lp-cancel"));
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
    public async Task FiveHundredConcurrentTimersFireWithoutLeakedDialogsAndRespectAuditRetentionOption()
    {
        const int timerCount = 500;
        CancellationToken ct = TestContext.CancellationToken;

        // Run A: Default DeleteCompletedScheduledMessages = true -> 500 delivered, 0 table rows, 0 leaked dialogs.
        await using (IsolatedTestDatabase deleteDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct))
        {
            await using SchedulingTestServerHost server = await SchedulingTestServerHost.StartAsync(
                deleteDb.ConnectionString,
                opt => opt.DeleteCompletedScheduledMessages = true,
                static _ => { },
                ct);

            var capture = new DeliveryCaptureState();
            using IHost clientHost = BuildClientHost(
                server.GrpcAddress,
                "it-sched-scale",
                services => services.AddSingleton(capture),
                cfg => cfg.ReceiveEndpoint(ScaleEndpoint, ep => ep.ConfigureConsumer<CaptureCommandConsumer>()));

            await clientHost.StartAsync(ct);
            try
            {
                IBus bus = clientHost.Services.GetRequiredService<IBus>();
                using var throttle = new SemaphoreSlim(32, 32);
                Task[] scheduleTasks = Enumerable.Range(0, timerCount)
                    .Select(async i =>
                    {
                        await throttle.WaitAsync(ct);
                        try
                        {
                            TimeSpan delay = TimeSpan.FromSeconds(1 + (i % 2));
                            await bus.ScheduleSendAsync(
                                ScaleEndpoint,
                                delay,
                                new SchedCommand($"scale-{i:D4}"),
                                cancellationToken: ct);
                        }
                        finally
                        {
                            throttle.Release();
                        }
                    })
                    .ToArray();

                await Task.WhenAll(scheduleTasks);

                await WaitUntilAsync(
                    () => capture.Commands.Count == timerCount,
                    TimeSpan.FromSeconds(60),
                    $"All {timerCount} concurrent scheduled messages delivered",
                    ct);

                Assert.AreEqual(timerCount, capture.TotalCommandDeliveries);
                Assert.AreEqual(0L, await CountAllScheduledRowsAsync(deleteDb.ConnectionString, ct));
                await AssertZeroOpenSchedulerDialogsAsync(deleteDb.ConnectionString, ct);
            }
            finally
            {
                await clientHost.StopAsync(CancellationToken.None);
            }
        }

        // Run B: Opt-in DeleteCompletedScheduledMessages = false -> retains Dispatched (Status = 1) and Cancelled (Status = 2) rows.
        await using (IsolatedTestDatabase retainDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct))
        {
            await using SchedulingTestServerHost server = await SchedulingTestServerHost.StartAsync(
                retainDb.ConnectionString,
                opt => opt.DeleteCompletedScheduledMessages = false,
                static _ => { },
                ct);

            var capture = new DeliveryCaptureState();
            using IHost clientHost = BuildClientHost(
                server.GrpcAddress,
                "it-sched-retain",
                services => services.AddSingleton(capture),
                cfg => cfg.ReceiveEndpoint(RetentionEndpoint, ep => ep.ConfigureConsumer<CaptureCommandConsumer>()));

            await clientHost.StartAsync(ct);
            try
            {
                IBus bus = clientHost.Services.GetRequiredService<IBus>();
                ScheduledMessageHandle cancelled = await bus.ScheduleSendAsync(
                    RetentionEndpoint,
                    TimeSpan.FromSeconds(20),
                    new SchedCommand("retain-cancelled"),
                    cancellationToken: ct);
                _ = await bus.ScheduleSendAsync(
                    RetentionEndpoint,
                    TimeSpan.FromSeconds(1),
                    new SchedCommand("retain-fired-1"),
                    cancellationToken: ct);
                _ = await bus.ScheduleSendAsync(
                    RetentionEndpoint,
                    TimeSpan.FromSeconds(1),
                    new SchedCommand("retain-fired-2"),
                    cancellationToken: ct);

                Assert.IsTrue(await bus.CancelScheduledAsync(cancelled.TokenId, ct));

                await WaitUntilAsync(
                    () => capture.Commands.Count == 2,
                    TimeSpan.FromSeconds(20),
                    "2 retained scheduled messages delivered",
                    ct);

                await using var conn = new SqlConnection(retainDb.ConnectionString);
                await conn.OpenAsync(ct);
                await using var dispatchedCmd = new SqlCommand(
                    "SELECT COUNT(*) FROM [sb].[ScheduledMessages] WHERE [Status] = 1 AND [DispatchedAtUtc] IS NOT NULL;",
                    conn);
                Assert.AreEqual(2, Convert.ToInt32(await dispatchedCmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture));

                await using var cancelledCmd = new SqlCommand(
                    "SELECT COUNT(*) FROM [sb].[ScheduledMessages] WHERE [Status] = 2;",
                    conn);
                Assert.AreEqual(1, Convert.ToInt32(await cancelledCmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture));
            }
            finally
            {
                await clientHost.StopAsync(CancellationToken.None);
            }
        }
    }

    [TestMethod]
    public async Task TransactionalOutboxAndInboxScheduledMessagesCommitWithDbContextAndFireViaNativeTimer()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        // Pre-create EF Core schema (Orders, OutboxMessages, InboxStates) BEFORE AutoCreate provisions [sb].* tables,
        // because EF Core EnsureCreatedAsync skips table creation if any table already exists in the database.
        var schemaServices = new ServiceCollection();
        schemaServices.AddDbContext<OutboxTestDbContext>(o => o.UseSqlServer(testDb.ConnectionString));
        await using (ServiceProvider schemaProvider = schemaServices.BuildServiceProvider())
        {
            await using AsyncServiceScope scope = schemaProvider.CreateAsyncScope();
            var db = scope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            await db.Database.EnsureCreatedAsync(ct);
        }

        await using SchedulingTestServerHost server = await SchedulingTestServerHost.StartAsync(
            testDb.ConnectionString,
            static _ => { },
            static _ => { },
            ct);

        // Part 1: Verify cancelling a committed pending outbox row before delivery prevents it from ever reaching SQL Broker.
        var pausedServices = new ServiceCollection();
        pausedServices.AddLogging();
        pausedServices.AddDbContext<OutboxTestDbContext>(o => o.UseSqlServer(testDb.ConnectionString));
        pausedServices.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ServiceAddress = server.GrpcAddress);
            cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>(o =>
            {
                o.UseSqlServer();
                o.UseBusOutbox();
                o.DisableDeliveryService = true;
                o.DisableInboxCleanupService = true;
            });
        });

        await using (ServiceProvider pausedProvider = pausedServices.BuildServiceProvider())
        {
            Guid committedCancelToken;
            await using (AsyncServiceScope scope = pausedProvider.CreateAsyncScope())
            {
                var db = scope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
                var scheduler = scope.ServiceProvider.GetRequiredService<IMessageScheduler>();
                ScheduledMessageHandle handle = await scheduler.ScheduleSendAsync(
                    OutboxEndpoint,
                    TimeSpan.FromSeconds(2),
                    new SchedCommand("outbox-cancel-before-delivery"),
                    cancellationToken: ct);
                committedCancelToken = handle.TokenId;
                await db.SaveChangesAsync(ct);
            }

            await using (AsyncServiceScope cancelScope = pausedProvider.CreateAsyncScope())
            {
                var scheduler = cancelScope.ServiceProvider.GetRequiredService<IMessageScheduler>();
                Assert.IsTrue(await scheduler.CancelScheduledAsync(committedCancelToken, ct));
            }
        }

        Assert.AreEqual(0L, await CountAllScheduledRowsAsync(testDb.ConnectionString, ct));

        // Part 2: Full end-to-end live Outbox delivery + unsaved Stage-1 cancel + EF Core Consumer Inbox atomic scheduling.
        var capture = new DeliveryCaptureState();
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-sched-efcore",
            services =>
            {
                services.AddSingleton(capture);
                services.AddDbContext<OutboxTestDbContext>(o => o.UseSqlServer(testDb.ConnectionString));
            },
            cfg =>
            {
                cfg.AddEntityFrameworkOutbox<OutboxTestDbContext>(o =>
                {
                    o.UseSqlServer();
                    o.UseBusOutbox();
                    o.QueryDelay = TimeSpan.FromMilliseconds(200);
                    o.DisableInboxCleanupService = true;
                });
                cfg.ReceiveEndpoint(OutboxEndpoint, ep => ep.ConfigureConsumer<CaptureCommandConsumer>());
                cfg.ReceiveEndpoint(InboxTriggerEndpoint, ep =>
                {
                    ep.UseEntityFrameworkInbox<OutboxTestDbContext>();
                    ep.ConfigureConsumer<InboxScheduleTriggerConsumer>();
                });
                cfg.ReceiveEndpoint(InboxFollowUpEndpoint, ep => ep.ConfigureConsumer<CaptureCommandConsumer>());
            });

        await clientHost.StartAsync(ct);
        try
        {
            // Stage domain write + surviving scheduled message + cancelled unsaved scheduled message in one DbContext scope.
            await using (AsyncServiceScope scope = clientHost.Services.CreateAsyncScope())
            {
                var db = scope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
                var scheduler = scope.ServiceProvider.GetRequiredService<IMessageScheduler>();

                db.Orders.Add(new TestOrderEntity { OrderNumber = "OUTBOX-ORD-1" });
                _ = await scheduler.ScheduleSendAsync(
                    OutboxEndpoint,
                    TimeSpan.FromSeconds(2),
                    new SchedCommand("outbox-surviving"),
                    cancellationToken: ct);

                ScheduledMessageHandle unsavedCancel = await scheduler.ScheduleSendAsync(
                    OutboxEndpoint,
                    TimeSpan.FromSeconds(2),
                    new SchedCommand("outbox-unsaved-cancel"),
                    cancellationToken: ct);
                Assert.IsTrue(await scheduler.CancelScheduledAsync(unsavedCancel.TokenId, ct));

                await db.SaveChangesAsync(ct);
            }

            // Also send trigger message to the Inbox consumer (using singleton IBus to bypass BusOutbox).
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            ISendEndpoint inboxTrigger = await bus.GetSendEndpointAsync(InboxTriggerEndpoint, ct);
            await inboxTrigger.SendAsync(new InboxTrigger("INBOX-ORD-1"), ct);

            await WaitUntilAsync(
                () => capture.Commands.ContainsKey("outbox-surviving")
                    && capture.Commands.ContainsKey("inbox-followup"),
                TimeSpan.FromSeconds(25),
                "Outbox and Inbox scheduled messages delivered via native timer",
                ct);

            Assert.IsFalse(capture.Commands.ContainsKey("outbox-unsaved-cancel"));
            Assert.IsFalse(capture.Commands.ContainsKey("outbox-cancel-before-delivery"));

            await using AsyncServiceScope verifyScope = clientHost.Services.CreateAsyncScope();
            var verifyDb = verifyScope.ServiceProvider.GetRequiredService<OutboxTestDbContext>();
            Assert.AreEqual(2, await verifyDb.Orders.CountAsync(ct));
            Assert.AreEqual(1, await verifyDb.Set<InboxState>().CountAsync(ct));
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    private static IHost BuildClientHost(
        Uri grpcAddress,
        string applicationName,
        Action<IServiceCollection> configureServices,
        Action<IServiceBrokerClientConfigurator> configureClient)
    {
        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        configureServices(builder.Services);
        builder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = grpcAddress;
                opt.ApplicationName = applicationName;
                opt.ShutdownTimeout = TimeSpan.FromSeconds(3);
            });
            configureClient(cfg);
        });
        return builder.Build();
    }

    private static void AssertHasValidScheduledHeader(IReadOnlyDictionary<string, string> headers)
    {
        Assert.IsTrue(
            headers.TryGetValue(ServiceBrokerHeaders.ScheduledEnqueueTime, out string? rawValue),
            $"Expected '{ServiceBrokerHeaders.ScheduledEnqueueTime}' header on delivered scheduled message.");
        Assert.IsTrue(
            DateTimeOffset.TryParse(rawValue, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out _),
            $"Expected ISO-8601 UTC timestamp in '{ServiceBrokerHeaders.ScheduledEnqueueTime}', got '{rawValue}'.");
    }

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

    private static async Task<long> CountScheduledRowsByStatusAsync(
        string connectionString,
        ScheduledMessageStatus status,
        CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand(
            "SELECT COUNT_BIG(*) FROM [sb].[ScheduledMessages] WHERE [Status] = @status;",
            conn);
        cmd.Parameters.AddWithValue("@status", (byte)status);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task<long> CountAllScheduledRowsAsync(string connectionString, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand("SELECT COUNT_BIG(*) FROM [sb].[ScheduledMessages];", conn);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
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

    private sealed class SchedulingTestServerHost : IAsyncDisposable
    {
        private readonly WebApplication _app;

        private SchedulingTestServerHost(WebApplication app, Uri httpAddress, Uri grpcAddress)
        {
            _app = app;
            HttpAddress = httpAddress;
            GrpcAddress = grpcAddress;
        }

        public Uri HttpAddress { get; }
        public Uri GrpcAddress { get; }
        public IServiceProvider Services => _app.Services;

        public static async Task<SchedulingTestServerHost> StartAsync(
            string sqlConnectionString,
            Action<SqlServerTransportOptions> configureSql,
            Action<ManagementOptions> configureMgmt,
            CancellationToken ct,
            Action<IServiceCollection>? configureServices = null,
            Action<ILoggingBuilder>? configureLogging = null)
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.SetMinimumLevel(LogLevel.Warning);
            configureLogging?.Invoke(builder.Logging);

            builder.WebHost.ConfigureKestrel(kestrel =>
            {
                kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http1);
                kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
            });

            builder.Services.AddServiceBrokerService(
                opt =>
                {
                    opt.ConnectionString = sqlConnectionString;
                    opt.ProvisioningMode = ProvisioningMode.AutoCreate;
                    configureSql(opt);
                },
                configureMgmt);
            configureServices?.Invoke(builder.Services);
            builder.Services.AddHealthChecks().AddServiceBrokerHealthCheck();

            WebApplication app = builder.Build();
            app.MapServiceBrokerHealthChecks();
            app.MapServiceBrokerGrpc();
            app.MapServiceBrokerManagementApi();
            app.MapServiceBrokerWebUi();

            await app.StartAsync(ct).ConfigureAwait(false);

            IServer server = app.Services.GetRequiredService<IServer>();
            string[] addresses = server.Features.Get<IServerAddressesFeature>()!.Addresses.ToArray();
            return new SchedulingTestServerHost(app, new Uri(addresses[0]), new Uri(addresses[1]));
        }

        public async ValueTask DisposeAsync()
        {
            await _app.StopAsync(CancellationToken.None).ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
        }
    }

    [MessageType("urn:message:it-sched:command:v1")]
    private sealed record SchedCommand(string Key);

    [MessageType("urn:message:it-sched:event:v1")]
    private sealed record SchedEvent(string Key);

    [MessageType("urn:message:it-sched:atomic-trigger:v1")]
    private sealed record AtomicTrigger(string Id);

    [MessageType("urn:message:it-sched:inbox-trigger:v1")]
    private sealed record InboxTrigger(string OrderNumber);

    private sealed record CapturedDelivery(
        string Key,
        IReadOnlyDictionary<string, string> Headers,
        Guid? CorrelationId,
        Guid? CausationId,
        DateTimeOffset? ExpiresAt);

    private sealed class DeliveryCaptureState
    {
        private readonly ConcurrentDictionary<string, int> _commandCounts = new(StringComparer.Ordinal);
        private int _totalCommands;

        public ConcurrentDictionary<string, CapturedDelivery> Commands { get; } = new(StringComparer.Ordinal);
        public ConcurrentDictionary<string, CapturedDelivery> EventsA { get; } = new(StringComparer.Ordinal);
        public ConcurrentDictionary<string, CapturedDelivery> EventsB { get; } = new(StringComparer.Ordinal);
        public int TotalCommandDeliveries => Volatile.Read(ref _totalCommands);

        public void RecordCommand(string key, ConsumeContext context)
        {
            Commands[key] = new CapturedDelivery(key, context.Headers, context.CorrelationId, context.CausationId, context.ExpiresAt);
            _commandCounts.AddOrUpdate(key, 1, static (_, c) => c + 1);
            Interlocked.Increment(ref _totalCommands);
        }

        public int GetCommandDeliveryCount(string key) =>
            _commandCounts.GetValueOrDefault(key);
    }

    private sealed class CaptureCommandConsumer(DeliveryCaptureState state) : IConsumer<SchedCommand>
    {
        public Task ConsumeAsync(ConsumeContext<SchedCommand> context, CancellationToken cancellationToken = default)
        {
            state.RecordCommand(context.Message.Key, context);
            return Task.CompletedTask;
        }
    }

    private sealed class CaptureEventConsumerA(DeliveryCaptureState state) : IConsumer<SchedEvent>
    {
        public Task ConsumeAsync(ConsumeContext<SchedEvent> context, CancellationToken cancellationToken = default)
        {
            state.EventsA[context.Message.Key] = new CapturedDelivery(
                context.Message.Key,
                context.Headers,
                context.CorrelationId,
                context.CausationId,
                context.ExpiresAt);
            return Task.CompletedTask;
        }
    }

    private sealed class CaptureEventConsumerB(DeliveryCaptureState state) : IConsumer<SchedEvent>
    {
        public Task ConsumeAsync(ConsumeContext<SchedEvent> context, CancellationToken cancellationToken = default)
        {
            state.EventsB[context.Message.Key] = new CapturedDelivery(
                context.Message.Key,
                context.Headers,
                context.CorrelationId,
                context.CausationId,
                context.ExpiresAt);
            return Task.CompletedTask;
        }
    }

    private sealed class AtomicConsumerState(string connectionString)
    {
        private int _attempts;
        public string ConnectionString { get; } = connectionString;
        public int Attempts => Volatile.Read(ref _attempts);
        public long ScheduledRowsVisibleOnAttempt2Start { get; set; } = -1;
        public int NextAttempt() => Interlocked.Increment(ref _attempts);
    }

    private sealed class AtomicScheduleTriggerConsumer(AtomicConsumerState state) : IConsumer<AtomicTrigger>
    {
        public async Task ConsumeAsync(ConsumeContext<AtomicTrigger> context, CancellationToken cancellationToken = default)
        {
            int attempt = state.NextAttempt();
            if (attempt == 1)
            {
                await context.ScheduleSendAsync(
                    AtomicFollowUpEndpoint,
                    TimeSpan.FromSeconds(2),
                    new SchedCommand("atomic-followup-rolled-back"),
                    cancellationToken: cancellationToken);
                throw new InvalidOperationException("Simulated attempt 1 failure for atomic rollback test.");
            }

            state.ScheduledRowsVisibleOnAttempt2Start = await CountAllScheduledRowsAsync(
                state.ConnectionString,
                cancellationToken);

            await context.ScheduleSendAsync(
                AtomicFollowUpEndpoint,
                TimeSpan.FromSeconds(2),
                new SchedCommand("atomic-followup-ok"),
                cancellationToken: cancellationToken);
        }
    }

    [TestMethod]
    public async Task ScheduledMessage_SecondConnectionFailsMoreThanFiveTimes_KeepsSchedulerQueueEnabledAndDeliversExactlyOnce()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        var eventCapture = new EventIdCapturingLoggerProvider();
        FaultInjectingBrokerTransactionFactory? faultFactory = null;

        await using SchedulingTestServerHost server = await SchedulingTestServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.SqlReconnectMinDelay = TimeSpan.FromSeconds(1);
                opt.SqlReconnectMaxDelay = TimeSpan.FromSeconds(1);
            },
            static _ => { },
            ct,
            configureServices: services =>
            {
                ServiceDescriptor existing = services.Single(static d => d.ServiceType == typeof(IBrokerTransactionFactory));
                services.Remove(existing);
                services.AddSingleton<IBrokerTransactionFactory>(sp =>
                {
                    var inner = (IBrokerTransactionFactory)ActivatorUtilities.CreateInstance(sp, existing.ImplementationType!);
                    faultFactory = new FaultInjectingBrokerTransactionFactory(inner);
                    return faultFactory;
                });
            },
            configureLogging: logging => logging.AddProvider(eventCapture));

        var capture = new DeliveryCaptureState();
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-sched-det-retry",
            services => services.AddSingleton(capture),
            cfg => cfg.ReceiveEndpoint(OrdersEndpoint, ep => ep.ConfigureConsumer<CaptureCommandConsumer>()));

        await clientHost.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);

            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            ScheduledMessageHandle handle = await bus.ScheduleSendAsync(
                OrdersEndpoint,
                TimeSpan.FromSeconds(2),
                new SchedCommand("cmd-det-retry"),
                cancellationToken: ct);
            Assert.AreNotEqual(Guid.Empty, handle.TokenId);

            Assert.IsNotNull(faultFactory);
            faultFactory.SetRemainingAutonomousFailures(7);

            await WaitUntilAsync(
                () => capture.GetCommandDeliveryCount("cmd-det-retry") == 1,
                TimeSpan.FromSeconds(30),
                "Scheduled message delivered after 7 consecutive autonomous transaction failures",
                ct);

            await Task.Delay(TimeSpan.FromSeconds(1), ct);

            Assert.IsTrue(await IsQueueReceiveEnabledAsync(testDb.ConnectionString, SchedulerQueueName, ct), "q_scheduler must remain enabled.");
            Assert.AreEqual(7, faultFactory.InjectedFailureCount);
            Assert.IsGreaterThanOrEqualTo(7, eventCapture.CountEventId(ServiceBrokerLogEventIds.ScheduledMessageDispatchDeferred));
            Assert.AreEqual(1, capture.GetCommandDeliveryCount("cmd-det-retry"));
            Assert.AreEqual(0L, await CountAllScheduledRowsAsync(testDb.ConnectionString, ct));
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task ScheduledAndRecurring_UnderRepeatedSecondConnectionFailures_PreserveCancellationAndDeliverRecurringOnce()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        var eventCapture = new EventIdCapturingLoggerProvider();
        FaultInjectingDialogPool? faultPool = null;

        await using SchedulingTestServerHost server = await SchedulingTestServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.SqlReconnectMinDelay = TimeSpan.FromSeconds(1);
                opt.SqlReconnectMaxDelay = TimeSpan.FromSeconds(1);
                opt.RecurringMisfireGracePeriod = TimeSpan.FromMinutes(2);
                opt.Endpoints.Add(new EndpointTopologyDefinition(OrdersEndpoint));
            },
            static _ => { },
            ct,
            configureServices: services =>
            {
                ServiceDescriptor existing = services.Single(static d => d.ServiceType == typeof(IDialogPool));
                services.Remove(existing);
                services.AddSingleton<IDialogPool>(sp =>
                {
                    var inner = sp.GetRequiredService<DialogPoolManager>();
                    faultPool = new FaultInjectingDialogPool(inner);
                    return faultPool;
                });
            },
            configureLogging: logging => logging.AddProvider(eventCapture));

        var capture = new DeliveryCaptureState();
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-sched-rec-retry",
            services => services.AddSingleton(capture),
            cfg => cfg.ReceiveEndpoint(OrdersEndpoint, ep => ep.ConfigureConsumer<CaptureCommandConsumer>()));

        await clientHost.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);

            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            var recurringService = server.Services.GetRequiredService<IRecurringScheduleService>();
            var serializer = server.Services.GetRequiredService<IMessageSerializer>();

            ScheduledMessageHandle cancelledHandle = await bus.ScheduleSendAsync(
                OrdersEndpoint,
                TimeSpan.FromSeconds(2),
                new SchedCommand("cmd-cancel-during-retry"),
                cancellationToken: ct);

            byte[] recurringEnvelope = serializer.SerializeEnvelope(new MessageEnvelope
            {
                EnvelopeVersion = MessageEnvelope.CurrentVersion,
                MessageId = Guid.CreateVersion7(),
                MessageType = "urn:message:it-sched:command:v1",
                MessageTypes = ["urn:message:it-sched:command:v1"],
                SentAt = DateTimeOffset.UtcNow,
                SourceService = "//servicebroker.net/services/it-sched-rec-retry",
                ContentType = serializer.ContentType,
                Payload = serializer.SerializePayload(new SchedCommand("cmd-recurring-after-retry"), typeof(SchedCommand)),
            }).ToArray();

            await recurringService.UpsertAsync(
                new UpsertRecurringScheduleCommand(
                    "it-sched-rec-retry-job",
                    "*/2 * * * * *",
                    "UTC",
                    RecurringMisfirePolicy.SkipMissed,
                    ScheduledMessageOperationKind.Send,
                    OrdersEndpoint,
                    null,
                    [],
                    recurringEnvelope),
                ct);

            Assert.IsNotNull(faultPool);
            faultPool.SetRemainingAcquireFailures(6);

            await WaitUntilAsync(
                () => eventCapture.CountEventId(ServiceBrokerLogEventIds.ScheduledMessageDispatchDeferred) >= 2,
                TimeSpan.FromSeconds(20),
                "At least 2 deferred timer dispatch events before cancelling one-time message",
                ct);

            Assert.IsTrue(await bus.CancelScheduledAsync(cancelledHandle.TokenId, ct));

            await WaitUntilAsync(
                () => capture.GetCommandDeliveryCount("cmd-recurring-after-retry") >= 1,
                TimeSpan.FromSeconds(30),
                "Recurring schedule delivered after 6 consecutive DialogPool failures",
                ct);

            await Task.Delay(TimeSpan.FromSeconds(1), ct);

            Assert.IsTrue(await IsQueueReceiveEnabledAsync(testDb.ConnectionString, SchedulerQueueName, ct), "q_scheduler must remain enabled.");
            Assert.AreEqual(6, faultPool.InjectedFailureCount);
            Assert.AreEqual(0, capture.GetCommandDeliveryCount("cmd-cancel-during-retry"), "Cancelled message must stay cancelled after transient retries.");
            Assert.IsGreaterThanOrEqualTo(1, capture.GetCommandDeliveryCount("cmd-recurring-after-retry"));

            Assert.IsTrue(await recurringService.DeleteAsync("it-sched-rec-retry-job", ct));
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task ScheduledMessage_UnderProlongedRealConnectionPoolShortage_KeepsSchedulerQueueEnabledAndDeliversExactlyOnce()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        var constrainedBuilder = new SqlConnectionStringBuilder(testDb.ConnectionString)
        {
            MaxPoolSize = 25,
            ConnectTimeout = 2,
            Pooling = true,
        };
        string constrainedConnectionString = constrainedBuilder.ConnectionString;
        var eventCapture = new EventIdCapturingLoggerProvider();

        await using SchedulingTestServerHost server = await SchedulingTestServerHost.StartAsync(
            constrainedConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.MaxTotalSqlReceiveWorkers = 4;
                opt.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(500);
                opt.SqlReconnectMaxDelay = TimeSpan.FromSeconds(2);
            },
            static _ => { },
            ct,
            configureLogging: logging => logging.AddProvider(eventCapture));

        var capture = new DeliveryCaptureState();
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-sched-pool-shortage",
            services => services.AddSingleton(capture),
            cfg => cfg.ReceiveEndpoint(OrdersEndpoint, ep => ep.ConfigureConsumer<CaptureCommandConsumer>()));

        await clientHost.StartAsync(ct);
        try
        {
            // Let OrdersEndpoint register without sending to it so its DialogPool slot remains cold.
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);

            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            await bus.ScheduleSendAsync(
                OrdersEndpoint,
                TimeSpan.FromSeconds(3),
                new SchedCommand("cmd-real-pool"),
                cancellationToken: ct);

            using var shortageCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            shortageCts.CancelAfter(TimeSpan.FromSeconds(45));
            var heldConnections = new ConcurrentBag<SqlConnection>();
            var competitors = new List<Task>(6);

            try
            {
                // Fill the exact same ADO.NET pool immediately so dispatch cannot acquire a 2nd connection.
                while (!shortageCts.IsCancellationRequested)
                {
                    var conn = new SqlConnection(constrainedConnectionString);
                    try
                    {
                        await conn.OpenAsync(shortageCts.Token);
                        heldConnections.Add(conn);
                    }
                    catch (InvalidOperationException)
                    {
                        await conn.DisposeAsync();
                        break;
                    }
                    catch (OperationCanceledException)
                    {
                        await conn.DisposeAsync();
                        break;
                    }
                }

                for (int i = 0; i < 6; i++)
                {
                    competitors.Add(Task.Run(async () =>
                    {
                        while (!shortageCts.IsCancellationRequested)
                        {
                            var conn = new SqlConnection(constrainedConnectionString);
                            try
                            {
                                await conn.OpenAsync(shortageCts.Token);
                                await Task.Delay(TimeSpan.FromMilliseconds(250), shortageCts.Token);
                            }
                            catch (Exception ex) when (ex is InvalidOperationException or SqlException or OperationCanceledException)
                            {
                            }
                            finally
                            {
                                await conn.DisposeAsync();
                            }
                        }
                    }, CancellationToken.None));
                }

                var shortageTimer = Stopwatch.StartNew();
                while (shortageTimer.Elapsed < TimeSpan.FromSeconds(45) && !ct.IsCancellationRequested)
                {
                    if (eventCapture.CountEventId(ServiceBrokerLogEventIds.ScheduledMessageDispatchDeferred) >= 6)
                    {
                        break;
                    }

                    await Task.Delay(TimeSpan.FromMilliseconds(100), ct);
                }
            }
            finally
            {
                shortageCts.Cancel();
                await Task.WhenAll(competitors);
                while (heldConnections.TryTake(out SqlConnection? conn))
                {
                    await conn.DisposeAsync();
                }
            }

            int deferredCount = eventCapture.CountEventId(ServiceBrokerLogEventIds.ScheduledMessageDispatchDeferred);
            await WaitUntilAsync(
                () => capture.GetCommandDeliveryCount("cmd-real-pool") == 1,
                TimeSpan.FromSeconds(20),
                "Scheduled command delivered once after real connection pool shortage ended",
                ct);

            await Task.Delay(TimeSpan.FromSeconds(1), ct);

            // Inspect queue state via a separate connection pool so pool recovery doesn't mask it.
            bool queueEnabled = await IsQueueReceiveEnabledAsync(testDb.ConnectionString, SchedulerQueueName, ct);
            Assert.IsTrue(queueEnabled, $"q_scheduler must remain enabled after prolonged pool shortage (deferred={deferredCount}).");
            Assert.IsGreaterThanOrEqualTo(6, deferredCount, "Expected at least 6 real pool-exhaustion deferrals (EventId 2019).");
            Assert.AreEqual(1, capture.GetCommandDeliveryCount("cmd-real-pool"));
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    private static async Task<bool> IsQueueReceiveEnabledAsync(string connectionString, string queueName, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand(
            "SELECT is_receive_enabled FROM sys.service_queues WHERE name = @queueName;",
            conn);
        cmd.Parameters.AddWithValue("@queueName", queueName);
        object? result = await cmd.ExecuteScalarAsync(ct);
        return result is bool enabled && enabled;
    }

    private sealed class EventIdCapturingLoggerProvider : ILoggerProvider
    {
        private readonly ConcurrentDictionary<int, int> _counts = new();

        public int CountEventId(int eventId) => _counts.GetValueOrDefault(eventId);

        public ILogger CreateLogger(string categoryName) => new CapturingLogger(_counts);

        public void Dispose()
        {
        }

        private sealed class CapturingLogger(ConcurrentDictionary<int, int> counts) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter)
            {
                if (eventId.Id != 0)
                {
                    counts.AddOrUpdate(eventId.Id, 1, static (_, c) => c + 1);
                }
            }
        }
    }

    private sealed class FaultInjectingBrokerTransactionFactory(IBrokerTransactionFactory inner) : IBrokerTransactionFactory
    {
        private int _remainingAutonomousFailures;
        private int _injectedFailureCount;

        public int InjectedFailureCount => Volatile.Read(ref _injectedFailureCount);

        public void SetRemainingAutonomousFailures(int count) =>
            Volatile.Write(ref _remainingAutonomousFailures, count);

        public ValueTask<IBrokerConnectionSession> OpenSessionAsync(bool ensureXactAbortOff = false, CancellationToken cancellationToken = default) =>
            inner.OpenSessionAsync(ensureXactAbortOff, cancellationToken);

        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
            inner.BeginTransactionAsync(cancellationToken);

        public ValueTask<IBrokerTransactionContext> BeginAutonomousTransactionAsync(CancellationToken cancellationToken = default) =>
            inner.BeginAutonomousTransactionAsync(cancellationToken);

        public Task ExecuteAutonomousAsync(Func<IBrokerTransactionContext, CancellationToken, Task> action, CancellationToken cancellationToken = default)
        {
            ThrowIfInjecting();
            return inner.ExecuteAutonomousAsync(action, cancellationToken);
        }

        public Task<TResult> ExecuteAutonomousAsync<TResult>(Func<IBrokerTransactionContext, CancellationToken, Task<TResult>> action, CancellationToken cancellationToken = default)
        {
            ThrowIfInjecting();
            return inner.ExecuteAutonomousAsync(action, cancellationToken);
        }

        private void ThrowIfInjecting()
        {
            int remaining = Interlocked.Decrement(ref _remainingAutonomousFailures);
            if (remaining >= 0)
            {
                Interlocked.Increment(ref _injectedFailureCount);
                throw new InvalidOperationException("Timeout expired. The timeout period elapsed prior to obtaining a connection from the pool.");
            }

            Interlocked.CompareExchange(ref _remainingAutonomousFailures, 0, remaining);
        }
    }

    private sealed class FaultInjectingDialogPool(IDialogPool inner) : IDialogPool
    {
        private int _remainingAcquireFailures;
        private int _injectedFailureCount;

        public int InjectedFailureCount => Volatile.Read(ref _injectedFailureCount);

        public long RotationCount => inner.RotationCount;
        public long NewBrokerRecoveryCount => inner.NewBrokerRecoveryCount;

        public void SetRemainingAcquireFailures(int count) =>
            Volatile.Write(ref _remainingAcquireFailures, count);

        public Task CaptureServiceBrokerGuidAsync(CancellationToken cancellationToken = default) =>
            inner.CaptureServiceBrokerGuidAsync(cancellationToken);

        public int SelectSlot(string? partitionKey, string? targetServiceOrEndpoint = null) =>
            inner.SelectSlot(partitionKey, targetServiceOrEndpoint);

        public Task<CachedDialogSlot> AcquireSlotAsync(ITopologyModel model, string targetServiceUri, int slotIndex, string? contractUri = null, CancellationToken cancellationToken = default) =>
            inner.AcquireSlotAsync(model, targetServiceUri, slotIndex, contractUri, cancellationToken);

        public Task<CachedDialogSlot> AcquireSlotForTransactionAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, string? contractUri = null, CancellationToken cancellationToken = default)
        {
            ThrowIfInjecting();
            return inner.AcquireSlotForTransactionAsync(model, transaction, targetServiceUri, slotIndex, contractUri, cancellationToken);
        }

        public Task<CachedDialogSlot> RecoverBrokenSlotAsync(ITopologyModel model, string targetServiceUri, int slotIndex, Guid failedHandle, string? contractUri = null, CancellationToken cancellationToken = default) =>
            inner.RecoverBrokenSlotAsync(model, targetServiceUri, slotIndex, failedHandle, contractUri, cancellationToken);

        public Task<CachedDialogSlot> RecoverBrokenSlotForTransactionAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, Guid failedHandle, string? contractUri = null, CancellationToken cancellationToken = default) =>
            inner.RecoverBrokenSlotForTransactionAsync(model, transaction, targetServiceUri, slotIndex, failedHandle, contractUri, cancellationToken);

        public Task SendWithRecoveryAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, string messageTypeUri, ReadOnlyMemory<byte> messageBody, string? contractUri = null, CancellationToken cancellationToken = default)
        {
            ThrowIfInjecting();
            return inner.SendWithRecoveryAsync(model, transaction, targetServiceUri, slotIndex, messageTypeUri, messageBody, contractUri, cancellationToken);
        }

        private void ThrowIfInjecting()
        {
            int remaining = Interlocked.Decrement(ref _remainingAcquireFailures);
            if (remaining >= 0)
            {
                Interlocked.Increment(ref _injectedFailureCount);
                throw new InvalidOperationException("Timeout expired. The timeout period elapsed prior to obtaining a connection from the pool.");
            }

            Interlocked.CompareExchange(ref _remainingAcquireFailures, 0, remaining);
        }

        public Task InvalidateHandleAsync(string schemaName, Guid conversationHandle, IBrokerTransactionContext? transaction = null, CancellationToken cancellationToken = default) =>
            inner.InvalidateHandleAsync(schemaName, conversationHandle, transaction, cancellationToken);

        public Task<int> RetireTargetServiceAsync(string schemaName, string targetServiceUri, CancellationToken cancellationToken = default) =>
            inner.RetireTargetServiceAsync(schemaName, targetServiceUri, cancellationToken);
    }

    private sealed class InboxScheduleTriggerConsumer(OutboxTestDbContext dbContext) : IConsumer<InboxTrigger>
    {
        public async Task ConsumeAsync(ConsumeContext<InboxTrigger> context, CancellationToken cancellationToken = default)
        {
            dbContext.Orders.Add(new TestOrderEntity { OrderNumber = context.Message.OrderNumber });
            await context.ScheduleSendAsync(
                InboxFollowUpEndpoint,
                TimeSpan.FromSeconds(2),
                new SchedCommand("inbox-followup"),
                cancellationToken: cancellationToken);
        }
    }
}
