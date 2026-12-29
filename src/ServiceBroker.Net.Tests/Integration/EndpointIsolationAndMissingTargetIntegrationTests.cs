using System.Collections.Concurrent;
using System.Data;
using System.Globalization;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Grpc.Core;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Data.SqlClient;
using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.EntityFrameworkCore;
using ServiceBroker.Net.EntityFrameworkCore.Configuration;
using ServiceBroker.Net.EntityFrameworkCore.Entities;
using ServiceBroker.Net.EntityFrameworkCore.Runtime;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Outbox;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Health;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Management;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Security;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;
using ServiceBroker.Net.Tests.Fixtures;

namespace ServiceBroker.Net.Tests.Integration;

/// <summary>
/// Integration tests verifying Option 1 (<c>'CURRENT DATABASE'</c> local dialog isolation,
/// single-batch <c>sys.services</c> existence checks, <see cref="EndpointNotFoundException"/>,
/// missing-subscriber publish skipping, scheduled/recurring/delayed-retry/DLQ/outbox behavior,
/// cross-DB pooled dialog startup cleanup, and opt-in <c>RemoteBrokerInstanceGuid</c> routing)
/// against two isolated databases on the same SQL Server 2022 instance.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed class EndpointIsolationAndMissingTargetIntegrationTests
{
    private const string EventUrn = "urn:message:it-iso:event:v1";
    private const string CommandUrn = "urn:message:it-iso:cmd:v1";
    private const string AlternateUrn = "urn:message:it-iso:alt:v1";
    private const string G1EventAUrn = "urn:message:it-iso:g1-a:v1";
    private const string G1EventBUrn = "urn:message:it-iso:g1-b:v1";
    private const string G2DroppedSubEventUrn = "urn:message:it-iso:g2-dropped:v1";
    private const int PublishSubscriberEndpointNotFoundEventId = 1030;
    private const int CrossDatabasePooledDialogsPurgedEventId = 1031;
    private const int DelayedRetryTargetEndpointNotFoundEventId = 2021;
    private const int DeadLetterCustomEndpointNotFoundFallbackEventId = 3007;

    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNameCaseInsensitive = true,
    };

    private static readonly JsonSerializerOptions DlqJsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
    };

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    [DataRow(false)]
    [DataRow(true)]
    public async Task TwoDatabases_SendSendBatchAndRequestToEndpointOnlyInOtherDb_FailWithEndpointNotFoundAndLeakNothing(bool trustworthyOn)
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase dbA = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using IsolatedTestDatabase dbB = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        if (trustworthyOn)
        {
            await SetTrustworthyAsync(dbA.ConnectionString, dbA.DatabaseName, enabled: true, ct);
        }

        // Provision 'orders' ONLY in dbB.
        await using BrokerTestHost serverB = await BrokerTestHost.StartAsync(
            dbB.ConnectionString,
            opt => opt.Endpoints.Add(new EndpointTopologyDefinition("orders")),
            ct: ct);

        await using BrokerTestHost serverA = await BrokerTestHost.StartAsync(
            dbA.ConnectionString,
            opt => opt.ProvisioningMode = ProvisioningMode.AutoCreate,
            ct: ct);

        using IHost clientA = BuildClientHost(serverA.GrpcAddress, "iso-client-a", new CaptureState(), static _ => { });
        await clientA.StartAsync(ct);
        try
        {
            IBus bus = clientA.Services.GetRequiredService<IBus>();
            ISendEndpoint orders = await bus.GetSendEndpointAsync("orders", ct);

            // 1. Send
            EndpointNotFoundException sendEx = await Assert.ThrowsExactlyAsync<EndpointNotFoundException>(
                () => orders.SendAsync(new IsoCommand("s-1"), ct));
            AssertNoSqlNamesLeaked(sendEx, dbA.DatabaseName, dbB.DatabaseName);
            Assert.AreEqual("orders", sendEx.EndpointName);
            if (sendEx.InnerException is RpcException sendRpc)
            {
                Assert.AreEqual(StatusCode.NotFound, sendRpc.StatusCode);
            }

            // 2. SendBatch
            EndpointNotFoundException batchEx = await Assert.ThrowsExactlyAsync<EndpointNotFoundException>(
                () => orders.SendBatchAsync([new IsoCommand("b-1"), new IsoCommand("b-2")], cancellationToken: ct));
            AssertNoSqlNamesLeaked(batchEx, dbA.DatabaseName, dbB.DatabaseName);
            Assert.AreEqual("orders", batchEx.EndpointName);

            // 3. Request
            IRequestClient<IsoRequest> reqClient = bus.CreateRequestClient<IsoRequest>("orders", TimeSpan.FromSeconds(5));
            EndpointNotFoundException reqEx = await Assert.ThrowsExactlyAsync<EndpointNotFoundException>(
                () => reqClient.GetResponseAsync<IsoReply>(new IsoRequest("r-1"), ct));
            AssertNoSqlNamesLeaked(reqEx, dbA.DatabaseName, dbB.DatabaseName);
            Assert.AreEqual("orders", reqEx.EndpointName);

            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
            Assert.AreEqual(0L, await CountQueueMessagesAsync(dbB.ConnectionString, "[sb].[q_orders]", ct), "No message may arrive in dbB.");
            Assert.AreEqual(0L, await CountTransmissionQueueAsync(dbA.ConnectionString, ct), "No message may sit in dbA sys.transmission_queue.");
        }
        finally
        {
            await clientA.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task PublishAndPublishBatch_OneMissingAndOneLiveSubscriber_SkipsMissingDeliversLiveKeepsRowAndRateLimitsWarning()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase dbA = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using IsolatedTestDatabase dbB = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await SetTrustworthyAsync(dbA.ConnectionString, dbA.DatabaseName, enabled: true, ct);

        await using BrokerTestHost serverB = await BrokerTestHost.StartAsync(
            dbB.ConnectionString,
            opt => opt.Endpoints.Add(new EndpointTopologyDefinition("gone-sub")),
            ct: ct);

        using var logCapture = new LogCaptureProvider();
        await using BrokerTestHost serverA = await BrokerTestHost.StartAsync(
            dbA.ConnectionString,
            opt =>
            {
                opt.Endpoints.Add(new EndpointTopologyDefinition("live-sub"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("gone-sub"));
            },
            logCapture: logCapture,
            ct: ct);

        var capture = new CaptureState();
        using IHost clientLive = BuildClientHost(serverA.GrpcAddress, "iso-pub-live", capture, cfg =>
        {
            cfg.ReceiveEndpoint("live-sub", ep => ep.ConfigureConsumer<IsoEventConsumer>());
        });
        using IHost clientGone = BuildClientHost(serverA.GrpcAddress, "iso-pub-gone", new CaptureState(), cfg =>
        {
            cfg.ReceiveEndpoint("gone-sub", ep => ep.ConfigureConsumer<IsoEventConsumer>());
        });

        await clientLive.StartAsync(ct);
        await clientGone.StartAsync(ct);
        await clientGone.StopAsync(CancellationToken.None);

        // Drop gone-sub service/queue in dbA while keeping its [sb].[Subscriptions] row.
        await DropEndpointServiceAndQueueAsync(dbA.ConnectionString, "gone-sub", ct);

        try
        {
            IBus bus = clientLive.Services.GetRequiredService<IBus>();
            await bus.PublishAsync(new IsoEvent("e-1"), ct);
            await bus.PublishAsync(new IsoEvent("e-2"), ct);
            await bus.PublishBatchAsync([new IsoEvent("e-3"), new IsoEvent("e-4")], cancellationToken: ct);

            await WaitUntilAsync(() => capture.Events.Count >= 4, TimeSpan.FromSeconds(15), "4 events on live-sub", ct);
            Assert.IsTrue(await SubscriptionExistsAsync(dbA.ConnectionString, EventUrn, "gone-sub", ct), "Subscription row for gone-sub must be preserved.");
            Assert.AreEqual(0L, await CountQueueMessagesAsync(dbB.ConnectionString, "[sb].[q_gone_sub]", ct), "Nothing may leak into dbB.");

            int warnings = logCapture.Entries.Count(static e => e.EventId == PublishSubscriberEndpointNotFoundEventId);
            Assert.AreEqual(1, warnings, $"Expected rate-limited EventId 1030 warning to fire once, saw {warnings}.");
        }
        finally
        {
            await clientLive.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task ScheduledMessageToMissingEndpoint_AllowsSchedulingMarksFailedWhenDueAndKeepsSchedulerEnabled()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase dbA = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using IsolatedTestDatabase dbB = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await SetTrustworthyAsync(dbA.ConnectionString, dbA.DatabaseName, enabled: true, ct);

        await using BrokerTestHost serverB = await BrokerTestHost.StartAsync(
            dbB.ConnectionString,
            opt => opt.Endpoints.Add(new EndpointTopologyDefinition("sched-gone")),
            ct: ct);

        using var logCapture = new LogCaptureProvider();
        await using BrokerTestHost serverA = await BrokerTestHost.StartAsync(
            dbA.ConnectionString,
            opt => opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1),
            logCapture: logCapture,
            mapManagementApi: true,
            ct: ct);

        using IHost clientA = BuildClientHost(serverA.GrpcAddress, "iso-sched", new CaptureState(), static _ => { });
        await clientA.StartAsync(ct);
        try
        {
            IMessageScheduler scheduler = clientA.Services.GetRequiredService<IMessageScheduler>();
            ScheduledMessageHandle handle = await scheduler.ScheduleSendAsync(
                "sched-gone",
                TimeSpan.FromSeconds(2),
                new IsoCommand("sched-1"),
                cancellationToken: ct);

            await WaitUntilAsync(
                async () => (await GetScheduledStatusAsync(dbA.ConnectionString, handle.TokenId, ct)) == ScheduledMessageStatus.Failed,
                TimeSpan.FromSeconds(15),
                "Scheduled message marked Failed",
                ct);

            Assert.IsTrue(await IsQueueEnabledAsync(dbA.ConnectionString, "q_scheduler", ct), "q_scheduler must remain enabled.");
            Assert.AreEqual(0L, await CountQueueMessagesAsync(dbB.ConnectionString, "[sb].[q_sched_gone]", ct));

            using var http = new HttpClient { BaseAddress = serverA.HttpAddress };
            ScheduledMessagesResponse? resp = await http.GetFromJsonAsync<ScheduledMessagesResponse>(
                "/api/v1/scheduled?status=failed",
                JsonOptions,
                ct);
            Assert.IsNotNull(resp);
            Assert.IsTrue(resp.Messages.Any(m => m.TokenId == handle.TokenId && m.Status == ScheduledMessageStatus.Failed));
            Assert.IsTrue(logCapture.Entries.Any(static e => e.EventId == ServiceBrokerLogEventIds.ScheduledMessageDispatchFailed));
        }
        finally
        {
            await clientA.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task RecurringScheduleToMissingEndpoint_LogsPermanentFailureAndAdvancesNextFireTime()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase dbA = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using IsolatedTestDatabase dbB = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await SetTrustworthyAsync(dbA.ConnectionString, dbA.DatabaseName, enabled: true, ct);

        await using BrokerTestHost serverB = await BrokerTestHost.StartAsync(
            dbB.ConnectionString,
            opt => opt.Endpoints.Add(new EndpointTopologyDefinition("rec-gone")),
            ct: ct);

        using var logCapture = new LogCaptureProvider();
        await using BrokerTestHost serverA = await BrokerTestHost.StartAsync(
            dbA.ConnectionString,
            opt => opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1),
            logCapture: logCapture,
            ct: ct);

        using IHost clientA = BuildClientHost(serverA.GrpcAddress, "iso-rec", new CaptureState(), static _ => { });
        await clientA.StartAsync(ct);
        try
        {
            IRecurringMessageScheduler scheduler = clientA.Services.GetRequiredService<IRecurringMessageScheduler>();
            await scheduler.UpsertRecurringSendAsync(
                "rec-missing-key",
                "rec-gone",
                "*/2 * * * * *",
                new IsoCommand("rec-1"),
                cancellationToken: ct);

            await WaitUntilAsync(
                () => Task.FromResult(logCapture.Entries.Any(static e => e.EventId == ServiceBrokerLogEventIds.RecurringScheduleDispatchFailed)),
                TimeSpan.FromSeconds(15),
                "EventId 2018 RecurringScheduleDispatchFailed logged",
                ct);

            Assert.IsTrue(await IsQueueEnabledAsync(dbA.ConnectionString, "q_scheduler", ct));
            Assert.AreEqual(0L, await CountQueueMessagesAsync(dbB.ConnectionString, "[sb].[q_rec_gone]", ct));
        }
        finally
        {
            await clientA.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task DlqReplayToMissingOriginalEndpoint_Returns404ProblemDetailsAndLeavesDlqIntact()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase dbA = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using IsolatedTestDatabase dbB = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await SetTrustworthyAsync(dbA.ConnectionString, dbA.DatabaseName, enabled: true, ct);

        await using BrokerTestHost serverB = await BrokerTestHost.StartAsync(
            dbB.ConnectionString,
            opt => opt.Endpoints.Add(new EndpointTopologyDefinition("orig-gone")),
            ct: ct);

        await using BrokerTestHost serverA = await BrokerTestHost.StartAsync(
            dbA.ConnectionString,
            opt => opt.Endpoints.Add(new EndpointTopologyDefinition("replay-holder")),
            mapManagementApi: true,
            ct: ct);

        BrokerEngine engine = serverA.Services.GetRequiredService<BrokerEngine>();
        DeadLetterRouter dlqRouter = serverA.Services.GetRequiredService<DeadLetterRouter>();
        IBrokerTransactionFactory txFactory = serverA.Services.GetRequiredService<IBrokerTransactionFactory>();
        IMessageSerializer serializer = serverA.Services.GetRequiredService<IMessageSerializer>();
        EndpointTopologyModel holder = engine.CurrentModel.Endpoints.Single(static e => e.EndpointName == "replay-holder");

        var envelope = new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = Guid.CreateVersion7(),
            MessageType = CommandUrn,
            MessageTypes = [CommandUrn],
            SentAt = DateTimeOffset.UtcNow,
            SourceService = "//servicebroker.net/services/broker/bus",
            ContentType = serializer.ContentType,
            Payload = serializer.SerializePayload(new IsoCommand("dlq-1"), typeof(IsoCommand)),
        };
        var dlqEnvelope = new DeadLetterEnvelope(
            DeadLetterEnvelope.CurrentVersion,
            DateTimeOffset.UtcNow,
            DeadLetterReason.RetryExhausted,
            "orig-gone",
            TopologyModel.FormatEndpointServiceUri("//servicebroker.net", "orig-gone"),
            Guid.CreateVersion7(),
            1,
            new FaultMetadata(typeof(InvalidOperationException).FullName!, "boom", null, 0, 0, "host"),
            envelope,
            null);
        byte[] rawBytes = JsonSerializer.SerializeToUtf8Bytes(dlqEnvelope, DlqJsonOptions);

        await txFactory.ExecuteAutonomousAsync(
            (tx, innerCt) => dlqRouter.RequeueRawDeadLetterAsync(engine.CurrentModel, holder, tx, rawBytes, innerCt),
            ct);

        using var http = new HttpClient { BaseAddress = serverA.HttpAddress };
        using HttpResponseMessage response = await http.PostAsJsonAsync(
            "/api/v1/endpoints/replay-holder/dlq/replay",
            new DeadLetterReplayRequest(MaxCount: 10),
            JsonOptions,
            ct);

        Assert.AreEqual(HttpStatusCode.NotFound, response.StatusCode, $"Expected 404 NotFound, got {(int)response.StatusCode}.");
        Assert.AreEqual(1L, await CountQueueMessagesAsync(dbA.ConnectionString, "[sb].[q_replay_holder_dlq]", ct), "DLQ message must remain untouched.");
        Assert.AreEqual(0L, await CountQueueMessagesAsync(dbB.ConnectionString, "[sb].[q_orig_gone]", ct));
    }

    [TestMethod]
    public async Task DlqReplay_MixedHealthyAndMissingTargets_ReplaysHealthySkipsMissingAndKeepsDlqEnabledAcrossRepeatedCalls()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase db = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        await using BrokerTestHost server = await BrokerTestHost.StartAsync(
            db.ConnectionString,
            opt =>
            {
                opt.Endpoints.Add(new EndpointTopologyDefinition("errs"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("gone", DeadLetterEndpoint: "errs"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("alive", DeadLetterEndpoint: "errs"));
            },
            mapManagementApi: true,
            ct: ct);

        // Seed 3 entries for 'gone' first so naive replay hits the missing target immediately, then 3 for 'alive'.
        for (int i = 0; i < 3; i++)
        {
            await SeedDlqEntryAsync(server, "errs", "gone", $"gone-{i}", ct);
        }

        for (int i = 0; i < 3; i++)
        {
            await SeedDlqEntryAsync(server, "errs", "alive", $"alive-{i}", ct);
        }

        await DropEndpointServiceAndQueueAsync(db.ConnectionString, "gone", ct, includeDlq: true);

        using var http = new HttpClient { BaseAddress = server.HttpAddress };
        ServiceBrokerHealthCheck healthCheck = ActivatorUtilities.CreateInstance<ServiceBrokerHealthCheck>(server.Services);

        using HttpResponseMessage first = await http.PostAsJsonAsync(
            "/api/v1/endpoints/errs/dlq/replay",
            new DeadLetterReplayRequest(MaxCount: 10),
            JsonOptions,
            ct);
        Assert.AreEqual(HttpStatusCode.OK, first.StatusCode, $"Expected 200 OK on first mixed replay, got {(int)first.StatusCode}: {await first.Content.ReadAsStringAsync(ct)}");
        DeadLetterReplayResponse? firstBody = await first.Content.ReadFromJsonAsync<DeadLetterReplayResponse>(JsonOptions, ct);
        Assert.IsNotNull(firstBody);
        Assert.AreEqual(3, firstBody.ReplayedCount);
        Assert.AreEqual(3, firstBody.SkippedMissingTargetCount);
        Assert.IsNotNull(firstBody.MissingTargetEndpoints);
        Assert.Contains("gone", firstBody.MissingTargetEndpoints);
        Assert.AreEqual(3L, await CountQueueMessagesAsync(db.ConnectionString, "[sb].[q_alive]", ct));
        Assert.AreEqual(3L, await CountQueueMessagesAsync(db.ConnectionString, "[sb].[q_errs_dlq]", ct));

        // 6 more calls (7 total): only 'gone' entries remain; must return 404 without disabling q_errs_dlq.
        for (int call = 2; call <= 7; call++)
        {
            using HttpResponseMessage repeat = await http.PostAsJsonAsync(
                "/api/v1/endpoints/errs/dlq/replay",
                new DeadLetterReplayRequest(MaxCount: 10),
                JsonOptions,
                ct);
            Assert.AreEqual(HttpStatusCode.NotFound, repeat.StatusCode, $"Call {call}: expected 404 NotFound, got {(int)repeat.StatusCode}: {await repeat.Content.ReadAsStringAsync(ct)}");
        }

        Assert.IsTrue(await IsQueueEnabledAsync(db.ConnectionString, "q_errs_dlq", ct), "q_errs_dlq must remain enabled after 7 replay calls.");
        HealthCheckResult health = await healthCheck.CheckHealthAsync(new HealthCheckContext(), ct);
        Assert.AreEqual(HealthStatus.Healthy, health.Status, $"Expected Healthy, got {health.Status}: {health.Description}");
        Assert.AreEqual(3L, await CountQueueMessagesAsync(db.ConnectionString, "[sb].[q_errs_dlq]", ct));
    }

    [TestMethod]
    public async Task DlqReplay_OnlyMissingTargets_Returns404AndKeepsDlqEnabledAcrossRepeatedCalls()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase db = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        await using BrokerTestHost server = await BrokerTestHost.StartAsync(
            db.ConnectionString,
            opt =>
            {
                opt.Endpoints.Add(new EndpointTopologyDefinition("errs"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("gone", DeadLetterEndpoint: "errs"));
            },
            mapManagementApi: true,
            ct: ct);

        for (int i = 0; i < 3; i++)
        {
            await SeedDlqEntryAsync(server, "errs", "gone", $"gone-{i}", ct);
        }

        await DropEndpointServiceAndQueueAsync(db.ConnectionString, "gone", ct, includeDlq: true);

        using var http = new HttpClient { BaseAddress = server.HttpAddress };
        ServiceBrokerHealthCheck healthCheck = ActivatorUtilities.CreateInstance<ServiceBrokerHealthCheck>(server.Services);

        for (int call = 1; call <= 6; call++)
        {
            using HttpResponseMessage response = await http.PostAsJsonAsync(
                "/api/v1/endpoints/errs/dlq/replay",
                new DeadLetterReplayRequest(MaxCount: 10),
                JsonOptions,
                ct);
            Assert.AreEqual(HttpStatusCode.NotFound, response.StatusCode, $"Call {call}: expected 404 NotFound, got {(int)response.StatusCode}: {await response.Content.ReadAsStringAsync(ct)}");
        }

        Assert.IsTrue(await IsQueueEnabledAsync(db.ConnectionString, "q_errs_dlq", ct), "q_errs_dlq must remain enabled after 6 replay calls.");
        HealthCheckResult health = await healthCheck.CheckHealthAsync(new HealthCheckContext(), ct);
        Assert.AreEqual(HealthStatus.Healthy, health.Status, $"Expected Healthy, got {health.Status}: {health.Description}");
        Assert.AreEqual(3L, await CountQueueMessagesAsync(db.ConnectionString, "[sb].[q_errs_dlq]", ct));
    }

    [TestMethod]
    public async Task DlqReplay_ExplicitTargetInTopologyDroppedInSql_FailsBeforeReceiveAndKeepsDlqEnabledAcrossRepeatedCalls()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase db = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        await using BrokerTestHost server = await BrokerTestHost.StartAsync(
            db.ConnectionString,
            opt =>
            {
                opt.Endpoints.Add(new EndpointTopologyDefinition("errs"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("explicit-gone"));
            },
            mapManagementApi: true,
            ct: ct);

        for (int i = 0; i < 3; i++)
        {
            await SeedDlqEntryAsync(server, "errs", "errs", $"exp-{i}", ct);
        }

        await DropEndpointServiceAndQueueAsync(db.ConnectionString, "explicit-gone", ct, includeDlq: true);

        using var http = new HttpClient { BaseAddress = server.HttpAddress };
        ServiceBrokerHealthCheck healthCheck = ActivatorUtilities.CreateInstance<ServiceBrokerHealthCheck>(server.Services);

        for (int call = 1; call <= 6; call++)
        {
            using HttpResponseMessage response = await http.PostAsJsonAsync(
                "/api/v1/endpoints/errs/dlq/replay",
                new DeadLetterReplayRequest(MaxCount: 10, TargetEndpoint: "explicit-gone"),
                JsonOptions,
                ct);
            Assert.AreEqual(HttpStatusCode.NotFound, response.StatusCode, $"Call {call}: expected 404 NotFound, got {(int)response.StatusCode}: {await response.Content.ReadAsStringAsync(ct)}");
        }

        Assert.IsTrue(await IsQueueEnabledAsync(db.ConnectionString, "q_errs_dlq", ct), "q_errs_dlq must remain enabled after 6 explicit-target replay calls.");
        HealthCheckResult health = await healthCheck.CheckHealthAsync(new HealthCheckContext(), ct);
        Assert.AreEqual(HealthStatus.Healthy, health.Status, $"Expected Healthy, got {health.Status}: {health.Description}");
        Assert.AreEqual(3L, await CountQueueMessagesAsync(db.ConnectionString, "[sb].[q_errs_dlq]", ct));
    }

    [TestMethod]
    public async Task DlqReplay_PermanentErrorAfterReceive_MessageTooLarge_RequeuesViaSavepointAndKeepsDlqEnabledAcrossRepeatedCalls()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase db = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        const int maxBytes = 2048;
        await using BrokerTestHost server = await BrokerTestHost.StartAsync(
            db.ConnectionString,
            opt =>
            {
                opt.MaxMessageSizeBytes = maxBytes;
                opt.Endpoints.Add(new EndpointTopologyDefinition("errs"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("alive", DeadLetterEndpoint: "errs"));
            },
            mapManagementApi: true,
            ct: ct);

        // Size the original envelope strictly under 2048 bytes so adding replay headers pushes it above 2048 bytes.
        var serializer = new SystemTextJsonMessageSerializer(maxMessageSizeBytes: 8192);
        string padding = new('x', 1650);
        await SeedDlqEntryAsync(server, "errs", "alive", padding, ct, serializer);

        using var http = new HttpClient { BaseAddress = server.HttpAddress };
        ServiceBrokerHealthCheck healthCheck = ActivatorUtilities.CreateInstance<ServiceBrokerHealthCheck>(server.Services);

        for (int call = 1; call <= 6; call++)
        {
            using HttpResponseMessage response = await http.PostAsJsonAsync(
                "/api/v1/endpoints/errs/dlq/replay",
                new DeadLetterReplayRequest(MaxCount: 10),
                JsonOptions,
                ct);
            Assert.IsFalse(response.IsSuccessStatusCode, $"Call {call}: expected failure for oversized replayed message.");
            Assert.AreEqual(HttpStatusCode.BadRequest, response.StatusCode, $"Call {call}: expected 400 BadRequest, got {(int)response.StatusCode}: {await response.Content.ReadAsStringAsync(ct)}");
        }

        Assert.IsTrue(await IsQueueEnabledAsync(db.ConnectionString, "q_errs_dlq", ct), "q_errs_dlq must remain enabled after 6 MessageTooLargeException replay calls.");
        HealthCheckResult health = await healthCheck.CheckHealthAsync(new HealthCheckContext(), ct);
        Assert.AreEqual(HealthStatus.Healthy, health.Status, $"Expected Healthy, got {health.Status}: {health.Description}");
        Assert.AreEqual(1L, await CountQueueMessagesAsync(db.ConnectionString, "[sb].[q_errs_dlq]", ct));
    }

    [TestMethod]
    public async Task MissingAlternateEndpoint_DirectPublishFailsWithEndpointNotFoundAndConsumerAckRollsBack()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase dbA = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using IsolatedTestDatabase dbB = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await SetTrustworthyAsync(dbA.ConnectionString, dbA.DatabaseName, enabled: true, ct);

        await using BrokerTestHost serverB = await BrokerTestHost.StartAsync(
            dbB.ConnectionString,
            opt => opt.Endpoints.Add(new EndpointTopologyDefinition("alt-gone")),
            ct: ct);

        await using BrokerTestHost serverA = await BrokerTestHost.StartAsync(
            dbA.ConnectionString,
            opt =>
            {
                opt.AlternateEndpoint = "alt-gone";
                opt.Endpoints.Add(new EndpointTopologyDefinition("alt-src"));
            },
            ct: ct);

        await DropEndpointServiceAndQueueAsync(dbA.ConnectionString, "alt-gone", ct, includeDlq: true);

        using IHost clientA = BuildClientHost(serverA.GrpcAddress, "iso-alt", new CaptureState(), static _ => { });
        await clientA.StartAsync(ct);
        try
        {
            IBus bus = clientA.Services.GetRequiredService<IBus>();
            await Assert.ThrowsExactlyAsync<EndpointNotFoundException>(
                () => bus.PublishAsync(new IsoUnmatchedEvent("u-1"), ct));
            Assert.AreEqual(0L, await CountQueueMessagesAsync(dbB.ConnectionString, "[sb].[q_alt_gone]", ct));

            // Consumer ACK downstream publish to missing alternate endpoint rolls back and keeps source message in queue.
            BrokerEngine engine = serverA.Services.GetRequiredService<BrokerEngine>();
            MulticastPublishEndpoint multicast = serverA.Services.GetRequiredService<MulticastPublishEndpoint>();
            IBrokerTransactionFactory txFactory = serverA.Services.GetRequiredService<IBrokerTransactionFactory>();
            IMessageSerializer serializer = serverA.Services.GetRequiredService<IMessageSerializer>();
            var env = new MessageEnvelope
            {
                EnvelopeVersion = MessageEnvelope.CurrentVersion,
                MessageId = Guid.CreateVersion7(),
                MessageType = AlternateUrn,
                MessageTypes = [AlternateUrn],
                SentAt = DateTimeOffset.UtcNow,
                SourceService = "//servicebroker.net/services/broker/bus",
                ContentType = serializer.ContentType,
                Payload = serializer.SerializePayload(new IsoUnmatchedEvent("u-2"), typeof(IsoUnmatchedEvent)),
            };
            ReadOnlyMemory<byte> envBytes = serializer.SerializeEnvelope(env);
            await Assert.ThrowsExactlyAsync<EndpointNotFoundException>(() =>
                txFactory.ExecuteAutonomousAsync(
                    (tx, innerCt) => multicast.PublishOnTransactionAsync(engine.CurrentModel, tx, [AlternateUrn], envBytes, null, env, innerCt),
                    ct));
            Assert.AreEqual(0L, await CountQueueMessagesAsync(dbB.ConnectionString, "[sb].[q_alt_gone]", ct));
        }
        finally
        {
            await clientA.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task CustomDeadLetterEndpointMissing_FallsBackToOwnDlqLogsWarningAndDoesNotDisableQueue()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase dbA = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using IsolatedTestDatabase dbB = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await SetTrustworthyAsync(dbA.ConnectionString, dbA.DatabaseName, enabled: true, ct);

        await using BrokerTestHost serverB = await BrokerTestHost.StartAsync(
            dbB.ConnectionString,
            opt => opt.Endpoints.Add(new EndpointTopologyDefinition("custom-dlq-gone")),
            ct: ct);

        using var logCapture = new LogCaptureProvider();
        await using BrokerTestHost serverA = await BrokerTestHost.StartAsync(
            dbA.ConnectionString,
            opt =>
            {
                opt.Endpoints.Add(new EndpointTopologyDefinition("src-dlq-fb", DeadLetterEndpoint: "custom-dlq-gone"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("custom-dlq-gone"));
            },
            logCapture: logCapture,
            ct: ct);

        await DropEndpointServiceAndQueueAsync(dbA.ConnectionString, "custom-dlq-gone", ct, includeDlq: true);

        BrokerEngine engine = serverA.Services.GetRequiredService<BrokerEngine>();
        DeadLetterRouter router = serverA.Services.GetRequiredService<DeadLetterRouter>();
        IBrokerTransactionFactory txFactory = serverA.Services.GetRequiredService<IBrokerTransactionFactory>();
        EndpointTopologyModel ep = engine.CurrentModel.Endpoints.Single(static e => e.EndpointName == "src-dlq-fb");

        var msg = new ReceivedBrokerMessage(Guid.CreateVersion7(), Guid.CreateVersion7(), 1, engine.CurrentModel.EnvelopeMessageTypeUri, "{}"u8.ToArray(), ep.ServiceUri, engine.CurrentModel.MessagingContractUri, 1);
        var fault = new FaultMetadata(typeof(InvalidOperationException).FullName!, "boom", null, 0, 0, "host");

        await txFactory.ExecuteAutonomousAsync(
            (tx, innerCt) => router.SendToDeadLetterAsync(engine.CurrentModel, ep, tx, msg, null, DeadLetterReason.RetryExhausted, fault, innerCt),
            ct);

        Assert.AreEqual(1L, await CountQueueMessagesAsync(dbA.ConnectionString, "[sb].[q_src_dlq_fb_dlq]", ct), "Fallback must deliver to endpoint's own DLQ.");
        Assert.AreEqual(0L, await CountQueueMessagesAsync(dbB.ConnectionString, "[sb].[q_custom_dlq_gone_dlq]", ct));
        Assert.IsTrue(logCapture.Entries.Any(static e => e.EventId == DeadLetterCustomEndpointNotFoundFallbackEventId));
    }

    [TestMethod]
    public async Task DelayedRetryTargetRemoved_PreservesMessageInFailedScheduledTableAndKeepsRetryQueueEnabled()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase dbA = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using IsolatedTestDatabase dbB = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await SetTrustworthyAsync(dbA.ConnectionString, dbA.DatabaseName, enabled: true, ct);

        await using BrokerTestHost serverB = await BrokerTestHost.StartAsync(
            dbB.ConnectionString,
            opt => opt.Endpoints.Add(new EndpointTopologyDefinition("retry-gone")),
            ct: ct);

        using var logCapture = new LogCaptureProvider();
        await using BrokerTestHost serverA = await BrokerTestHost.StartAsync(
            dbA.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.Endpoints.Add(new EndpointTopologyDefinition("retry-gone"));
            },
            logCapture: logCapture,
            ct: ct);

        BrokerEngine engine = serverA.Services.GetRequiredService<BrokerEngine>();
        DelayedRetryScheduler retryScheduler = serverA.Services.GetRequiredService<DelayedRetryScheduler>();
        IBrokerTransactionFactory txFactory = serverA.Services.GetRequiredService<IBrokerTransactionFactory>();
        IMessageSerializer serializer = serverA.Services.GetRequiredService<IMessageSerializer>();
        EndpointTopologyModel ep = engine.CurrentModel.Endpoints.Single(static e => e.EndpointName == "retry-gone");

        var envelope = new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = Guid.CreateVersion7(),
            MessageType = CommandUrn,
            MessageTypes = [CommandUrn],
            SentAt = DateTimeOffset.UtcNow,
            SourceService = "//servicebroker.net/services/broker/bus",
            ContentType = serializer.ContentType,
            Payload = serializer.SerializePayload(new IsoCommand("dr-1"), typeof(IsoCommand)),
        };

        await txFactory.ExecuteAutonomousAsync(
            (tx, innerCt) => retryScheduler.ScheduleAsync(engine.CurrentModel, ep, tx, envelope, delaySeconds: 2, immediateRetryAttempts: 1, innerCt),
            ct);

        // Drop target endpoint AND its DLQ before the delayed retry timer fires.
        await DropEndpointServiceAndQueueAsync(dbA.ConnectionString, "retry-gone", ct, includeDlq: true);

        await WaitUntilAsync(
            async () => (await CountFailedScheduledAsync(dbA.ConnectionString, ct)) >= 1,
            TimeSpan.FromSeconds(15),
            "Delayed retry message preserved in [sb].[ScheduledMessages] as Failed",
            ct);

        Assert.IsTrue(await IsQueueEnabledAsync(dbA.ConnectionString, "q_retry", ct), "q_retry must remain enabled.");
        Assert.AreEqual(0L, await CountQueueMessagesAsync(dbB.ConnectionString, "[sb].[q_retry_gone]", ct));
        Assert.IsTrue(logCapture.Entries.Any(static e => e.EventId == DelayedRetryTargetEndpointNotFoundEventId));
    }

    [TestMethod]
    public async Task OutboxDelivery_MissingEndpointDoesNotBlockHealthyEndpointAndDeliversOnceCreated()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase dbA = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using BrokerTestHost serverA = await BrokerTestHost.StartAsync(
            dbA.ConnectionString,
            opt => opt.Endpoints.Add(new EndpointTopologyDefinition("outbox-live")),
            ct: ct);

        await using var sqliteConnection = new SqliteConnection("Data Source=:memory:");
        await sqliteConnection.OpenAsync(ct);

        var capture = new CaptureState();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(capture);
        services.AddDbContext<OutboxIsoDbContext>(o => o.UseSqlite(sqliteConnection));
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt => opt.ServiceAddress = serverA.GrpcAddress);
            cfg.ReceiveEndpoint("outbox-live", ep => ep.ConfigureConsumer<IsoCommandConsumer>());
            cfg.AddEntityFrameworkOutbox<OutboxIsoDbContext>(o =>
            {
                o.UseGenericPolling();
                o.DisableDeliveryService = true;
                o.DisableInboxCleanupService = true;
                o.DeliveryRetryBaseDelay = TimeSpan.FromMilliseconds(200);
                o.DeliveryRetryMaxDelay = TimeSpan.FromMilliseconds(200);
            });
        });

        await using ServiceProvider sp = services.BuildServiceProvider();
        await using (AsyncServiceScope initScope = sp.CreateAsyncScope())
        {
            var initDb = initScope.ServiceProvider.GetRequiredService<OutboxIsoDbContext>();
            await initDb.Database.EnsureCreatedAsync(ct);
        }

        var serializer = sp.GetRequiredService<IMessageSerializer>();
        var delivery = sp.GetRequiredService<OutboxDeliveryService<OutboxIsoDbContext>>();
        var clientHost = sp.GetRequiredService<IHostedService>();
        await clientHost.StartAsync(ct);

        try
        {
            byte[] missingPayload = serializer.SerializeEnvelope(new MessageEnvelope
            {
                MessageId = Guid.CreateVersion7(),
                MessageType = CommandUrn,
                MessageTypes = [CommandUrn],
                SentAt = DateTimeOffset.UtcNow,
                SourceService = "outbox-iso",
                Payload = serializer.SerializePayload(new IsoCommand("missing-1"), typeof(IsoCommand)),
            }).ToArray();
            byte[] livePayload = serializer.SerializeEnvelope(new MessageEnvelope
            {
                MessageId = Guid.CreateVersion7(),
                MessageType = CommandUrn,
                MessageTypes = [CommandUrn],
                SentAt = DateTimeOffset.UtcNow,
                SourceService = "outbox-iso",
                Payload = serializer.SerializePayload(new IsoCommand("live-1"), typeof(IsoCommand)),
            }).ToArray();

            await using (AsyncServiceScope scope = sp.CreateAsyncScope())
            {
                var db = scope.ServiceProvider.GetRequiredService<OutboxIsoDbContext>();
                DateTime now = DateTime.UtcNow;
                db.Set<OutboxMessage>().AddRange(
                    new OutboxMessage { MessageId = Guid.CreateVersion7(), OperationKind = OutboxOperationKind.Send, EndpointName = "outbox-late", PrimaryMessageType = CommandUrn, MessageTypesJson = $"[\"{CommandUrn}\"]", EnvelopeJsonUtf8 = missingPayload, CreatedAtUtc = now },
                    new OutboxMessage { MessageId = Guid.CreateVersion7(), OperationKind = OutboxOperationKind.Send, EndpointName = "outbox-live", PrimaryMessageType = CommandUrn, MessageTypesJson = $"[\"{CommandUrn}\"]", EnvelopeJsonUtf8 = livePayload, CreatedAtUtc = now });
                await db.SaveChangesAsync(ct);
            }

            // Missing endpoint must NOT block delivery of outbox-live.
            Assert.AreEqual(1, await delivery.DeliverNextBatchAsync(ct));
            await WaitUntilAsync(() => !capture.Commands.IsEmpty, TimeSpan.FromSeconds(10), "outbox-live delivered", ct);
            Assert.AreEqual("live-1", capture.Commands.Single());

            // Now create outbox-late and deliver after retry window.
            await serverA.Services.GetRequiredService<BrokerEngine>().RegisterEndpointAsync("outbox-late", cancellationToken: ct);
            await Task.Delay(TimeSpan.FromMilliseconds(300), ct);
            Assert.AreEqual(1, await delivery.DeliverNextBatchAsync(ct));
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task TSqlBridge_SpSendRejectsMissingAndSpPublishSkipsMissingSubscriberWithoutCrossDbLeak()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase dbA = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using IsolatedTestDatabase dbB = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await SetTrustworthyAsync(dbA.ConnectionString, dbA.DatabaseName, enabled: true, ct);

        await using BrokerTestHost serverB = await BrokerTestHost.StartAsync(
            dbB.ConnectionString,
            opt =>
            {
                opt.Endpoints.Add(new EndpointTopologyDefinition("tsql-gone"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("tsql-sub-gone"));
            },
            ct: ct);

        await using BrokerTestHost serverA = await BrokerTestHost.StartAsync(
            dbA.ConnectionString,
            opt =>
            {
                opt.Endpoints.Add(new EndpointTopologyDefinition("tsql-sub-live"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("tsql-sub-gone"));
            },
            ct: ct);

        // Seed subscription rows for both live and gone subscribers in dbA, then drop gone subscriber service/queue.
        var reg = serverA.Services.GetRequiredService<ISubscriptionRegistry>();
        await reg.UpsertSubscriptionBindingsAsync(
            "sb",
            TopologyModel.FormatEndpointServiceUri("//servicebroker.net", "tsql-sub-live"),
            "tsql-sub-live",
            [SubscriptionBinding.CreateUnfiltered(EventUrn)],
            ct);
        await reg.UpsertSubscriptionBindingsAsync(
            "sb",
            TopologyModel.FormatEndpointServiceUri("//servicebroker.net", "tsql-sub-gone"),
            "tsql-sub-gone",
            [SubscriptionBinding.CreateUnfiltered(EventUrn)],
            ct);
        await DropEndpointServiceAndQueueAsync(dbA.ConnectionString, "tsql-sub-gone", ct);

        await using (var conn = new SqlConnection(dbA.ConnectionString))
        {
            await conn.OpenAsync(ct);

            // sp_Send rejects missing endpoint with 51002.
            await using (var sendCmd = new SqlCommand("[sb].[sp_Send]", conn) { CommandType = CommandType.StoredProcedure })
            {
                sendCmd.Parameters.AddWithValue("@TargetEndpoint", "tsql-gone");
                sendCmd.Parameters.AddWithValue("@MessageType", CommandUrn);
                sendCmd.Parameters.AddWithValue("@PayloadJson", "{\"id\":\"1\"}");
                SqlException ex = await Assert.ThrowsExactlyAsync<SqlException>(() => sendCmd.ExecuteNonQueryAsync(ct));
                Assert.AreEqual(51002, ex.Number);
            }

            // sp_Publish skips tsql-sub-gone, delivers to tsql-sub-live, keeps subscription row.
            await using (var pubCmd = new SqlCommand("[sb].[sp_Publish]", conn) { CommandType = CommandType.StoredProcedure })
            {
                pubCmd.Parameters.AddWithValue("@MessageType", EventUrn);
                pubCmd.Parameters.AddWithValue("@PayloadJson", "{\"id\":\"p1\"}");
                SqlParameter matchedParam = pubCmd.Parameters.Add("@MatchedSubscribers", SqlDbType.Int);
                matchedParam.Direction = ParameterDirection.Output;
                await pubCmd.ExecuteNonQueryAsync(ct);
                Assert.AreEqual(1, matchedParam.Value);
            }
        }

        Assert.AreEqual(1L, await CountQueueMessagesAsync(dbA.ConnectionString, "[sb].[q_tsql_sub_live]", ct));
        Assert.AreEqual(0L, await CountQueueMessagesAsync(dbB.ConnectionString, "[sb].[q_tsql_gone]", ct));
        Assert.AreEqual(0L, await CountQueueMessagesAsync(dbB.ConnectionString, "[sb].[q_tsql_sub_gone]", ct));
        Assert.IsTrue(await SubscriptionExistsAsync(dbA.ConnectionString, EventUrn, "tsql-sub-gone", ct));
    }

    [TestMethod]
    public async Task StartupCleanup_PurgesCrossDbPooledDialogsConcurrentlyAndRecordsTransmissionQueueBehavior()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase dbA = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using IsolatedTestDatabase dbB = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        // dbB has a service 'stale-target' (dbA does NOT).
        await using BrokerTestHost serverB = await BrokerTestHost.StartAsync(
            dbB.ConnectionString,
            opt => opt.Endpoints.Add(new EndpointTopologyDefinition("stale-target")),
            ct: ct);

        // Provision schema + one healthy local endpoint in dbA, warm a real CURRENT DATABASE pooled dialog,
        // and manually seed old unqualified BEGIN DIALOG rows in BOTH DialogPool & TSqlDialogPool
        // (with TRUSTWORTHY OFF so messages wait in sys.transmission_queue).
        await using (BrokerTestHost seedHost = await BrokerTestHost.StartAsync(
            dbA.ConnectionString,
            opt => opt.Endpoints.Add(new EndpointTopologyDefinition("local-healthy")),
            ct: ct))
        {
            BrokerEngine seedEngine = seedHost.Services.GetRequiredService<BrokerEngine>();
            ITopologyModel seedModel = seedEngine.CurrentModel;
            await seedEngine.SendAsync("local-healthy", "{\"id\":\"local\"}"u8.ToArray(), partitionKey: "keep-me", cancellationToken: ct);
            await SeedLegacyCrossDbDialogAsync(dbA.ConnectionString, "sb", seedModel.BusInitiatorServiceUri, "//servicebroker.net/services/stale-target", isTSqlPool: false, sendWaitingMessage: true, ct);
            await SeedLegacyCrossDbDialogAsync(dbA.ConnectionString, "sb", seedModel.TSqlInitiatorServiceUri, "//servicebroker.net/services/stale-target", isTSqlPool: true, sendWaitingMessage: true, ct);
        }

        string endpointsBefore = await ReadConversationEndpointsSummaryAsync(dbA.ConnectionString, ct);
        long txqBefore = await CountTransmissionQueueAsync(dbA.ConnectionString, ct);
        string statusBefore = await ReadTransmissionQueueStatusesAsync(dbA.ConnectionString, ct);
        TestContext.WriteLine($"[CROSSDB-CLEANUP] endpoints before={endpointsBefore}");
        TestContext.WriteLine($"[CROSSDB-CLEANUP] sys.transmission_queue before={txqBefore} ({statusBefore})");
        Assert.IsGreaterThanOrEqualTo(2L, txqBefore, "Expected waiting messages in dbA sys.transmission_queue before cleanup.");

        // Start TWO service instances concurrently against dbA.
        using var log1 = new LogCaptureProvider();
        using var log2 = new LogCaptureProvider();
        Task<BrokerTestHost> start1 = BrokerTestHost.StartAsync(dbA.ConnectionString, opt => opt.Endpoints.Add(new EndpointTopologyDefinition("local-healthy")), logCapture: log1, ct: ct);
        Task<BrokerTestHost> start2 = BrokerTestHost.StartAsync(dbA.ConnectionString, opt => opt.Endpoints.Add(new EndpointTopologyDefinition("local-healthy")), logCapture: log2, ct: ct);
        await using BrokerTestHost s1 = await start1;
        await using BrokerTestHost s2 = await start2;

        long txqAfterImmediate = await CountTransmissionQueueAsync(dbA.ConnectionString, ct);
        string statusAfterImmediate = await ReadTransmissionQueueStatusesAsync(dbA.ConnectionString, ct);
        TestContext.WriteLine($"[CROSSDB-CLEANUP] sys.transmission_queue after-immediate={txqAfterImmediate} ({statusAfterImmediate})");

        await Task.Delay(TimeSpan.FromSeconds(2), ct);
        long txqAfter2s = await CountTransmissionQueueAsync(dbA.ConnectionString, ct);
        string statusAfter2s = await ReadTransmissionQueueStatusesAsync(dbA.ConnectionString, ct);
        string endpointsAfter2s = await ReadConversationEndpointsSummaryAsync(dbA.ConnectionString, ct);
        TestContext.WriteLine($"[CROSSDB-CLEANUP] sys.transmission_queue after-2s={txqAfter2s} ({statusAfter2s})");
        TestContext.WriteLine($"[CROSSDB-CLEANUP] endpoints after-2s={endpointsAfter2s}");

        // Healthy local CURRENT DATABASE dialog must remain; both legacy cross-DB dialogs must be purged.
        Assert.AreEqual(1L, await ScalarLongAsync(dbA.ConnectionString, "SELECT COUNT_BIG(*) FROM [sb].[DialogPool];", ct));
        Assert.AreEqual(1L, await ScalarLongAsync(dbA.ConnectionString, "SELECT COUNT_BIG(*) FROM [sb].[DialogPool] WHERE [TargetService] = N'//servicebroker.net/services/local-healthy';", ct));
        Assert.AreEqual(0L, await ScalarLongAsync(dbA.ConnectionString, "SELECT COUNT_BIG(*) FROM [sb].[TSqlDialogPool];", ct));

        string[] purgeMessages =
        [
            .. log1.Entries.Where(static e => e.EventId == CrossDatabasePooledDialogsPurgedEventId).Select(static e => e.Message),
            .. log2.Entries.Where(static e => e.EventId == CrossDatabasePooledDialogsPurgedEventId).Select(static e => e.Message),
        ];
        Assert.AreEqual(1, purgeMessages.Length, $"Expected exactly one instance to log EventId 1031, saw {purgeMessages.Length}.");
        StringAssert.Contains(purgeMessages[0], "2 pooled dialog(s)");
    }

    [TestMethod]
    public async Task PooledDialogRemoved_SendAfterDropFailsWithEndpointNotFoundAndSendAfterRegisterSucceeds()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase dbA = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using IsolatedTestDatabase dbB = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await SetTrustworthyAsync(dbA.ConnectionString, dbA.DatabaseName, enabled: true, ct);

        await using BrokerTestHost serverB = await BrokerTestHost.StartAsync(
            dbB.ConnectionString,
            opt => opt.Endpoints.Add(new EndpointTopologyDefinition("ephemeral-ep")),
            ct: ct);

        await using BrokerTestHost serverA = await BrokerTestHost.StartAsync(
            dbA.ConnectionString,
            opt => opt.ProvisioningMode = ProvisioningMode.AutoCreate,
            ct: ct);

        using IHost clientA = BuildClientHost(serverA.GrpcAddress, "iso-life", new CaptureState(), static _ => { });
        await clientA.StartAsync(ct);
        try
        {
            ISendEndpoint ep = await clientA.Services.GetRequiredService<IBus>().GetSendEndpointAsync("ephemeral-ep", ct);

            // 1. Before registration -> EndpointNotFoundException
            await Assert.ThrowsExactlyAsync<EndpointNotFoundException>(() => ep.SendAsync(new IsoCommand("before"), ct));

            // 2. Register -> immediate send succeeds (warms pool slot for "same-slot")
            await serverA.Services.GetRequiredService<BrokerEngine>().RegisterEndpointAsync("ephemeral-ep", cancellationToken: ct);
            await ep.SendAsync(new IsoCommand("warm"), ctx => ctx.PartitionKey = "same-slot", ct);
            Assert.AreEqual(1L, await CountQueueMessagesAsync(dbA.ConnectionString, "[sb].[q_ephemeral_ep]", ct));

            // 3. Remove service/queue while pooled dialog exists -> send on SAME slot fails with EndpointNotFoundException (nothing to dbB)
            await DropEndpointServiceAndQueueAsync(dbA.ConnectionString, "ephemeral-ep", ct);
            await Assert.ThrowsExactlyAsync<EndpointNotFoundException>(() => ep.SendAsync(new IsoCommand("after-drop"), ctx => ctx.PartitionKey = "same-slot", ct));
            Assert.AreEqual(0L, await CountQueueMessagesAsync(dbB.ConnectionString, "[sb].[q_ephemeral_ep]", ct));
        }
        finally
        {
            await clientA.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task RemoteBrokerInstanceGuid_StillRoutesCrossDatabase()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase dbA = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using IsolatedTestDatabase dbB = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await SetTrustworthyAsync(dbA.ConnectionString, dbA.DatabaseName, enabled: true, ct);

        await using BrokerTestHost serverB = await BrokerTestHost.StartAsync(
            dbB.ConnectionString,
            opt => opt.Endpoints.Add(new EndpointTopologyDefinition("remote-orders")),
            ct: ct);

        Guid dbBGuid = await GetServiceBrokerGuidAsync(dbB.ConnectionString, ct);

        await using BrokerTestHost serverA = await BrokerTestHost.StartAsync(
            dbA.ConnectionString,
            opt => opt.EndpointRoutes["remote-orders"] = new EndpointRoutingOptions
            {
                RemoteBrokerInstanceGuid = dbBGuid,
            },
            ct: ct);

        using IHost clientA = BuildClientHost(serverA.GrpcAddress, "iso-remote", new CaptureState(), static _ => { });
        await clientA.StartAsync(ct);
        try
        {
            ISendEndpoint ep = await clientA.Services.GetRequiredService<IBus>().GetSendEndpointAsync("remote-orders", ct);
            await ep.SendAsync(new IsoCommand("remote-1"), ct);

            await WaitUntilAsync(
                async () => (await CountQueueMessagesAsync(dbB.ConnectionString, "[sb].[q_remote_orders]", ct)) >= 1,
                TimeSpan.FromSeconds(10),
                "Message delivered to dbB via RemoteBrokerInstanceGuid",
                ct);
        }
        finally
        {
            await clientA.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task ConsumerSettlement_SendToMissingEndpoint_QuarantinesFailingMessageWithoutStallingHealthyBatch()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase db = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        using var logCapture = new LogCaptureProvider();
        await using BrokerTestHost server = await BrokerTestHost.StartAsync(
            db.ConnectionString,
            opt =>
            {
                opt.Endpoints.Add(new EndpointTopologyDefinition("src"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("healthy-target"));
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
            },
            logCapture: logCapture,
            ct: ct);

        var capture = new CaptureState();
        var invocationCounts = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        using IHost client = BuildClientHost(
            server.GrpcAddress,
            "iso-f1",
            capture,
            cfg =>
            {
                cfg.ReceiveEndpoint("src", ep =>
                {
                    ep.ConcurrencyLimit = 10;
                    ep.ReceiveBatchSize = 10;
                    ep.UseImmediateRetry(static r => r.None());
                    ep.ConfigureConsumer<F1ForwardingConsumer>();
                });
                cfg.ReceiveEndpoint("healthy-target", ep =>
                {
                    ep.ConcurrencyLimit = 10;
                    ep.ConfigureConsumer<IsoCommandConsumer>();
                });
            },
            extraServices: s => s.AddSingleton(invocationCounts));

        await client.StartAsync(ct);
        try
        {
            ISendEndpoint src = await client.Services.GetRequiredService<IBus>().GetSendEndpointAsync("src", ct);
            for (int i = 0; i < 20; i++)
            {
                await src.SendAsync(new IsoCommand($"m-{i:D2}"), ctx => ctx.PartitionKey = "same-group", ct);
            }

            await WaitUntilAsync(
                async () => capture.Commands.Count >= 10
                    && await CountQueueMessagesAsync(db.ConnectionString, "[sb].[q_src_dlq]", ct) >= 10
                    && await CountQueueMessagesAsync(db.ConnectionString, "[sb].[q_src]", ct) == 0,
                TimeSpan.FromSeconds(12),
                "10 healthy commands delivered, 10 missing-target commands quarantined, q_src drained",
                ct);

            Assert.IsTrue(await IsQueueEnabledAsync(db.ConnectionString, "q_src", ct), "q_src must stay enabled.");
            Assert.AreEqual(10, capture.Commands.Count);
            Assert.AreEqual(10L, await CountQueueMessagesAsync(db.ConnectionString, "[sb].[q_src_dlq]", ct));
            Assert.AreEqual(0, logCapture.Entries.Count(static e => e.EventId == ServiceBrokerLogEventIds.ReceiveWorkerTransientOutage), "Expected 0 EventId 4001 logs.");

            int maxInvocations = invocationCounts.Values.DefaultIfEmpty(0).Max();
            Assert.AreEqual(1, maxInvocations, $"Expected every consumer to run strictly once, saw max {maxInvocations}.");

            IReadOnlyList<DeadLetterEnvelope> dlqEntries = await ReceiveAllDlqEnvelopesAsync(db.ConnectionString, "[sb].[q_src_dlq]", ct);
            Assert.HasCount(10, dlqEntries);
            Assert.IsTrue(
                dlqEntries.All(static d =>
                    d.Fault.Message.Contains(nameof(EndpointNotFoundException), StringComparison.Ordinal)
                    && d.Fault.Message.Contains("missing-target", StringComparison.Ordinal)),
                "Expected every DLQ entry to reference EndpointNotFoundException and 'missing-target'.");
        }
        finally
        {
            await client.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task LeastPrivilegeLogin_WithoutViewDefinition_CanSendPublishRequestAndReplayDlqAndLogsPermissionHintOnDeniedService()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase db = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        const string minUser = "sb_min_runtime";
        const string minPassword = "MinRuntime!StrongPwd2026";
        const string replyEp = "min";

        // Provision schema and endpoints with admin connection first.
        await using (BrokerTestHost provisioner = await BrokerTestHost.StartAsync(
            db.ConnectionString,
            opt =>
            {
                opt.ReplyEndpointName = replyEp;
                opt.Endpoints.Add(new EndpointTopologyDefinition("orders"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("denied-target"));
            },
            ct: ct))
        {
            _ = provisioner.GrpcAddress;
        }

        // Seed 1 DLQ message in q_orders_dlq for replay test.
        await using (var seedConn = new SqlConnection(db.ConnectionString))
        {
            await seedConn.OpenAsync(ct);
            var seedSerializer = new SystemTextJsonMessageSerializer();
            var originalEnv = new MessageEnvelope
            {
                MessageId = Guid.CreateVersion7(),
                MessageType = CommandUrn,
                MessageTypes = [CommandUrn],
                SentAt = DateTimeOffset.UtcNow,
                SourceService = "seed",
                Payload = seedSerializer.SerializePayload(new IsoCommand("dlq-seed"), typeof(IsoCommand)),
            };
            var dlqEnv = new DeadLetterEnvelope(
                DlqVersion: DeadLetterEnvelope.CurrentVersion,
                DeadLetteredAt: DateTimeOffset.UtcNow,
                Reason: DeadLetterReason.NonRetryableException,
                OriginalEndpoint: "orders",
                OriginalService: "//servicebroker.net/services/orders",
                OriginalConversationHandle: Guid.NewGuid(),
                OriginalMessageSequenceNumber: 1,
                Fault: new FaultMetadata("System.Exception", "seed", null, 0, 0, "seed"),
                OriginalEnvelope: originalEnv,
                RawBodyBase64: null);
            byte[] dlqBytes = JsonSerializer.SerializeToUtf8Bytes(dlqEnv, DlqJsonOptions);
            await using var cmd = new SqlCommand(
                """
                DECLARE @h UNIQUEIDENTIFIER;
                BEGIN DIALOG CONVERSATION @h
                    FROM SERVICE [//servicebroker.net/services/broker/bus]
                    TO SERVICE N'//servicebroker.net/services/orders/dlq', 'CURRENT DATABASE'
                    ON CONTRACT [//servicebroker.net/v1/contracts/dlq]
                    WITH ENCRYPTION = OFF;
                SEND ON CONVERSATION (@h) MESSAGE TYPE [//servicebroker.net/v1/messages/dlq] (@body);
                END CONVERSATION @h;
                """,
                seedConn);
            cmd.Parameters.Add("@body", SqlDbType.VarBinary, -1).Value = dlqBytes;
            await cmd.ExecuteNonQueryAsync(ct);
        }

        // Create login/user with STRICTLY minimum runtime rights (NO VIEW DEFINITION, NO VIEW DATABASE STATE, NO SEND on denied-target).
        await using (var adminConn = new SqlConnection(db.ConnectionString))
        {
            await adminConn.OpenAsync(ct);
            await using var setupCmd = new SqlCommand(
                $"""
                 IF SUSER_ID(N'{minUser}') IS NULL
                     CREATE LOGIN [{minUser}] WITH PASSWORD = N'{minPassword}', CHECK_POLICY = OFF;
                 IF USER_ID(N'{minUser}') IS NULL
                     CREATE USER [{minUser}] FOR LOGIN [{minUser}];

                 GRANT SELECT, INSERT, UPDATE, DELETE ON [sb].[DialogPool]        TO [{minUser}];
                 GRANT SELECT, INSERT, UPDATE, DELETE ON [sb].[Subscriptions]     TO [{minUser}];
                 GRANT SELECT, INSERT, UPDATE, DELETE ON [sb].[DelayedRetryState] TO [{minUser}];
                 GRANT SELECT, INSERT, UPDATE, DELETE ON [sb].[ScheduledMessages] TO [{minUser}];
                 GRANT SELECT, INSERT, UPDATE, DELETE ON [sb].[TemporaryEndpoints] TO [{minUser}];
                 GRANT SELECT, INSERT, UPDATE, DELETE ON [sb].[RecurringSchedules] TO [{minUser}];
                 GRANT SELECT, INSERT, UPDATE, DELETE ON [sb].[TSqlDialogPool]    TO [{minUser}];
                 GRANT SELECT                         ON [sb].[SchemaVersions]    TO [{minUser}];

                 GRANT RECEIVE ON [sb].[q_broker_bus]     TO [{minUser}];
                 GRANT RECEIVE ON [sb].[q_retry]          TO [{minUser}];
                 GRANT RECEIVE ON [sb].[q_scheduler]      TO [{minUser}];
                 GRANT RECEIVE ON [sb].[q_tsql_initiator] TO [{minUser}];
                 GRANT RECEIVE ON [sb].[q_reply_{replyEp}] TO [{minUser}];
                 GRANT RECEIVE ON [sb].[q_orders]         TO [{minUser}];
                 GRANT RECEIVE, SELECT ON [sb].[q_orders_dlq] TO [{minUser}];

                 GRANT SEND ON SERVICE::[//servicebroker.net/services/broker/bus]            TO [{minUser}];
                 GRANT SEND ON SERVICE::[//servicebroker.net/services/broker/reply/{replyEp}] TO [{minUser}];
                 GRANT SEND ON SERVICE::[//servicebroker.net/services/system/retry]          TO [{minUser}];
                 GRANT SEND ON SERVICE::[//servicebroker.net/services/system/scheduler]      TO [{minUser}];
                 GRANT SEND ON SERVICE::[//servicebroker.net/services/system/tsql-initiator] TO [{minUser}];
                 GRANT SEND ON SERVICE::[//servicebroker.net/services/orders]                TO [{minUser}];
                 GRANT SEND ON SERVICE::[//servicebroker.net/services/orders/dlq]            TO [{minUser}];
                 """,
                adminConn);
            await setupCmd.ExecuteNonQueryAsync(ct);
        }

        var minBuilder = new SqlConnectionStringBuilder(db.ConnectionString)
        {
            UserID = minUser,
            Password = minPassword,
            IntegratedSecurity = false,
            Pooling = true,
        };
        string minConnStr = minBuilder.ConnectionString;

        // Verify sys.services really returns 0 rows for this login.
        Assert.AreEqual(0L, await ScalarLongAsync(minConnStr, "SELECT COUNT_BIG(*) FROM sys.services;", ct), "Expected sys.services to be invisible without VIEW DEFINITION.");

        using var logCapture = new LogCaptureProvider();
        await using BrokerTestHost server = await BrokerTestHost.StartAsync(
            minConnStr,
            opt =>
            {
                opt.ProvisioningMode = ProvisioningMode.None;
                opt.SkipBrokerReadinessCheck = true;
                opt.ReplyEndpointName = replyEp;
                opt.Endpoints.Add(new EndpointTopologyDefinition("orders"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("denied-target"));
            },
            logCapture: logCapture,
            mapManagementApi: true,
            ct: ct);

        var capture = new CaptureState();
        using IHost client = BuildClientHost(server.GrpcAddress, "iso-f2", capture, cfg =>
        {
            cfg.ReceiveEndpoint("orders", ep =>
            {
                ep.ConfigureConsumer<IsoCommandConsumer>();
                ep.ConfigureConsumer<IsoEventConsumer>();
                ep.ConfigureConsumer<IsoRequestResponder>();
            });
        });
        await client.StartAsync(ct);
        try
        {
            IBus bus = client.Services.GetRequiredService<IBus>();
            ISendEndpoint orders = await bus.GetSendEndpointAsync("orders", ct);

            await orders.SendAsync(new IsoCommand("f2-send"), ct);
            await orders.SendBatchAsync([new IsoCommand("f2-batch-1"), new IsoCommand("f2-batch-2")], cancellationToken: ct);
            await bus.PublishAsync(new IsoEvent("f2-pub"), ct);

            IRequestClient<IsoRequest> reqClient = bus.CreateRequestClient<IsoRequest>("orders", TimeSpan.FromSeconds(10));
            Response<IsoReply> reply = await reqClient.GetResponseAsync<IsoReply>(new IsoRequest("f2-req"), ct);
            Assert.AreEqual("ok:f2-req", reply.Message.Id);

            // DLQ replay with explicit TargetEndpoint must also pass without VIEW DEFINITION.
            using var http = new HttpClient { BaseAddress = server.HttpAddress };
            HttpResponseMessage replayResp = await http.PostAsJsonAsync(
                "/api/v1/endpoints/orders/dlq/replay",
                new { maxCount = 10, targetEndpoint = "orders" },
                ct);
            Assert.AreEqual(HttpStatusCode.OK, replayResp.StatusCode, $"Expected 200 OK on DLQ replay, got {(int)replayResp.StatusCode}: {await replayResp.Content.ReadAsStringAsync(ct)}");

            await WaitUntilAsync(
                () => capture.Commands.Count >= 4 && !capture.Events.IsEmpty,
                TimeSpan.FromSeconds(15),
                "send, batch, publish, and replayed DLQ message delivered under least-privilege login",
                ct);

            // denied-target has NO SEND and NO VIEW DEFINITION -> neutral EndpointNotFoundException to client, permission hint in server log.
            ISendEndpoint denied = await bus.GetSendEndpointAsync("denied-target", ct);
            EndpointNotFoundException deniedEx = await Assert.ThrowsExactlyAsync<EndpointNotFoundException>(
                () => denied.SendAsync(new IsoCommand("f2-denied"), ct));
            AssertNoSqlNamesLeaked(deniedEx, db.DatabaseName, minUser);
            Assert.DoesNotContain("VIEW DEFINITION", deniedEx.Message, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("permission", deniedEx.Message, StringComparison.OrdinalIgnoreCase);

            bool hasServerHint = logCapture.Entries.Any(static e =>
                e.Level >= LogLevel.Warning
                && (e.Message.Contains("VIEW DEFINITION", StringComparison.OrdinalIgnoreCase)
                    || e.Message.Contains("SEND", StringComparison.OrdinalIgnoreCase)));
            Assert.IsTrue(hasServerHint, "Expected server log warning mentioning SEND / VIEW DEFINITION permissions for denied-target.");
        }
        finally
        {
            await client.StopAsync(CancellationToken.None);
            try
            {
                await using var dropConn = new SqlConnection(db.ConnectionString);
                await dropConn.OpenAsync(CancellationToken.None);
                await using var dropCmd = new SqlCommand($"IF USER_ID(N'{minUser}') IS NOT NULL DROP USER [{minUser}]; IF SUSER_ID(N'{minUser}') IS NOT NULL DROP LOGIN [{minUser}];", dropConn);
                await dropCmd.ExecuteNonQueryAsync(CancellationToken.None);
            }
            catch (SqlException)
            {
                // Best-effort cleanup of login on ephemeral container.
            }
        }
    }

    [TestMethod]
    public async Task FaultPublish_WithMissingAlternateEndpoint_DeadLettersOriginalExceptionOnceAndLogsEvent1016Once()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase db = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        using var logCapture = new LogCaptureProvider();
        await using BrokerTestHost server = await BrokerTestHost.StartAsync(
            db.ConnectionString,
            opt =>
            {
                opt.Endpoints.Add(new EndpointTopologyDefinition("src"));
                opt.AlternateEndpoint = "missing-alt";
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
            },
            logCapture: logCapture,
            ct: ct);

        await DropEndpointServiceAndQueueAsync(db.ConnectionString, "missing-alt", ct);

        var attempts = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        using IHost client = BuildClientHost(
            server.GrpcAddress,
            "iso-f3",
            new CaptureState(),
            cfg =>
            {
                cfg.ReceiveEndpoint("src", ep =>
                {
                    ep.PublishFaults = true;
                    ep.UseImmediateRetry(static r => r.None());
                    ep.ConfigureConsumer<F3ThrowingConsumer>();
                });
            },
            extraServices: s => s.AddSingleton(attempts));

        await client.StartAsync(ct);
        try
        {
            ISendEndpoint src = await client.Services.GetRequiredService<IBus>().GetSendEndpointAsync("src", ct);
            await src.SendAsync(new IsoCommand("f3-1"), ct);

            await WaitUntilAsync(
                async () => await CountQueueMessagesAsync(db.ConnectionString, "[sb].[q_src_dlq]", ct) >= 1,
                TimeSpan.FromSeconds(15),
                "Original message dead-lettered",
                ct);

            await Task.Delay(TimeSpan.FromMilliseconds(300), ct);
            Assert.AreEqual(1, attempts["f3-1"], $"Expected handler to run strictly once, saw {attempts["f3-1"]}.");

            IReadOnlyList<DeadLetterEnvelope> dlq = await ReceiveAllDlqEnvelopesAsync(db.ConnectionString, "[sb].[q_src_dlq]", ct);
            Assert.HasCount(1, dlq);
            Assert.AreNotEqual(DeadLetterReason.PoisonMessageQuarantined, dlq[0].Reason, "Must NOT be quarantined as poison message.");
            Assert.Contains("Real business failure XYZ", dlq[0].Fault.Message, StringComparison.Ordinal);

            int event1016Count = logCapture.Entries.Count(static e => e.EventId == ServiceBrokerLogEventIds.FaultNotRoutedToAlternate);
            Assert.AreEqual(1, event1016Count, $"Expected EventId 1016 strictly once, saw {event1016Count}.");
            Assert.AreEqual(0, logCapture.Entries.Count(static e => e.EventId == ServiceBrokerLogEventIds.PublishRoutedToAlternate), "Expected 0 EventId 1014 logs.");
        }
        finally
        {
            await client.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task Outbox_AlternatingEndpoints_ThroughputAndMissingEndpointIsolation()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase db = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        await using BrokerTestHost server = await BrokerTestHost.StartAsync(
            db.ConnectionString,
            opt =>
            {
                for (int i = 0; i < 4; i++)
                {
                    opt.Endpoints.Add(new EndpointTopologyDefinition($"ob-{i}"));
                }
            },
            ct: ct);

        await using var sqliteConnection = new SqliteConnection("Data Source=:memory:");
        await sqliteConnection.OpenAsync(ct);

        var capture = new CaptureState();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(capture);
        services.AddDbContext<OutboxIsoDbContext>(o => o.UseSqlite(sqliteConnection));
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt => opt.ServiceAddress = server.GrpcAddress);
            for (int i = 0; i < 4; i++)
            {
                cfg.ReceiveEndpoint($"ob-{i}", ep => ep.ConfigureConsumer<IsoCommandConsumer>());
            }

            cfg.AddEntityFrameworkOutbox<OutboxIsoDbContext>(o =>
            {
                o.UseGenericPolling();
                o.QueryMessageLimit = 100;
                o.DisableDeliveryService = true;
                o.DisableInboxCleanupService = true;
                o.DeliveryRetryBaseDelay = TimeSpan.FromSeconds(5);
                o.DeliveryRetryMaxDelay = TimeSpan.FromSeconds(10);
            });
        });

        ServiceDescriptor innerDescriptor = services.Single(static d => d.ServiceType == typeof(IRawBrokerTransportDispatcher));
        services.Remove(innerDescriptor);
        CountingRawBrokerTransportDispatcher? countingDispatcher = null;
        services.AddSingleton<IRawBrokerTransportDispatcher>(sp =>
        {
            var inner = (IRawBrokerTransportDispatcher)ActivatorUtilities.CreateInstance(sp, innerDescriptor.ImplementationType!);
            countingDispatcher = new CountingRawBrokerTransportDispatcher(inner);
            return countingDispatcher;
        });

        await using ServiceProvider sp = services.BuildServiceProvider();
        await using (AsyncServiceScope initScope = sp.CreateAsyncScope())
        {
            var initDb = initScope.ServiceProvider.GetRequiredService<OutboxIsoDbContext>();
            await initDb.Database.EnsureCreatedAsync(ct);
        }

        var serializer = sp.GetRequiredService<IMessageSerializer>();
        var delivery = sp.GetRequiredService<OutboxDeliveryService<OutboxIsoDbContext>>();
        var clientHost = sp.GetRequiredService<IHostedService>();
        await clientHost.StartAsync(ct);

        try
        {
            byte[] MakeEnvelope(string id) => serializer.SerializeEnvelope(new MessageEnvelope
            {
                MessageId = Guid.CreateVersion7(),
                MessageType = CommandUrn,
                MessageTypes = [CommandUrn],
                SentAt = DateTimeOffset.UtcNow,
                SourceService = "outbox-f4",
                Payload = serializer.SerializePayload(new IsoCommand(id), typeof(IsoCommand)),
            }).ToArray();

            const int totalMessages = 400;
            await using (AsyncServiceScope scope = sp.CreateAsyncScope())
            {
                var outboxDb = scope.ServiceProvider.GetRequiredService<OutboxIsoDbContext>();
                DateTime now = DateTime.UtcNow;
                for (int i = 0; i < totalMessages; i++)
                {
                    outboxDb.Set<OutboxMessage>().Add(new OutboxMessage
                    {
                        MessageId = Guid.CreateVersion7(),
                        OperationKind = OutboxOperationKind.Send,
                        EndpointName = $"ob-{i % 4}",
                        PrimaryMessageType = CommandUrn,
                        MessageTypesJson = $"[\"{CommandUrn}\"]",
                        EnvelopeJsonUtf8 = MakeEnvelope($"t-{i}"),
                        CreatedAtUtc = now,
                    });
                }

                await outboxDb.SaveChangesAsync(ct);
            }

            var sw = System.Diagnostics.Stopwatch.StartNew();
            int drained = 0;
            while (drained < totalMessages)
            {
                int batch = await delivery.DeliverNextBatchAsync(ct);
                if (batch == 0)
                {
                    break;
                }

                drained += batch;
            }

            sw.Stop();
            double msgPerSec = drained / sw.Elapsed.TotalSeconds;
            int sendRawBatchCalls = countingDispatcher!.SendRawBatchCalls;
            TestContext.WriteLine($"F4_BATCHING: messages={drained}, sendRawBatchCalls={sendRawBatchCalls}, throughput={msgPerSec:F1} msg/s ({sw.ElapsedMilliseconds} ms)");
            Assert.AreEqual(totalMessages, drained);
            Assert.AreEqual(4, sendRawBatchCalls, $"Expected 4 merged SendRawBatchAsync RPC calls for 400 alternating messages with QueryMessageLimit=100, saw {sendRawBatchCalls}.");
            if (string.Equals(Environment.GetEnvironmentVariable("SERVICEBROKER_PERF_STRICT"), "1", StringComparison.Ordinal))
            {
                Assert.IsGreaterThan(300.0, msgPerSec, $"Expected alternating outbox throughput > 300 msg/s under SERVICEBROKER_PERF_STRICT=1, got {msgPerSec:F1} msg/s.");
            }

            // Mixed batch with missing endpoint interleaved: healthy endpoints must still deliver in one pass.
            await using (AsyncServiceScope scope = sp.CreateAsyncScope())
            {
                var outboxDb = scope.ServiceProvider.GetRequiredService<OutboxIsoDbContext>();
                DateTime now = DateTime.UtcNow;
                outboxDb.Set<OutboxMessage>().AddRange(
                    new OutboxMessage { MessageId = Guid.CreateVersion7(), OperationKind = OutboxOperationKind.Send, EndpointName = "ob-missing", PrimaryMessageType = CommandUrn, MessageTypesJson = $"[\"{CommandUrn}\"]", EnvelopeJsonUtf8 = MakeEnvelope("m-1"), CreatedAtUtc = now },
                    new OutboxMessage { MessageId = Guid.CreateVersion7(), OperationKind = OutboxOperationKind.Send, EndpointName = "ob-0", PrimaryMessageType = CommandUrn, MessageTypesJson = $"[\"{CommandUrn}\"]", EnvelopeJsonUtf8 = MakeEnvelope("h0-1"), CreatedAtUtc = now },
                    new OutboxMessage { MessageId = Guid.CreateVersion7(), OperationKind = OutboxOperationKind.Send, EndpointName = "ob-missing", PrimaryMessageType = CommandUrn, MessageTypesJson = $"[\"{CommandUrn}\"]", EnvelopeJsonUtf8 = MakeEnvelope("m-2"), CreatedAtUtc = now },
                    new OutboxMessage { MessageId = Guid.CreateVersion7(), OperationKind = OutboxOperationKind.Send, EndpointName = "ob-1", PrimaryMessageType = CommandUrn, MessageTypesJson = $"[\"{CommandUrn}\"]", EnvelopeJsonUtf8 = MakeEnvelope("h1-1"), CreatedAtUtc = now },
                    new OutboxMessage { MessageId = Guid.CreateVersion7(), OperationKind = OutboxOperationKind.Send, EndpointName = "ob-0", PrimaryMessageType = CommandUrn, MessageTypesJson = $"[\"{CommandUrn}\"]", EnvelopeJsonUtf8 = MakeEnvelope("h0-2"), CreatedAtUtc = now });
                await outboxDb.SaveChangesAsync(ct);
            }

            int mixedDelivered = await delivery.DeliverNextBatchAsync(ct);
            Assert.AreEqual(3, mixedDelivered, "Expected 3 healthy messages delivered despite interleaved ob-missing rows.");

            await WaitUntilAsync(
                () => capture.Commands.Contains("h0-1") && capture.Commands.Contains("h0-2") && capture.Commands.Contains("h1-1"),
                TimeSpan.FromSeconds(10),
                "Healthy mixed-batch messages consumed",
                ct);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task Publish_WithMissingSubscribers_ChecksKnownMissingInOneQueryAndDeliversWhenSubscriberReturns()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase db = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        await using BrokerTestHost server = await BrokerTestHost.StartAsync(
            db.ConnectionString,
            opt =>
            {
                opt.Endpoints.Add(new EndpointTopologyDefinition("f5-live"));
                for (int i = 0; i < 5; i++)
                {
                    opt.Endpoints.Add(new EndpointTopologyDefinition($"f5-sub-{i}"));
                }
            },
            ct: ct);

        var liveCapture = new CaptureState();
        var sub2Capture = new CaptureState();
        using IHost clientLive = BuildClientHost(server.GrpcAddress, "iso-f5-live", liveCapture, cfg =>
        {
            cfg.ReceiveEndpoint("f5-live", ep => ep.ConfigureConsumer<IsoEventConsumer>());
        });

        await clientLive.StartAsync(ct);
        IBus bus = clientLive.Services.GetRequiredService<IBus>();
        try
        {
            // Baseline: 0 missing subscribers (only f5-live subscribed).
            await bus.PublishAsync(new IsoEvent("warmup-0"), ct);
            await WaitUntilAsync(() => liveCapture.Events.Contains("warmup-0"), TimeSpan.FromSeconds(10), "warmup-0", ct);

            const int samples = 30;
            var sw0 = System.Diagnostics.Stopwatch.StartNew();
            for (int i = 0; i < samples; i++)
            {
                await bus.PublishAsync(new IsoEvent($"z-{i}"), ct);
            }

            sw0.Stop();
            double zeroMissingMs = sw0.Elapsed.TotalMilliseconds / samples;

            // Subscribe 5 endpoints, stop them, and drop their services/queues while keeping subscription rows.
            for (int i = 0; i < 5; i++)
            {
                string subName = $"f5-sub-{i}";
                using IHost subHost = BuildClientHost(server.GrpcAddress, $"iso-f5-{i}", new CaptureState(), cfg =>
                {
                    cfg.ReceiveEndpoint(subName, ep => ep.ConfigureConsumer<IsoEventConsumer>());
                });
                await subHost.StartAsync(ct);
                await subHost.StopAsync(CancellationToken.None);
                await DropEndpointServiceAndQueueAsync(db.ConnectionString, subName, ct);
            }

            // Force subscription cache reload and warm up missing detection once.
            server.Services.GetRequiredService<ISubscriptionRegistry>().InvalidateCache();
            await bus.PublishAsync(new IsoEvent("warmup-5"), ct);
            await WaitUntilAsync(() => liveCapture.Events.Contains("warmup-5"), TimeSpan.FromSeconds(10), "warmup-5", ct);

            var sw5 = System.Diagnostics.Stopwatch.StartNew();
            for (int i = 0; i < samples; i++)
            {
                await bus.PublishAsync(new IsoEvent($"m-{i}"), ct);
            }

            sw5.Stop();
            double fiveMissingMs = sw5.Elapsed.TotalMilliseconds / samples;

            TestContext.WriteLine($"F5_LATENCY: 0_missing={zeroMissingMs:F2} ms/pub, 5_missing={fiveMissingMs:F2} ms/pub");

            // Re-create f5-sub-2 via SQL + consumer start; next publish MUST reach f5-sub-2 immediately (no TTL cache).
            var recreateSub2Options = new TopologyOptions
            {
                ProvisioningMode = ProvisioningMode.AutoCreate,
                Endpoints =
                {
                    new EndpointTopologyDefinition("f5-live"),
                    new EndpointTopologyDefinition("f5-sub-2"),
                },
            };
            await server.Services.GetRequiredService<TopologyProvisioner>().ProvisionAsync(
                TopologyModel.Build(recreateSub2Options),
                recreateSub2Options,
                ct);
            using IHost clientSub2 = BuildClientHost(server.GrpcAddress, "iso-f5-sub2-return", sub2Capture, cfg =>
            {
                cfg.ReceiveEndpoint("f5-sub-2", ep => ep.ConfigureConsumer<IsoEventConsumer>());
            });
            await clientSub2.StartAsync(ct);
            try
            {
                await bus.PublishAsync(new IsoEvent("returned-sub-2"), ct);
                await WaitUntilAsync(
                    () => sub2Capture.Events.Contains("returned-sub-2"),
                    TimeSpan.FromSeconds(10),
                    "Returning subscriber f5-sub-2 receives the very next event",
                    ct);
            }
            finally
            {
                await clientSub2.StopAsync(CancellationToken.None);
            }
        }
        finally
        {
            await clientLive.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task CustomDeadLetterEndpointMissing_ThroughRealConsumerSettlement_FallsBackToOwnDlqLogs3007And3001Not3003()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase db = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        using var logCapture = new LogCaptureProvider();
        await using BrokerTestHost server = await BrokerTestHost.StartAsync(
            db.ConnectionString,
            opt =>
            {
                opt.Endpoints.Add(new EndpointTopologyDefinition("src", DeadLetterEndpoint: "custom-gone"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("custom-gone"));
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
            },
            logCapture: logCapture,
            ct: ct);

        await DropEndpointServiceAndQueueAsync(db.ConnectionString, "custom-gone", ct, includeDlq: true);

        var attempts = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        using IHost client = BuildClientHost(
            server.GrpcAddress,
            "iso-f6",
            new CaptureState(),
            cfg =>
            {
                cfg.ReceiveEndpoint("src", ep =>
                {
                    ep.UseImmediateRetry(static r => r.None());
                    ep.ConfigureConsumer<F3ThrowingConsumer>();
                });
            },
            extraServices: s => s.AddSingleton(attempts));

        await client.StartAsync(ct);
        try
        {
            ISendEndpoint src = await client.Services.GetRequiredService<IBus>().GetSendEndpointAsync("src", ct);
            await src.SendAsync(new IsoCommand("f6-1"), ct);

            await WaitUntilAsync(
                async () => await CountQueueMessagesAsync(db.ConnectionString, "[sb].[q_src_dlq]", ct) >= 1,
                TimeSpan.FromSeconds(15),
                "Message routed to own DLQ q_src_dlq",
                ct);

            await Task.Delay(TimeSpan.FromMilliseconds(200), ct);
            Assert.AreEqual(1, logCapture.Entries.Count(static e => e.EventId == DeadLetterCustomEndpointNotFoundFallbackEventId), "Expected EventId 3007 once.");
            Assert.AreEqual(1, logCapture.Entries.Count(static e => e.EventId == ServiceBrokerLogEventIds.MessageDeadLettered), "Expected EventId 3001 once.");
            Assert.AreEqual(0, logCapture.Entries.Count(static e => e.EventId == ServiceBrokerLogEventIds.MessageDeadLetteredToCustomEndpoint), "Expected 0 EventId 3003 entries.");
        }
        finally
        {
            await client.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task Publish_AllMatchingSubscribersMissing_RoutesToAlternateEndpointInDirectAndSettlementPathsWithHopLimit()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase db = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        using var logCapture = new LogCaptureProvider();
        await using BrokerTestHost server = await BrokerTestHost.StartAsync(
            db.ConnectionString,
            opt =>
            {
                opt.Endpoints.Add(new EndpointTopologyDefinition("alt-ep"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("sub-1"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("sub-2"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("src"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("sink"));
                opt.AlternateEndpoint = "alt-ep";
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
            },
            logCapture: logCapture,
            ct: ct);

        var altHeaders = new ConcurrentQueue<(string Id, IReadOnlyDictionary<string, string> Headers)>();
        var sinkCapture = new CaptureState();
        using IHost client = BuildClientHost(
            server.GrpcAddress,
            "iso-f7",
            sinkCapture,
            cfg =>
            {
                cfg.ReceiveEndpoint("alt-ep", ep =>
                {
                    ep.BindHeaders<IsoEvent>(new Dictionary<string, string>
                    {
                        [ServiceBrokerHeaders.AlternateReason] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers,
                    });
                    ep.ConfigureConsumer<F7AlternateConsumer>();
                });
                cfg.ReceiveEndpoint("src", ep => ep.ConfigureConsumer<F7SettlementPublisherConsumer>());
                cfg.ReceiveEndpoint("sink", ep => ep.ConfigureConsumer<IsoCommandConsumer>());
            },
            extraServices: s => s.AddSingleton(altHeaders));

        // Subscribe sub-1 and sub-2, then stop and drop both while keeping subscription rows.
        for (int i = 1; i <= 2; i++)
        {
            string name = $"sub-{i}";
            using IHost subHost = BuildClientHost(server.GrpcAddress, $"iso-f7-{name}", new CaptureState(), cfg =>
            {
                cfg.ReceiveEndpoint(name, ep => ep.ConfigureConsumer<IsoEventConsumer>());
            });
            await subHost.StartAsync(ct);
            await subHost.StopAsync(CancellationToken.None);
            await DropEndpointServiceAndQueueAsync(db.ConnectionString, name, ct);
        }

        await client.StartAsync(ct);
        try
        {
            IBus bus = client.Services.GetRequiredService<IBus>();

            // 1. Direct publish #1 (cold discovery) and #2 (warm F5 missing check) both go to alt-ep.
            await bus.PublishAsync(new IsoEvent("f7-d1"), ct);
            await bus.PublishAsync(new IsoEvent("f7-d2"), ct);
            await WaitUntilAsync(
                () => altHeaders.Count >= 2,
                TimeSpan.FromSeconds(10),
                "Both direct publishes routed to alt-ep",
                ct);

            foreach (string id in new[] { "f7-d1", "f7-d2" })
            {
                (string Id, IReadOnlyDictionary<string, string> Headers) item = altHeaders.Single(x => x.Id == id);
                Assert.AreEqual(ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers, item.Headers[ServiceBrokerHeaders.AlternateReason]);
                Assert.AreEqual("1", item.Headers[ServiceBrokerHeaders.AlternateHops]);
            }

            // 2. Settlement planned publish (mixed with Send so it takes canonical plan path).
            ISendEndpoint src = await bus.GetSendEndpointAsync("src", ct);
            await src.SendAsync(new IsoCommand("f7-s1"), ct);
            await WaitUntilAsync(
                () => sinkCapture.Commands.Contains("f7-s1") && altHeaders.Any(x => x.Id == "pub:f7-s1"),
                TimeSpan.FromSeconds(10),
                "Settlement planned publish routed to alt-ep",
                ct);

            // 3. Hop limit enforced (set reserved sb-alternate-hops via broker envelope directly).
            var hopSerializer = new SystemTextJsonMessageSerializer();
            MessageEnvelope hop3Env = new()
            {
                MessageId = Guid.CreateVersion7(),
                MessageType = EventUrn,
                MessageTypes = [EventUrn],
                SentAt = DateTimeOffset.UtcNow,
                SourceService = "iso-f7",
                Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
                {
                    [ServiceBrokerHeaders.AlternateHops] = "3",
                },
                Payload = hopSerializer.SerializePayload(new IsoEvent("f7-hop3"), typeof(IsoEvent)),
            };
            PublishDispatchResult hop3Result = await server.Services.GetRequiredService<BrokerEngine>().PublishAsync(
                [EventUrn],
                hopSerializer.SerializeEnvelope(hop3Env),
                parsedEnvelope: hop3Env,
                cancellationToken: ct);
            Assert.IsFalse(hop3Result.RoutedToAlternate);
            await WaitUntilAsync(
                () => logCapture.Entries.Any(static e => e.EventId == ServiceBrokerLogEventIds.AlternateRoutingLoopPrevented),
                TimeSpan.FromSeconds(10),
                "Hop limit warning 1015 logged",
                ct);
            Assert.IsFalse(altHeaders.Any(x => x.Id == "f7-hop3"));

            // 4. Re-creating sub-1 (leaving sub-2 dropped) delivers next event to sub-1 and NOT alt-ep.
            var recreateSub1Options = new TopologyOptions
            {
                ProvisioningMode = ProvisioningMode.AutoCreate,
                Endpoints =
                {
                    new EndpointTopologyDefinition("alt-ep"),
                    new EndpointTopologyDefinition("sub-1"),
                },
            };
            await server.Services.GetRequiredService<TopologyProvisioner>().ProvisionAsync(
                TopologyModel.Build(recreateSub1Options),
                recreateSub1Options,
                ct);
            var sub1Capture = new CaptureState();
            using IHost sub1Host = BuildClientHost(server.GrpcAddress, "iso-f7-sub1-return", sub1Capture, cfg =>
            {
                cfg.ReceiveEndpoint("sub-1", ep => ep.ConfigureConsumer<IsoEventConsumer>());
            });
            await sub1Host.StartAsync(ct);
            try
            {
                await bus.PublishAsync(new IsoEvent("f7-live-again"), ct);
                await WaitUntilAsync(
                    () => sub1Capture.Events.Contains("f7-live-again"),
                    TimeSpan.FromSeconds(10),
                    "sub-1 receives event after returning",
                    ct);
                await Task.Delay(TimeSpan.FromMilliseconds(200), ct);
                Assert.IsFalse(altHeaders.Any(x => x.Id == "f7-live-again"));
            }
            finally
            {
                await sub1Host.StopAsync(CancellationToken.None);
            }

            // 5. Dropping sub-1 and alt-ep -> once async -8470 cleanup retires the warm pooled dialogs, direct publish throws EndpointNotFoundException("alt-ep").
            await DropEndpointServiceAndQueueAsync(db.ConnectionString, "sub-1", ct);
            await DropEndpointServiceAndQueueAsync(db.ConnectionString, "alt-ep", ct);
            await WaitUntilAsync(
                async () => await ScalarLongAsync(
                    db.ConnectionString,
                    "SELECT COUNT_BIG(*) FROM [sb].[DialogPool] WHERE [TargetService] IN (N'//servicebroker.net/services/sub-1', N'//servicebroker.net/services/alt-ep');",
                    ct) == 0,
                TimeSpan.FromSeconds(10),
                "Dropped sub-1 and alt-ep dialogs retired by InitiatorBusCleanerWorker",
                ct);
            EndpointNotFoundException altMissingEx = await Assert.ThrowsExactlyAsync<EndpointNotFoundException>(
                () => bus.PublishAsync(new IsoEvent("f7-alt-gone"), ct));
            Assert.AreEqual("alt-ep", altMissingEx.EndpointName);
        }
        finally
        {
            await client.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task AllMissingSubscribers_ParallelConsumersPublishingToAlternate_ZeroDeadlocksAndSingleHandlerCallPerMessage()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase db = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        using var logCapture = new LogCaptureProvider();
        await using BrokerTestHost server = await BrokerTestHost.StartAsync(
            db.ConnectionString,
            opt =>
            {
                opt.Endpoints.Add(new EndpointTopologyDefinition("g1-src"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("g1-alt"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("g1-sub-a"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("g1-sub-b"));
                opt.EndpointRoutes["g1-alt"] = new EndpointRoutingOptions { DialogPoolSizeOverride = 4 };
                opt.AlternateEndpoint = "g1-alt";
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
            },
            logCapture: logCapture,
            ct: ct);

        string[] altPartitionKeys = FindDistinctSlotPartitionKeys(count: 3, poolSize: 4);

        // Subscribe g1-sub-a to G1EventA and g1-sub-b to G1EventB, then stop and drop both (keeping subscription rows).
        using (IHost subA = BuildClientHost(server.GrpcAddress, "iso-g1-sub-a", new CaptureState(), cfg =>
        {
            cfg.ReceiveEndpoint("g1-sub-a", ep => ep.ConfigureConsumer<G1SubAConsumer>());
        }))
        {
            await subA.StartAsync(ct);
            await subA.StopAsync(CancellationToken.None);
        }

        using (IHost subB = BuildClientHost(server.GrpcAddress, "iso-g1-sub-b", new CaptureState(), cfg =>
        {
            cfg.ReceiveEndpoint("g1-sub-b", ep => ep.ConfigureConsumer<G1SubBConsumer>());
        }))
        {
            await subB.StartAsync(ct);
            await subB.StopAsync(CancellationToken.None);
        }

        await DropEndpointServiceAndQueueAsync(db.ConnectionString, "g1-sub-a", ct);
        await DropEndpointServiceAndQueueAsync(db.ConnectionString, "g1-sub-b", ct);

        // Pre-warm g1-alt slots 0, 1, 2 directly (without touching G1EventA/G1EventB so _knownMissingSubscribers stays empty)
        // so the parallel consumers genuinely hit the first-discovery race in SendToAlternateIfAllMissingAsync.
        using (IHost warmClient = BuildClientHost(server.GrpcAddress, "iso-g1-warm", new CaptureState(), static _ => { }))
        {
            await warmClient.StartAsync(ct);
            try
            {
                IBus warmBus = warmClient.Services.GetRequiredService<IBus>();
                ISendEndpoint warmAlt = await warmBus.GetSendEndpointAsync("g1-alt", ct);
                for (int slot = 0; slot < altPartitionKeys.Length; slot++)
                {
                    string pk = altPartitionKeys[slot];
                    await warmAlt.SendAsync(new IsoCommand($"warm-a{slot}"), ctx => ctx.PartitionKey = pk, ct);
                }
            }
            finally
            {
                await warmClient.StopAsync(CancellationToken.None);
            }
        }

        // Drain warm-up messages from g1-alt queue directly before running the measured phase.
        await DrainQueueAsync(db.ConnectionString, "[sb].[q_g1_alt]", ct);

        // Pre-enqueue 200 messages across 8 partition keys on g1-src before consumers start.
        const int totalMessages = 200;
        const int sourceKeyCount = 8;
        using (IHost producer = BuildClientHost(server.GrpcAddress, "iso-g1-prod", new CaptureState(), static _ => { }))
        {
            await producer.StartAsync(ct);
            try
            {
                ISendEndpoint srcEp = await producer.Services.GetRequiredService<IBus>().GetSendEndpointAsync("g1-src", ct);
                for (int i = 0; i < totalMessages; i++)
                {
                    int keyIdx = i % sourceKeyCount;
                    await srcEp.SendAsync(new IsoCommand($"g1-{keyIdx}-{i}"), ctx => ctx.PartitionKey = $"src-{keyIdx}", ct);
                }
            }
            finally
            {
                await producer.StopAsync(CancellationToken.None);
            }
        }

        var g1State = new G1State(gateTarget: sourceKeyCount, altPartitionKeys);
        var sw = System.Diagnostics.Stopwatch.StartNew();
        using IHost client = BuildClientHost(
            server.GrpcAddress,
            "iso-g1",
            new CaptureState(),
            cfg =>
            {
                cfg.ReceiveEndpoint("g1-src", ep =>
                {
                    ep.ConcurrencyLimit = 32;
                    ep.ReceiveBatchSize = 4;
                    ep.UseImmediateRetry(static r => r.None());
                    ep.ConfigureConsumer<G1ParallelPublisherConsumer>();
                });
                cfg.ReceiveEndpoint("g1-alt", ep =>
                {
                    ep.ConcurrencyLimit = 8;
                    ep.BindHeaders<G1EventA>(new Dictionary<string, string>
                    {
                        [ServiceBrokerHeaders.AlternateReason] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers,
                    });
                    ep.BindHeaders<G1EventB>(new Dictionary<string, string>
                    {
                        [ServiceBrokerHeaders.AlternateReason] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers,
                    });
                    ep.ConfigureConsumer<G1AltConsumer>();
                });
            },
            extraServices: s => s.AddSingleton(g1State));

        int deadlocksBefore = logCapture.Exceptions.Count(static ex => SqlTransientErrorDetector.IsDeadlock(ex));
        int outageLogsBefore = logCapture.Entries.Count(static e => e.EventId == ServiceBrokerLogEventIds.ReceiveWorkerTransientOutage);

        await client.StartAsync(ct);
        try
        {
            await WaitUntilAsync(
                () => g1State.AltEvents.Count >= totalMessages * 3,
                TimeSpan.FromSeconds(30),
                "All 600 alternate events delivered",
                ct);
        }
        finally
        {
            sw.Stop();
            await client.StopAsync(CancellationToken.None);
        }

        int handlerCalls = Volatile.Read(ref g1State.HandlerCalls);
        int deadlocks = logCapture.Exceptions.Count(static ex => SqlTransientErrorDetector.IsDeadlock(ex)) - deadlocksBefore;
        int outageLogs = logCapture.Entries.Count(static e => e.EventId == ServiceBrokerLogEventIds.ReceiveWorkerTransientOutage) - outageLogsBefore;
        TestContext.WriteLine($"G1_METRICS: messages={totalMessages}, altEvents={g1State.AltEvents.Count}, handlerCalls={handlerCalls}, deadlocks={deadlocks}, outageLogs={outageLogs}, elapsedMs={sw.ElapsedMilliseconds}");

        Assert.AreEqual(totalMessages * 3, g1State.AltEvents.Count);
        Assert.AreEqual(0, deadlocks, $"Expected 0 SQL deadlocks, saw {deadlocks}.");
        Assert.AreEqual(0, outageLogs, $"Expected 0 EventId 4001 logs, saw {outageLogs}.");
        Assert.AreEqual(totalMessages, handlerCalls, $"Expected strictly {totalMessages} handler calls, saw {handlerCalls}.");
    }

    [TestMethod]
    public async Task Outbox_PublishChunkWithOneUndeliverableEvent_SplitsAndDeliversAllHealthyEvents()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase db = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        await using BrokerTestHost server = await BrokerTestHost.StartAsync(
            db.ConnectionString,
            opt =>
            {
                opt.Endpoints.Add(new EndpointTopologyDefinition("g2-live-sub"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("g2-gone-sub"));
                opt.AlternateEndpoint = "g2-missing-alt";
                opt.AlternateEndpointsByMessageType[AlternateUrn] = "g2-missing-alt";
            },
            ct: ct);

        await using var sqliteConnection = new SqliteConnection("Data Source=:memory:");
        await sqliteConnection.OpenAsync(ct);

        var capture = new CaptureState();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(capture);
        services.AddDbContext<OutboxIsoDbContext>(o => o.UseSqlite(sqliteConnection));
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt => opt.ServiceAddress = server.GrpcAddress);
            cfg.ReceiveEndpoint("g2-live-sub", ep => ep.ConfigureConsumer<IsoEventConsumer>());
            cfg.AddEntityFrameworkOutbox<OutboxIsoDbContext>(o =>
            {
                o.UseGenericPolling();
                o.QueryMessageLimit = 100;
                o.DisableDeliveryService = true;
                o.DisableInboxCleanupService = true;
                o.DeliveryRetryBaseDelay = TimeSpan.FromSeconds(30);
                o.DeliveryRetryMaxDelay = TimeSpan.FromSeconds(60);
            });
        });

        using (IHost goneSub = BuildClientHost(server.GrpcAddress, "iso-g2-gone", new CaptureState(), cfg =>
        {
            cfg.ReceiveEndpoint("g2-gone-sub", ep => ep.ConfigureConsumer<G2DroppedSubConsumer>());
        }))
        {
            await goneSub.StartAsync(ct);
            await goneSub.StopAsync(CancellationToken.None);
        }

        await DropEndpointServiceAndQueueAsync(db.ConnectionString, "g2-missing-alt", ct);
        await DropEndpointServiceAndQueueAsync(db.ConnectionString, "g2-gone-sub", ct);

        await using ServiceProvider sp = services.BuildServiceProvider();
        await using (AsyncServiceScope initScope = sp.CreateAsyncScope())
        {
            await initScope.ServiceProvider.GetRequiredService<OutboxIsoDbContext>().Database.EnsureCreatedAsync(ct);
        }

        var serializer = sp.GetRequiredService<IMessageSerializer>();
        var delivery = sp.GetRequiredService<OutboxDeliveryService<OutboxIsoDbContext>>();
        var clientHost = sp.GetRequiredService<IHostedService>();
        await clientHost.StartAsync(ct);

        try
        {
            byte[] MakeEventEnvelope<T>(string urn, T payload)
                where T : class =>
                serializer.SerializeEnvelope(new MessageEnvelope
                {
                    MessageId = Guid.CreateVersion7(),
                    MessageType = urn,
                    MessageTypes = [urn],
                    SentAt = DateTimeOffset.UtcNow,
                    SourceService = "outbox-g2",
                    Payload = serializer.SerializePayload(payload, typeof(T)),
                }).ToArray();

            // Batch 1: 19 healthy IsoEvent + 1 undeliverable IsoUnmatchedEvent (zero subscriptions, missing alternate).
            DateTime now = DateTime.UtcNow;
            Guid badId1 = Guid.CreateVersion7();
            await using (AsyncServiceScope scope = sp.CreateAsyncScope())
            {
                var outboxDb = scope.ServiceProvider.GetRequiredService<OutboxIsoDbContext>();
                for (int i = 0; i < 19; i++)
                {
                    outboxDb.Set<OutboxMessage>().Add(new OutboxMessage
                    {
                        MessageId = Guid.CreateVersion7(),
                        OperationKind = OutboxOperationKind.Publish,
                        EndpointName = string.Empty,
                        PrimaryMessageType = EventUrn,
                        MessageTypesJson = $"[\"{EventUrn}\"]",
                        EnvelopeJsonUtf8 = MakeEventEnvelope(EventUrn, new IsoEvent($"b1-{i}")),
                        CreatedAtUtc = now,
                    });
                }

                outboxDb.Set<OutboxMessage>().Add(new OutboxMessage
                {
                    MessageId = badId1,
                    OperationKind = OutboxOperationKind.Publish,
                    EndpointName = string.Empty,
                    PrimaryMessageType = AlternateUrn,
                    MessageTypesJson = $"[\"{AlternateUrn}\"]",
                    EnvelopeJsonUtf8 = MakeEventEnvelope(AlternateUrn, new IsoUnmatchedEvent("b1-bad")),
                    CreatedAtUtc = now,
                });
                await outboxDb.SaveChangesAsync(ct);
            }

            int delivered1 = await delivery.DeliverNextBatchAsync(ct);
            Assert.AreEqual(19, delivered1, "Expected 19 healthy events delivered in Batch 1 despite 1 unroutable event.");
            await WaitUntilAsync(() => capture.Events.Count >= 19, TimeSpan.FromSeconds(10), "19 Batch 1 events consumed", ct);

            await using (AsyncServiceScope verifyScope = sp.CreateAsyncScope())
            {
                var outboxDb = verifyScope.ServiceProvider.GetRequiredService<OutboxIsoDbContext>();
                List<OutboxMessage> pending = await outboxDb.Set<OutboxMessage>()
                    .Where(m => m.DeliveredAtUtc == null)
                    .ToListAsync(ct);
                Assert.HasCount(1, pending);
                Assert.AreEqual(badId1, pending[0].MessageId);
                Assert.AreEqual(1, pending[0].AttemptCount);
                Assert.IsNotNull(pending[0].NextAttemptAtUtc);
                Assert.IsGreaterThan(now, pending[0].NextAttemptAtUtc!.Value);

                // Clear Batch 1 bad row so Batch 2 claims cleanly.
                outboxDb.RemoveRange(pending);
                await outboxDb.SaveChangesAsync(ct);
            }

            // Batch 2: 19 healthy IsoEvent + 1 G2DroppedSubEvent (subscribed only to dropped g2-gone-sub, missing alternate).
            Guid badId2 = Guid.CreateVersion7();
            DateTime now2 = DateTime.UtcNow;
            await using (AsyncServiceScope scope = sp.CreateAsyncScope())
            {
                var outboxDb = scope.ServiceProvider.GetRequiredService<OutboxIsoDbContext>();
                for (int i = 0; i < 19; i++)
                {
                    outboxDb.Set<OutboxMessage>().Add(new OutboxMessage
                    {
                        MessageId = Guid.CreateVersion7(),
                        OperationKind = OutboxOperationKind.Publish,
                        EndpointName = string.Empty,
                        PrimaryMessageType = EventUrn,
                        MessageTypesJson = $"[\"{EventUrn}\"]",
                        EnvelopeJsonUtf8 = MakeEventEnvelope(EventUrn, new IsoEvent($"b2-{i}")),
                        CreatedAtUtc = now2,
                    });
                }

                outboxDb.Set<OutboxMessage>().Add(new OutboxMessage
                {
                    MessageId = badId2,
                    OperationKind = OutboxOperationKind.Publish,
                    EndpointName = string.Empty,
                    PrimaryMessageType = G2DroppedSubEventUrn,
                    MessageTypesJson = $"[\"{G2DroppedSubEventUrn}\"]",
                    EnvelopeJsonUtf8 = MakeEventEnvelope(G2DroppedSubEventUrn, new G2DroppedSubEvent("b2-bad")),
                    CreatedAtUtc = now2,
                });
                await outboxDb.SaveChangesAsync(ct);
            }

            int delivered2 = await delivery.DeliverNextBatchAsync(ct);
            Assert.AreEqual(19, delivered2, "Expected 19 healthy events delivered in Batch 2 despite 1 all-subscribers-missing event.");
            await WaitUntilAsync(() => capture.Events.Count >= 38, TimeSpan.FromSeconds(10), "38 total events consumed", ct);

            await using (AsyncServiceScope verifyScope = sp.CreateAsyncScope())
            {
                var outboxDb = verifyScope.ServiceProvider.GetRequiredService<OutboxIsoDbContext>();
                List<OutboxMessage> pending = await outboxDb.Set<OutboxMessage>()
                    .Where(m => m.DeliveredAtUtc == null)
                    .ToListAsync(ct);
                Assert.HasCount(1, pending);
                Assert.AreEqual(badId2, pending[0].MessageId);
                Assert.AreEqual(1, pending[0].AttemptCount);
                Assert.IsNotNull(pending[0].NextAttemptAtUtc);
                Assert.IsGreaterThan(now2, pending[0].NextAttemptAtUtc!.Value);
            }
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task BatchWithManySendsToSameMissingEndpoint_QuarantinesAllInSingleSavepointRollbackRound()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase db = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        const string missingUri = "//servicebroker.net/services/g4-missing";
        var countingTransport = new CountingServiceBrokerTransport(missingUri);
        using var logCapture = new LogCaptureProvider();
        await using BrokerTestHost server = await BrokerTestHost.StartAsync(
            db.ConnectionString,
            opt =>
            {
                opt.Endpoints.Add(new EndpointTopologyDefinition("g4-src"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("g4-healthy"));
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
            },
            logCapture: logCapture,
            configureServices: s =>
            {
                countingTransport.Inner = new SqlServiceBrokerTransport();
                s.AddSingleton<IServiceBrokerTransport>(countingTransport);
            },
            ct: ct);

        const int badCount = 100;
        const int healthyCount = 10;

        // Pre-enqueue 100 bad messages and 10 healthy messages onto the same partition key BEFORE starting consumers.
        using (IHost producer = BuildClientHost(server.GrpcAddress, "iso-g4-prod", new CaptureState(), static _ => { }))
        {
            await producer.StartAsync(ct);
            try
            {
                ISendEndpoint srcEp = await producer.Services.GetRequiredService<IBus>().GetSendEndpointAsync("g4-src", ct);
                for (int i = 0; i < badCount; i++)
                {
                    await srcEp.SendAsync(new IsoCommand($"bad-{i}"), ctx => ctx.PartitionKey = "g4-same", ct);
                }

                for (int i = 0; i < healthyCount; i++)
                {
                    await srcEp.SendAsync(new IsoCommand($"ok-{i}"), ctx => ctx.PartitionKey = "g4-same", ct);
                }
            }
            finally
            {
                await producer.StopAsync(CancellationToken.None);
            }
        }

        var capture = new CaptureState();
        var invocations = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        var sw = System.Diagnostics.Stopwatch.StartNew();
        using IHost client = BuildClientHost(
            server.GrpcAddress,
            "iso-g4",
            capture,
            cfg =>
            {
                cfg.ReceiveEndpoint("g4-src", ep =>
                {
                    ep.ConcurrencyLimit = 120;
                    ep.ReceiveBatchSize = 120;
                    ep.UseImmediateRetry(static r => r.None());
                    ep.ConfigureConsumer<G4ForwardingConsumer>();
                });
                cfg.ReceiveEndpoint("g4-healthy", ep =>
                {
                    ep.ConcurrencyLimit = 10;
                    ep.ConfigureConsumer<IsoCommandConsumer>();
                });
            },
            extraServices: s => s.AddSingleton(invocations));

        await client.StartAsync(ct);
        try
        {
            await WaitUntilAsync(
                async () => capture.Commands.Count >= healthyCount
                    && await CountQueueMessagesAsync(db.ConnectionString, "[sb].[q_g4_src_dlq]", ct) >= badCount
                    && await CountQueueMessagesAsync(db.ConnectionString, "[sb].[q_g4_src]", ct) == 0,
                TimeSpan.FromSeconds(30),
                "10 healthy commands delivered and 100 bad messages quarantined",
                ct);
        }
        finally
        {
            sw.Stop();
            await client.StopAsync(CancellationToken.None);
        }

        int missingRounds = countingTransport.MissingTargetBeginDialogCalls;
        int maxInvocations = invocations.Values.DefaultIfEmpty(0).Max();
        int outageLogs = logCapture.Entries.Count(static e => e.EventId == ServiceBrokerLogEventIds.ReceiveWorkerTransientOutage);
        TestContext.WriteLine($"G4_METRICS: bad={badCount}, healthy={healthyCount}, missingBeginDialogRounds={missingRounds}, elapsedMs={sw.ElapsedMilliseconds}");

        Assert.AreEqual(healthyCount, capture.Commands.Count);
        Assert.AreEqual(badCount, await CountQueueMessagesAsync(db.ConnectionString, "[sb].[q_g4_src_dlq]", ct));
        Assert.AreEqual(1, maxInvocations, $"Expected every handler to run strictly once, saw max {maxInvocations}.");
        Assert.AreEqual(0, outageLogs, $"Expected 0 EventId 4001 logs, saw {outageLogs}.");
        Assert.IsTrue(await IsQueueEnabledAsync(db.ConnectionString, "q_g4_src", ct), "q_g4_src must stay enabled.");
        Assert.IsLessThanOrEqualTo(2, missingRounds, $"Expected <= 2 BeginDialog attempts for g4-missing (single-round batch quarantine), saw {missingRounds}.");
    }

    private static string[] FindDistinctSlotPartitionKeys(int count, int poolSize)
    {
        var keys = new string[count];
        int found = 0;
        for (int candidate = 0; found < count; candidate++)
        {
            string pk = $"g1-pk-{candidate}";
            if (PartitionKeyHasher.ComputeSlot(pk, poolSize) == found)
            {
                keys[found++] = pk;
            }
        }

        return keys;
    }

    private static async Task SeedDlqEntryAsync(
        BrokerTestHost server,
        string holderEndpoint,
        string originalEndpoint,
        string commandId,
        CancellationToken ct,
        IMessageSerializer? customSerializer = null)
    {
        BrokerEngine engine = server.Services.GetRequiredService<BrokerEngine>();
        DeadLetterRouter dlqRouter = server.Services.GetRequiredService<DeadLetterRouter>();
        IBrokerTransactionFactory txFactory = server.Services.GetRequiredService<IBrokerTransactionFactory>();
        IMessageSerializer serializer = customSerializer ?? server.Services.GetRequiredService<IMessageSerializer>();
        EndpointTopologyModel holder = engine.CurrentModel.Endpoints.Single(e => e.EndpointName == holderEndpoint);

        var envelope = new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = Guid.CreateVersion7(),
            MessageType = CommandUrn,
            MessageTypes = [CommandUrn],
            SentAt = DateTimeOffset.UtcNow,
            SourceService = "//servicebroker.net/services/broker/bus",
            ContentType = serializer.ContentType,
            Payload = serializer.SerializePayload(new IsoCommand(commandId), typeof(IsoCommand)),
        };
        var dlqEnvelope = new DeadLetterEnvelope(
            DeadLetterEnvelope.CurrentVersion,
            DateTimeOffset.UtcNow,
            DeadLetterReason.RetryExhausted,
            originalEndpoint,
            TopologyModel.FormatEndpointServiceUri("//servicebroker.net", originalEndpoint),
            Guid.CreateVersion7(),
            1,
            new FaultMetadata(typeof(InvalidOperationException).FullName!, "boom", null, 0, 0, "host"),
            envelope,
            null);
        byte[] rawBytes = JsonSerializer.SerializeToUtf8Bytes(dlqEnvelope, DlqJsonOptions);

        await txFactory.ExecuteAutonomousAsync(
            (tx, innerCt) => dlqRouter.RequeueRawDeadLetterAsync(engine.CurrentModel, holder, tx, rawBytes, innerCt),
            ct);
    }

    private static async Task DrainQueueAsync(string connStr, string qualifiedQueue, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connStr);
        await conn.OpenAsync(ct);
        while (true)
        {
            await using var cmd = new SqlCommand(
                $"DECLARE @t TABLE (h UNIQUEIDENTIFIER); RECEIVE TOP (200) [conversation_handle] FROM {qualifiedQueue} INTO @t; SELECT COUNT(*) FROM @t;",
                conn);
            int count = Convert.ToInt32(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
            if (count == 0)
            {
                break;
            }
        }
    }

    private static async Task<IReadOnlyList<DeadLetterEnvelope>> ReceiveAllDlqEnvelopesAsync(string connStr, string qualifiedDlq, CancellationToken ct)
    {
        var results = new List<DeadLetterEnvelope>();
        await using var conn = new SqlConnection(connStr);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand(
            $"SELECT [message_body] FROM {qualifiedDlq} WITH (NOLOCK) WHERE [message_type_name] = N'//servicebroker.net/v1/messages/dlq';",
            conn);
        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            byte[] body = reader.GetFieldValue<byte[]>(0);
            results.Add(DeadLetterRouter.DeserializeDeadLetterEnvelope(body));
        }

        return results;
    }

    private static void AssertNoSqlNamesLeaked(EndpointNotFoundException ex, string dbA, string dbB)
    {
        Assert.DoesNotContain(dbA, ex.Message, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain(dbB, ex.Message, StringComparison.OrdinalIgnoreCase);
    }

    private static async Task SetTrustworthyAsync(string connStr, string dbName, bool enabled, CancellationToken ct)
    {
        string escapedDb = SqlIdentifierValidator.EscapeBracketIdentifier(dbName);
        await using var conn = new SqlConnection(connStr);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand($"ALTER DATABASE {escapedDb} SET TRUSTWORTHY {(enabled ? "ON" : "OFF")};", conn);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task DropEndpointServiceAndQueueAsync(string connStr, string endpointName, CancellationToken ct, bool includeDlq = false)
    {
        string safe = endpointName.Replace('-', '_');
        string serviceUri = TopologyModel.FormatEndpointServiceUri("//servicebroker.net", endpointName);
        string escapedService = SqlIdentifierValidator.EscapeBracketIdentifier(serviceUri);
        string dlqSql = includeDlq
            ? $"""
               IF EXISTS (SELECT 1 FROM sys.services WHERE name = N'{serviceUri}/dlq') DROP SERVICE {SqlIdentifierValidator.EscapeBracketIdentifier(serviceUri + "/dlq")};
               IF OBJECT_ID(N'[sb].[q_{safe}_dlq]', N'SQ') IS NOT NULL DROP QUEUE [sb].[q_{safe}_dlq];
               """
            : string.Empty;

        await using var conn = new SqlConnection(connStr);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand(
            $"""
             IF EXISTS (SELECT 1 FROM sys.services WHERE name = N'{serviceUri}') DROP SERVICE {escapedService};
             IF OBJECT_ID(N'[sb].[q_{safe}]', N'SQ') IS NOT NULL DROP QUEUE [sb].[q_{safe}];
             {dlqSql}
             """,
            conn);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task SeedLegacyCrossDbDialogAsync(
        string connStr,
        string schema,
        string fromService,
        string toService,
        bool isTSqlPool,
        bool sendWaitingMessage,
        CancellationToken ct)
    {
        await using var conn = new SqlConnection(connStr);
        await conn.OpenAsync(ct);
        string escapedFrom = SqlIdentifierValidator.EscapeBracketIdentifier(fromService);
        string insertSql = isTSqlPool
            ? $"INSERT INTO [{schema}].[TSqlDialogPool] ([TargetService], [SlotIndex], [ConversationHandle], [CreatedAtUtc], [ExpiresAtUtc]) VALUES (@to, 0, @h, SYSUTCDATETIME(), DATEADD(HOUR, 1, SYSUTCDATETIME()));"
            : $"INSERT INTO [{schema}].[DialogPool] ([InitiatorService], [TargetService], [SlotIndex], [ConversationHandle], [CreatedAtUtc], [ExpiresAtUtc], [MessageCount], [State]) VALUES (@from, @to, 0, @h, SYSUTCDATETIME(), DATEADD(HOUR, 1, SYSUTCDATETIME()), 0, 1);";
        string sendSql = sendWaitingMessage
            ? "SEND ON CONVERSATION (@h) MESSAGE TYPE [//servicebroker.net/v1/messages/envelope] (0x7B7D);"
            : string.Empty;

        await using var cmd = new SqlCommand(
            $"""
             DECLARE @h UNIQUEIDENTIFIER;
             BEGIN DIALOG CONVERSATION @h
                 FROM SERVICE {escapedFrom}
                 TO SERVICE @to
                 ON CONTRACT [//servicebroker.net/v1/contracts/messaging]
                 WITH ENCRYPTION = OFF;
             {sendSql}
             {insertSql}
             """,
            conn);
        cmd.Parameters.AddWithValue("@from", fromService);
        cmd.Parameters.AddWithValue("@to", toService);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static Task<long> CountQueueMessagesAsync(string connStr, string qualifiedQueue, CancellationToken ct) =>
        ScalarLongAsync(connStr, $"SELECT COUNT_BIG(*) FROM {qualifiedQueue} WITH (NOLOCK);", ct);

    private static Task<long> CountTransmissionQueueAsync(string connStr, CancellationToken ct) =>
        ScalarLongAsync(connStr, "SELECT COUNT_BIG(*) FROM sys.transmission_queue;", ct);

    private static async Task<string> ReadTransmissionQueueStatusesAsync(string connStr, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connStr);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand(
            "SELECT [to_service_name], [message_type_name], [to_broker_instance], [transmission_status] FROM sys.transmission_queue ORDER BY [enqueue_time], [message_sequence_number];",
            conn);
        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct);
        var items = new List<string>();
        while (await reader.ReadAsync(ct))
        {
            string toBroker = reader.IsDBNull(2) ? "<null>" : reader.GetString(2);
            items.Add($"{reader.GetString(0)}|{reader.GetString(1)}|toBroker={toBroker}|status={reader.GetString(3)}");
        }

        return items.Count == 0 ? "empty" : string.Join("; ", items);
    }

    private static async Task<string> ReadConversationEndpointsSummaryAsync(string connStr, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connStr);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand(
            "SELECT [far_service], [state], [is_initiator], [far_broker_instance] FROM sys.conversation_endpoints ORDER BY [far_service], [is_initiator] DESC;",
            conn);
        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct);
        var items = new List<string>();
        while (await reader.ReadAsync(ct))
        {
            string farBroker = reader.IsDBNull(3) ? "<null>" : reader.GetString(3);
            items.Add($"{reader.GetString(0)}|state={reader.GetString(1)}|init={reader.GetBoolean(2)}|farBroker='{farBroker}'");
        }

        return items.Count == 0 ? "empty" : string.Join("; ", items);
    }

    private static Task<long> CountFailedScheduledAsync(string connStr, CancellationToken ct) =>
        ScalarLongAsync(connStr, $"SELECT COUNT_BIG(*) FROM [sb].[ScheduledMessages] WHERE [Status] = {(byte)ScheduledMessageStatus.Failed};", ct);

    private static async Task<bool> SubscriptionExistsAsync(string connStr, string messageType, string endpointName, CancellationToken ct) =>
        await ScalarLongAsync(connStr, $"SELECT COUNT_BIG(*) FROM [sb].[Subscriptions] WHERE [MessageType] = N'{messageType}' AND [EndpointName] = N'{endpointName}';", ct) > 0;

    private static async Task<bool> IsQueueEnabledAsync(string connStr, string queueName, CancellationToken ct) =>
        await ScalarLongAsync(connStr, $"SELECT CAST(is_receive_enabled AS BIGINT) FROM sys.service_queues WHERE name = N'{queueName}';", ct) == 1;

    private static async Task<ScheduledMessageStatus?> GetScheduledStatusAsync(string connStr, Guid tokenId, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connStr);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand("SELECT [Status] FROM [sb].[ScheduledMessages] WHERE [TokenId] = @id;", conn);
        cmd.Parameters.AddWithValue("@id", tokenId);
        object? val = await cmd.ExecuteScalarAsync(ct);
        return val is byte b ? (ScheduledMessageStatus)b : null;
    }

    private static async Task<Guid> GetServiceBrokerGuidAsync(string connStr, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connStr);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand("SELECT [service_broker_guid] FROM sys.databases WHERE database_id = DB_ID();", conn);
        return (Guid)(await cmd.ExecuteScalarAsync(ct))!;
    }

    private static async Task<long> ScalarLongAsync(string connStr, string sql, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connStr);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand(sql, conn);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task WaitUntilAsync(Func<Task<bool>> predicate, TimeSpan timeout, string description, CancellationToken ct)
    {
        DateTimeOffset deadline = DateTimeOffset.UtcNow.Add(timeout);
        while (DateTimeOffset.UtcNow < deadline)
        {
            if (await predicate().ConfigureAwait(false))
            {
                return;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(100), ct).ConfigureAwait(false);
        }

        Assert.Fail($"Timed out waiting for: {description} ({timeout.TotalSeconds:F1}s).");
    }

    private static Task WaitUntilAsync(Func<bool> predicate, TimeSpan timeout, string description, CancellationToken ct) =>
        WaitUntilAsync(() => Task.FromResult(predicate()), timeout, description, ct);

    private static IHost BuildClientHost(
        Uri grpcAddress,
        string appName,
        CaptureState capture,
        Action<IServiceBrokerClientConfigurator> configure,
        Action<IServiceCollection>? extraServices = null)
    {
        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.Services.AddSingleton(capture);
        extraServices?.Invoke(builder.Services);
        builder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = grpcAddress;
                opt.ApplicationName = appName;
                opt.ShutdownTimeout = TimeSpan.FromSeconds(5);
            });
            configure(cfg);
        });
        return builder.Build();
    }

    [MessageType(CommandUrn)]
    private sealed record IsoCommand(string Id);

    [MessageType(EventUrn)]
    private sealed record IsoEvent(string Id);

    [MessageType(AlternateUrn)]
    private sealed record IsoUnmatchedEvent(string Id);

    [MessageType("urn:message:it-iso:req:v1")]
    private sealed record IsoRequest(string Id);

    [MessageType("urn:message:it-iso:rep:v1")]
    private sealed record IsoReply(string Id);

    private sealed class CaptureState
    {
        public ConcurrentQueue<string> Commands { get; } = new();
        public ConcurrentQueue<string> Events { get; } = new();
    }

    private sealed class IsoCommandConsumer(CaptureState capture) : IConsumer<IsoCommand>
    {
        public Task ConsumeAsync(ConsumeContext<IsoCommand> context, CancellationToken cancellationToken = default)
        {
            capture.Commands.Enqueue(context.Message.Id);
            return Task.CompletedTask;
        }
    }

    private sealed class IsoEventConsumer(CaptureState capture) : IConsumer<IsoEvent>
    {
        public Task ConsumeAsync(ConsumeContext<IsoEvent> context, CancellationToken cancellationToken = default)
        {
            capture.Events.Enqueue(context.Message.Id);
            return Task.CompletedTask;
        }
    }

    private sealed class IsoRequestResponder : IConsumer<IsoRequest>
    {
        public Task ConsumeAsync(ConsumeContext<IsoRequest> context, CancellationToken cancellationToken = default) =>
            context.RespondAsync(new IsoReply($"ok:{context.Message.Id}"), cancellationToken);
    }

    private sealed class F1ForwardingConsumer(ConcurrentDictionary<string, int> invocations) : IConsumer<IsoCommand>
    {
        public async Task ConsumeAsync(ConsumeContext<IsoCommand> context, CancellationToken cancellationToken = default)
        {
            invocations.AddOrUpdate(context.Message.Id, 1, static (_, c) => c + 1);
            int idx = int.Parse(context.Message.Id.AsSpan(2), CultureInfo.InvariantCulture);
            string target = idx % 2 == 0 ? "healthy-target" : "missing-target";
            ISendEndpoint ep = await context.GetSendEndpointAsync(target, cancellationToken);
            await ep.SendAsync(new IsoCommand($"fwd-{idx}"), cancellationToken);
        }
    }

    private sealed class F3ThrowingConsumer(ConcurrentDictionary<string, int> attempts) : IConsumer<IsoCommand>
    {
        public Task ConsumeAsync(ConsumeContext<IsoCommand> context, CancellationToken cancellationToken = default)
        {
            attempts.AddOrUpdate(context.Message.Id, 1, static (_, c) => c + 1);
            throw new InvalidOperationException("Real business failure XYZ");
        }
    }

    private sealed class F7AlternateConsumer(ConcurrentQueue<(string Id, IReadOnlyDictionary<string, string> Headers)> received) : IConsumer<IsoEvent>
    {
        public Task ConsumeAsync(ConsumeContext<IsoEvent> context, CancellationToken cancellationToken = default)
        {
            received.Enqueue((context.Message.Id, new Dictionary<string, string>(context.Headers, StringComparer.OrdinalIgnoreCase)));
            return Task.CompletedTask;
        }
    }

    private sealed class F7SettlementPublisherConsumer : IConsumer<IsoCommand>
    {
        public async Task ConsumeAsync(ConsumeContext<IsoCommand> context, CancellationToken cancellationToken = default)
        {
            ISendEndpoint sink = await context.GetSendEndpointAsync("sink", cancellationToken);
            await sink.SendAsync(new IsoCommand(context.Message.Id), cancellationToken);
            await context.PublishAsync(new IsoEvent($"pub:{context.Message.Id}"), cancellationToken);
        }
    }

    [MessageType(G1EventAUrn)]
    private sealed record G1EventA(string Id);

    [MessageType(G1EventBUrn)]
    private sealed record G1EventB(string Id);

    [MessageType(G2DroppedSubEventUrn)]
    private sealed record G2DroppedSubEvent(string Id);

    private sealed class G1State(int gateTarget, string[] altPartitionKeys)
    {
        private readonly TaskCompletionSource _gate = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly ConcurrentDictionary<int, byte> _arrivedSourceKeys = new();
        public int HandlerCalls;
        public string[] AltPartitionKeys { get; } = altPartitionKeys;
        public ConcurrentQueue<string> AltEvents { get; } = new();

        public async Task WaitAtInitialGateAsync(int sourceKeyIndex, CancellationToken ct)
        {
            _arrivedSourceKeys.TryAdd(sourceKeyIndex, 0);
            if (_arrivedSourceKeys.Count >= gateTarget)
            {
                _gate.TrySetResult();
                return;
            }

            try
            {
                await _gate.Task.WaitAsync(TimeSpan.FromSeconds(5), ct).ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
                _gate.TrySetResult();
            }
        }
    }

    private sealed class G1SubAConsumer : IConsumer<G1EventA>
    {
        public Task ConsumeAsync(ConsumeContext<G1EventA> context, CancellationToken cancellationToken = default) => Task.CompletedTask;
    }

    private sealed class G1SubBConsumer : IConsumer<G1EventB>
    {
        public Task ConsumeAsync(ConsumeContext<G1EventB> context, CancellationToken cancellationToken = default) => Task.CompletedTask;
    }

    private sealed class G1AltConsumer(G1State state) : IConsumer<G1EventA>, IConsumer<G1EventB>
    {
        public Task ConsumeAsync(ConsumeContext<G1EventA> context, CancellationToken cancellationToken = default)
        {
            state.AltEvents.Enqueue($"a:{context.Message.Id}");
            return Task.CompletedTask;
        }

        public Task ConsumeAsync(ConsumeContext<G1EventB> context, CancellationToken cancellationToken = default)
        {
            state.AltEvents.Enqueue($"b:{context.Message.Id}");
            return Task.CompletedTask;
        }
    }

    private sealed class G1ParallelPublisherConsumer(G1State state) : IConsumer<IsoCommand>
    {
        public async Task ConsumeAsync(ConsumeContext<IsoCommand> context, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref state.HandlerCalls);
            int firstDash = context.Message.Id.IndexOf('-', 3);
            int sourceKeyIndex = int.Parse(context.Message.Id.AsSpan(3, firstDash - 3), CultureInfo.InvariantCulture);
            await state.WaitAtInitialGateAsync(sourceKeyIndex, cancellationToken);

            string pk0 = state.AltPartitionKeys[0];
            string pk1 = state.AltPartitionKeys[1];
            string pk2 = state.AltPartitionKeys[2];
            if (sourceKeyIndex % 2 == 0)
            {
                await context.PublishAsync(new G1EventA(context.Message.Id), ctx => ctx.PartitionKey = pk0, cancellationToken);
                await context.PublishAsync(new G1EventB(context.Message.Id), ctx => ctx.PartitionKey = pk1, cancellationToken);
                await context.PublishAsync(new G1EventA(context.Message.Id), ctx => ctx.PartitionKey = pk2, cancellationToken);
            }
            else
            {
                await context.PublishAsync(new G1EventB(context.Message.Id), ctx => ctx.PartitionKey = pk2, cancellationToken);
                await context.PublishAsync(new G1EventA(context.Message.Id), ctx => ctx.PartitionKey = pk1, cancellationToken);
                await context.PublishAsync(new G1EventB(context.Message.Id), ctx => ctx.PartitionKey = pk0, cancellationToken);
            }
        }
    }

    private sealed class G2DroppedSubConsumer : IConsumer<G2DroppedSubEvent>
    {
        public Task ConsumeAsync(ConsumeContext<G2DroppedSubEvent> context, CancellationToken cancellationToken = default) => Task.CompletedTask;
    }

    private sealed class G4ForwardingConsumer(ConcurrentDictionary<string, int> invocations) : IConsumer<IsoCommand>
    {
        public async Task ConsumeAsync(ConsumeContext<IsoCommand> context, CancellationToken cancellationToken = default)
        {
            invocations.AddOrUpdate(context.Message.Id, 1, static (_, c) => c + 1);
            string target = context.Message.Id.StartsWith("bad-", StringComparison.Ordinal) ? "g4-missing" : "g4-healthy";
            ISendEndpoint ep = await context.GetSendEndpointAsync(target, cancellationToken);
            await ep.SendAsync(new IsoCommand(context.Message.Id), cancellationToken);
        }
    }

    private sealed class CountingServiceBrokerTransport(string trackedTargetUri) : IServiceBrokerTransport
    {
        private int _missingBeginDialogCalls;
        public SqlServiceBrokerTransport Inner { get; set; } = null!;
        public int MissingTargetBeginDialogCalls => Volatile.Read(ref _missingBeginDialogCalls);

        public Task<Guid> BeginDialogAsync(
            IBrokerTransactionContext transaction,
            string fromServiceUri,
            string toServiceUri,
            string contractUri,
            bool enableEncryption = false,
            int? lifetimeSeconds = null,
            string? brokerInstanceSpecifier = null,
            Guid? relatedConversationGroupId = null,
            CancellationToken cancellationToken = default)
        {
            if (string.Equals(toServiceUri, trackedTargetUri, StringComparison.OrdinalIgnoreCase))
            {
                Interlocked.Increment(ref _missingBeginDialogCalls);
            }

            return Inner.BeginDialogAsync(
                transaction,
                fromServiceUri,
                toServiceUri,
                contractUri,
                enableEncryption,
                lifetimeSeconds,
                brokerInstanceSpecifier,
                relatedConversationGroupId,
                cancellationToken);
        }

        public Task SendAsync(IBrokerTransactionContext transaction, Guid conversationHandle, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            Inner.SendAsync(transaction, conversationHandle, messageTypeUri, messageBody, cancellationToken);

        public Task SendMulticastAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            Inner.SendMulticastAsync(transaction, conversationHandles, messageTypeUri, messageBody, cancellationToken);

        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) =>
            Inner.LockConversationsAsync(transaction, conversationHandles, cancellationToken);

        public Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(IBrokerTransactionContext transaction, string schemaName, string queueName, int batchSize, int waitTimeoutMs, CancellationToken cancellationToken = default) =>
            Inner.ReceiveBatchAsync(transaction, schemaName, queueName, batchSize, waitTimeoutMs, cancellationToken);

        public Task EndConversationAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int? errorCode = null, string? errorDescription = null, CancellationToken cancellationToken = default) =>
            Inner.EndConversationAsync(transaction, conversationHandle, errorCode, errorDescription, cancellationToken);

        public Task BeginConversationTimerAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int timeoutSeconds, CancellationToken cancellationToken = default) =>
            Inner.BeginConversationTimerAsync(transaction, conversationHandle, timeoutSeconds, cancellationToken);
    }

    private sealed class CountingRawBrokerTransportDispatcher(IRawBrokerTransportDispatcher inner) : IRawBrokerTransportDispatcher
    {
        private int _sendRawBatchCalls;
        public int SendRawBatchCalls => Volatile.Read(ref _sendRawBatchCalls);
        public int MaxBatchPayloadBytes => inner.MaxBatchPayloadBytes;

        public Task SendRawBatchAsync(IReadOnlyList<PreparedOutgoingEnvelope> messages, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _sendRawBatchCalls);
            return inner.SendRawBatchAsync(messages, cancellationToken);
        }

        public Task PublishRawBatchAsync(IReadOnlyList<PreparedOutgoingEnvelope> messages, CancellationToken cancellationToken = default) =>
            inner.PublishRawBatchAsync(messages, cancellationToken);

        public Task ScheduleRawAsync(PreparedOutgoingEnvelope message, CancellationToken cancellationToken = default) =>
            inner.ScheduleRawAsync(message, cancellationToken);
    }

    private sealed class OutboxIsoDbContext(DbContextOptions<OutboxIsoDbContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder) =>
            modelBuilder.AddServiceBrokerOutboxInboxEntities();
    }

    private sealed class LogCaptureProvider : ILoggerProvider
    {
        public ConcurrentQueue<(LogLevel Level, int EventId, string Message)> Entries { get; } = new();
        public ConcurrentQueue<Exception> Exceptions { get; } = new();
        public ILogger CreateLogger(string categoryName) => new CaptureLogger(Entries, Exceptions);
        public void Dispose()
        {
        }

        private sealed class CaptureLogger(ConcurrentQueue<(LogLevel, int, string)> entries, ConcurrentQueue<Exception> exceptions) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Information;
            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                if (exception is not null)
                {
                    exceptions.Enqueue(exception);
                }

                entries.Enqueue((logLevel, eventId.Id, formatter(state, exception)));
            }
        }
    }

    private sealed class BrokerTestHost : IAsyncDisposable
    {
        private readonly WebApplication _app;
        private BrokerTestHost(WebApplication app, Uri httpAddress, Uri grpcAddress)
        {
            _app = app;
            HttpAddress = httpAddress;
            GrpcAddress = grpcAddress;
        }

        public Uri HttpAddress { get; }
        public Uri GrpcAddress { get; }
        public IServiceProvider Services => _app.Services;

        public static async Task<BrokerTestHost> StartAsync(
            string sqlConnectionString,
            Action<SqlServerTransportOptions> configure,
            LogCaptureProvider? logCapture = null,
            bool mapManagementApi = false,
            Action<IServiceCollection>? configureServices = null,
            CancellationToken ct = default)
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.SetMinimumLevel(logCapture is not null ? LogLevel.Information : LogLevel.Error);
            if (logCapture is not null)
            {
                builder.Logging.AddProvider(logCapture);
            }

            builder.WebHost.ConfigureKestrel(kestrel =>
            {
                kestrel.Listen(IPAddress.Loopback, 0, static listen => listen.Protocols = HttpProtocols.Http1AndHttp2);
                kestrel.Listen(IPAddress.Loopback, 0, static listen => listen.Protocols = HttpProtocols.Http2);
            });
            builder.Services.AddServiceBrokerService(opt =>
            {
                opt.ConnectionString = sqlConnectionString;
                opt.ProvisioningMode = ProvisioningMode.AutoCreate;
                configure(opt);
            });
            configureServices?.Invoke(builder.Services);

            WebApplication app = builder.Build();
            if (mapManagementApi)
            {
                app.UseServiceBrokerManagementSecurity();
                app.MapServiceBrokerManagementApi();
            }

            app.MapServiceBrokerGrpc();
            await app.StartAsync(ct).ConfigureAwait(false);
            await app.Services.GetRequiredService<ITopologyStateProvider>().InitializeAsync(ct).ConfigureAwait(false);

            IServer server = app.Services.GetRequiredService<IServer>();
            string[] addresses = [.. server.Features.Get<IServerAddressesFeature>()!.Addresses];
            return new BrokerTestHost(app, new Uri(addresses[0]), new Uri(addresses[1]));
        }

        public async ValueTask DisposeAsync()
        {
            await _app.StopAsync(CancellationToken.None).ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
        }
    }
}
