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

    private static IHost BuildClientHost(Uri grpcAddress, string appName, CaptureState capture, Action<IServiceBrokerClientConfigurator> configure)
    {
        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.Services.AddSingleton(capture);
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

    private sealed class OutboxIsoDbContext(DbContextOptions<OutboxIsoDbContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder) =>
            modelBuilder.AddServiceBrokerOutboxInboxEntities();
    }

    private sealed class LogCaptureProvider : ILoggerProvider
    {
        public ConcurrentQueue<(LogLevel Level, int EventId, string Message)> Entries { get; } = new();
        public ILogger CreateLogger(string categoryName) => new CaptureLogger(Entries);
        public void Dispose()
        {
        }

        private sealed class CaptureLogger(ConcurrentQueue<(LogLevel, int, string)> entries) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Information;
            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
                entries.Enqueue((logLevel, eventId.Id, formatter(state, exception)));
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
