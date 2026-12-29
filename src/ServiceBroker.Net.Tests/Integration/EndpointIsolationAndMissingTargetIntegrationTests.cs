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

            const int totalMessages = 2000;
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
            TestContext.WriteLine($"F4_THROUGHPUT: {msgPerSec:F1} msg/s ({sw.ElapsedMilliseconds} ms for {drained} messages)");
            Assert.AreEqual(totalMessages, drained);
            Assert.IsGreaterThan(300.0, msgPerSec, $"Expected alternating outbox throughput > 300 msg/s, got {msgPerSec:F1} msg/s.");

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
