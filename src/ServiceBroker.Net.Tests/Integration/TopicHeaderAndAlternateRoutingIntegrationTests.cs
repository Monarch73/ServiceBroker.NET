using System.Collections.Concurrent;
using System.Data;
using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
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
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Management;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Tests.Fixtures;

namespace ServiceBroker.Net.Tests.Integration;

/// <summary>
/// Real SQL Server 2022 end-to-end integration tests using <c>ServiceBroker.Net.Client</c>,
/// <c>ServiceBroker.Net.Service</c>, and the Management REST API for topic wildcard fan-out,
/// header routing (<c>All</c>/<c>Any</c>), least-privilege T-SQL <c>[sb].[sp_Publish]</c>,
/// alternate endpoint fallback, and single-binding retirement by <c>BindingKey</c>.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed class TopicHeaderAndAlternateRoutingIntegrationTests
{
    private const string OrderPlacedUrn = "urn:message:it11-routing:order-placed:v1";
    private const string ProducerRoleName = "sb_sql_producer";
    private const string ProducerUserName = "u_it11_sql_producer";
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);
    private static readonly string[] ExpectedThreeHops = ["1", "2", "3"];

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task ClientSdk_TopicWildcardFanOut_DeduplicatesOverlappingBindingsAndExposesRoutingKey()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using RoutingTestServerHost server = await RoutingTestServerHost.StartAsync(
            testDb.ConnectionString,
            static _ => { },
            ct);

        var recorder = new DeliveryRecorder();
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            recorder,
            static cfg =>
            {
                cfg.ReceiveEndpoint("ep-eu", static ep =>
                {
                    ep.ConfigureConsumer<EuOrderConsumer>();
                    ep.BindRoutingKey<OrderPlaced>("orders.eu.*");
                    ep.BindRoutingKey<OrderPlaced>("orders.#");
                });
                cfg.ReceiveEndpoint("ep-us", static ep =>
                {
                    ep.ConfigureConsumer<UsOrderConsumer>();
                    ep.BindRoutingKey<OrderPlaced>("orders.us.*");
                });
                cfg.ReceiveEndpoint("ep-all", static ep => ep.ConfigureConsumer<AllOrderConsumer>());
            });

        await clientHost.StartAsync(ct);
        try
        {
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            await bus.PublishAsync(
                new OrderPlaced("ORD-EU-1"),
                static ctx => ctx.RoutingKey = "orders.eu.created",
                ct);

            await recorder.WaitForCountAsync("ep-eu", 1, ct);
            await recorder.WaitForCountAsync("ep-all", 1, ct);
            await Task.Delay(400, ct);

            IReadOnlyList<RecordedDelivery> eu = recorder.GetDeliveries("ep-eu");
            IReadOnlyList<RecordedDelivery> all = recorder.GetDeliveries("ep-all");
            IReadOnlyList<RecordedDelivery> us = recorder.GetDeliveries("ep-us");

            Assert.HasCount(1, eu, "Overlapping bindings on ep-eu must deliver strictly one copy.");
            Assert.AreEqual("ORD-EU-1", eu[0].OrderId);
            Assert.AreEqual("orders.eu.created", eu[0].RoutingKey);

            Assert.HasCount(1, all);
            Assert.AreEqual("ORD-EU-1", all[0].OrderId);
            Assert.AreEqual("orders.eu.created", all[0].RoutingKey);

            Assert.IsEmpty(us, "ep-us must not receive orders.eu.created.");
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task ClientSdk_HeaderRoutingAndTSqlSpPublish_MatchesAllAnyCombinedAndTSqlSourceAsLeastPrivilegeProducer()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using RoutingTestServerHost server = await RoutingTestServerHost.StartAsync(
            testDb.ConnectionString,
            static _ => { },
            ct);

        var recorder = new DeliveryRecorder();
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            recorder,
            static cfg =>
            {
                cfg.ReceiveEndpoint("ep-all-hdr", static ep =>
                {
                    ep.ConfigureConsumer<AllHeaderConsumer>();
                    ep.BindHeaders<OrderPlaced>(
                        [new("x-region", "eu"), new("x-tier", "vip")],
                        HeaderMatchMode.All);
                });
                cfg.ReceiveEndpoint("ep-any-hdr", static ep =>
                {
                    ep.ConfigureConsumer<AnyHeaderConsumer>();
                    ep.BindHeaders<OrderPlaced>(
                        [new("x-region", "eu"), new("x-tier", "vip")],
                        HeaderMatchMode.Any);
                });
                cfg.ReceiveEndpoint("ep-combined", static ep =>
                {
                    ep.ConfigureConsumer<CombinedConsumer>();
                    ep.Bind<OrderPlaced>(static b => b
                        .WithRoutingKey("orders.eu.*")
                        .WithHeader("x-tier", "vip"));
                });
                cfg.ReceiveEndpoint("ep-tsql", static ep =>
                {
                    ep.ConfigureConsumer<TSqlSourceConsumer>();
                    ep.Bind<OrderPlaced>(static b => b
                        .WithRoutingKey("orders.#")
                        .WithHeader(ServiceBrokerHeaders.Source, ServiceBrokerHeaders.Sources.TSql));
                });
            });

        await clientHost.StartAsync(ct);
        try
        {
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            await bus.PublishAsync(
                new OrderPlaced("ORD-CLIENT-ANY"),
                static ctx =>
                {
                    ctx.RoutingKey = "orders.eu.created";
                    ctx.Headers["X-REGION"] = "eu";
                    ctx.Headers["x-tier"] = "standard";
                },
                ct);

            await recorder.WaitForCountAsync("ep-any-hdr", 1, ct);
            await Task.Delay(400, ct);

            Assert.HasCount(1, recorder.GetDeliveries("ep-any-hdr"));
            Assert.IsEmpty(recorder.GetDeliveries("ep-all-hdr"));
            Assert.IsEmpty(recorder.GetDeliveries("ep-combined"));
            Assert.IsEmpty(recorder.GetDeliveries("ep-tsql"));

            // Grant strictly EXECUTE-only permissions via sb_sql_producer and publish through [sb].[sp_Publish].
            TopologyModel model = TopologyModel.Build(new TopologyOptions { SchemaName = TopologyModel.DefaultSchemaName });
            string grantScript = TopologyScriptGenerator.GenerateSqlProducerGrantScript(model, ProducerRoleName);
            await using var conn = new SqlConnection(testDb.ConnectionString);
            await conn.OpenAsync(ct);
            await using (var setupCmd = new SqlCommand(
                $"""
                 CREATE ROLE [{ProducerRoleName}];
                 CREATE USER [{ProducerUserName}] WITHOUT LOGIN;
                 ALTER ROLE [{ProducerRoleName}] ADD MEMBER [{ProducerUserName}];
                 {grantScript}
                 """,
                conn))
            {
                await setupCmd.ExecuteNonQueryAsync(ct);
            }

            int matched;
            await using (var imp = new SqlCommand($"EXECUTE AS USER = N'{ProducerUserName}';", conn))
            {
                await imp.ExecuteNonQueryAsync(ct);
            }

            try
            {
                await using var spCmd = new SqlCommand("[sb].[sp_Publish]", conn)
                {
                    CommandType = CommandType.StoredProcedure,
                };
                spCmd.Parameters.Add(new SqlParameter("@MessageType", SqlDbType.NVarChar, 256) { Value = OrderPlacedUrn });
                spCmd.Parameters.Add(new SqlParameter("@PayloadJson", SqlDbType.NVarChar, -1) { Value = """{"orderId":"ORD-TSQL-VIP"}""" });
                spCmd.Parameters.Add(new SqlParameter("@RoutingKey", SqlDbType.NVarChar, 255) { Value = "orders.eu.vip" });
                spCmd.Parameters.Add(new SqlParameter("@HeadersJson", SqlDbType.NVarChar, -1) { Value = """{"X-Region":"eu","x-tier":"vip"}""" });
                SqlParameter matchedParam = spCmd.Parameters.Add(new SqlParameter("@MatchedSubscribers", SqlDbType.Int) { Direction = ParameterDirection.Output });
                await spCmd.ExecuteNonQueryAsync(ct);
                matched = (int)matchedParam.Value;
            }
            finally
            {
                await using var revert = new SqlCommand("REVERT;", conn);
                await revert.ExecuteNonQueryAsync(CancellationToken.None);
            }

            Assert.AreEqual(4, matched);

            await recorder.WaitForCountAsync("ep-all-hdr", 1, ct);
            await recorder.WaitForCountAsync("ep-any-hdr", 2, ct);
            await recorder.WaitForCountAsync("ep-combined", 1, ct);
            await recorder.WaitForCountAsync("ep-tsql", 1, ct);

            RecordedDelivery tsqlDelivery = recorder.GetDeliveries("ep-tsql")[0];
            Assert.AreEqual("ORD-TSQL-VIP", tsqlDelivery.OrderId);
            Assert.AreEqual("orders.eu.vip", tsqlDelivery.RoutingKey);
            Assert.AreEqual(ServiceBrokerHeaders.Sources.TSql, tsqlDelivery.Headers[ServiceBrokerHeaders.Source]);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task ManagementRestApi_ExposesAlternateEndpointAndBindingMetadata_AndRetiresOnlyTargetedBinding()
    {
        CancellationToken ct = TestContext.CancellationToken;
        const string alternateEndpoint = "unroutable-orders";
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using RoutingTestServerHost server = await RoutingTestServerHost.StartAsync(
            testDb.ConnectionString,
            static opt => opt.AlternateEndpoint = alternateEndpoint,
            ct);

        var recorder = new DeliveryRecorder();
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            recorder,
            static cfg =>
            {
                cfg.ReceiveEndpoint("ep-multi", static ep =>
                {
                    ep.ConfigureConsumer<MultiBindingConsumer>();
                    ep.BindRoutingKey<OrderPlaced>("orders.eu.*");
                    ep.Bind<OrderPlaced>(static b => b
                        .WithRoutingKey("orders.ap.*")
                        .WithHeader("x-tier", "vip"));
                });
                cfg.ReceiveEndpoint(alternateEndpoint, static ep =>
                {
                    ep.ConfigureConsumer<AlternateConsumer>();
                    ep.BindHeaders<OrderPlaced>(new Dictionary<string, string>
                    {
                        [ServiceBrokerHeaders.AlternateReason] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers,
                    });
                });
            });

        await clientHost.StartAsync(ct);
        try
        {
            using var http = new HttpClient { BaseAddress = server.HttpAddress };

            PipelineOverviewDto? overview = await http.GetFromJsonAsync<PipelineOverviewDto>(
                "/api/v1/diagnostics/overview",
                JsonOptions,
                ct);
            Assert.IsNotNull(overview);
            Assert.AreEqual(alternateEndpoint, overview.AlternateEndpoint);

            List<SubscriptionDto>? subs = await http.GetFromJsonAsync<List<SubscriptionDto>>(
                "/api/v1/subscriptions",
                JsonOptions,
                ct);
            Assert.IsNotNull(subs);
            SubscriptionDto[] multiBindings = [.. subs.Where(static s => s.EndpointName == "ep-multi")];
            Assert.HasCount(2, multiBindings);

            SubscriptionDto euBinding = multiBindings.Single(static s => s.RoutingKeyPattern == "orders.eu.*");
            SubscriptionDto apBinding = multiBindings.Single(static s => s.RoutingKeyPattern == "orders.ap.*");
            Assert.IsNotEmpty(euBinding.BindingKey);
            Assert.IsNotEmpty(apBinding.BindingKey);
            Assert.IsNotNull(apBinding.HeaderFilters);
            Assert.AreEqual("vip", apBinding.HeaderFilters["x-tier"]);
            Assert.IsTrue(apBinding.MatchAllHeaders);

            using var deleteReq = new HttpRequestMessage(HttpMethod.Delete, "/api/v1/subscriptions")
            {
                Content = JsonContent.Create(new DeleteSubscriptionRequest(
                    euBinding.MessageType,
                    euBinding.SubscriberService,
                    euBinding.BindingKey)),
            };
            using HttpResponseMessage deleteResp = await http.SendAsync(deleteReq, ct);
            Assert.AreEqual(HttpStatusCode.OK, deleteResp.StatusCode);

            List<SubscriptionDto>? remainingSubs = await http.GetFromJsonAsync<List<SubscriptionDto>>(
                "/api/v1/subscriptions",
                JsonOptions,
                ct);
            Assert.IsNotNull(remainingSubs);
            SubscriptionDto[] remainingMulti = [.. remainingSubs.Where(static s => s.EndpointName == "ep-multi")];
            Assert.HasCount(1, remainingMulti);
            Assert.AreEqual(apBinding.BindingKey, remainingMulti[0].BindingKey);

            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            await bus.PublishAsync(
                new OrderPlaced("ORD-AP-KEEP"),
                static ctx =>
                {
                    ctx.RoutingKey = "orders.ap.created";
                    ctx.Headers["x-tier"] = "vip";
                },
                ct);
            await bus.PublishAsync(
                new OrderPlaced("ORD-EU-RETIRED"),
                static ctx => ctx.RoutingKey = "orders.eu.created",
                ct);

            await recorder.WaitForCountAsync("ep-multi", 1, ct);
            await recorder.WaitForCountAsync(alternateEndpoint, 1, ct);

            RecordedDelivery kept = recorder.GetDeliveries("ep-multi")[0];
            Assert.AreEqual("ORD-AP-KEEP", kept.OrderId);
            Assert.AreEqual("orders.ap.created", kept.RoutingKey);

            RecordedDelivery fallback = recorder.GetDeliveries(alternateEndpoint)[0];
            Assert.AreEqual("ORD-EU-RETIRED", fallback.OrderId);
            Assert.AreEqual("orders.eu.created", fallback.RoutingKey);
            Assert.AreEqual(
                ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers,
                fallback.Headers[ServiceBrokerHeaders.AlternateReason]);
            Assert.AreEqual(alternateEndpoint, fallback.Headers[ServiceBrokerHeaders.AlternateEndpoint]);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task ScheduledEventWith63HeadersAndAlternateEndpoint_DoesNotDisableSchedulerQueue()
    {
        CancellationToken ct = TestContext.CancellationToken;
        const string alternateEndpoint = "unroutable-orders";
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using RoutingTestServerHost server = await RoutingTestServerHost.StartAsync(
            testDb.ConnectionString,
            static opt =>
            {
                opt.AlternateEndpoint = alternateEndpoint;
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
            },
            ct);

        var recorder = new DeliveryRecorder();
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            recorder,
            static cfg =>
            {
                cfg.ReceiveEndpoint("ep-eu", static ep =>
                {
                    ep.ConfigureConsumer<EuOrderConsumer>();
                    ep.BindRoutingKey<OrderPlaced>("orders.eu.*");
                });
                cfg.ReceiveEndpoint(alternateEndpoint, static ep =>
                {
                    ep.ConfigureConsumer<AlternateConsumer>();
                    ep.BindHeaders<OrderPlaced>(new Dictionary<string, string>
                    {
                        [ServiceBrokerHeaders.AlternateReason] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers,
                    });
                });
            });

        await clientHost.StartAsync(ct);
        try
        {
            IBus bus = clientHost.Services.GetRequiredService<IBus>();

            // Client injects sb-routing-key and sb-scheduled-enqueue-time (2 system headers when no Activity is active).
            // 59 custom + 2 system = 61; alternate routing adds 3 (reason, endpoint, hops) = 64 -> succeeds!
            await bus.SchedulePublishAsync(
                TimeSpan.FromSeconds(1),
                new OrderPlaced("ORD-64-OK"),
                static ctx =>
                {
                    ctx.RoutingKey = "orders.unrouted.boundary";
                    for (int i = 1; i <= 59; i++)
                    {
                        ctx.Headers[$"x-h{i}"] = "v";
                    }
                },
                ct);

            // 60 custom + 2 system = 62; alternate routing adds 3 = 65 > 64 -> fails permanently, retained as Failed.
            await bus.SchedulePublishAsync(
                TimeSpan.FromSeconds(1),
                new OrderPlaced("ORD-65-OVER"),
                static ctx =>
                {
                    ctx.RoutingKey = "orders.unrouted.overflow";
                    for (int i = 1; i <= 60; i++)
                    {
                        ctx.Headers[$"x-h{i}"] = "v";
                    }
                },
                ct);

            await bus.SchedulePublishAsync(
                TimeSpan.FromSeconds(2),
                new OrderPlaced("ORD-AFTER-POISON"),
                static ctx => ctx.RoutingKey = "orders.eu.after",
                ct);

            await recorder.WaitForCountAsync("ep-eu", 1, ct);
            await recorder.WaitForCountAsync(alternateEndpoint, 1, ct);
            Assert.AreEqual("ORD-AFTER-POISON", recorder.GetDeliveries("ep-eu")[0].OrderId);
            Assert.AreEqual("ORD-64-OK", recorder.GetDeliveries(alternateEndpoint)[0].OrderId);
            Assert.AreEqual("1", recorder.GetDeliveries(alternateEndpoint)[0].Headers[ServiceBrokerHeaders.AlternateHops]);

            await using var conn = new SqlConnection(testDb.ConnectionString);
            await conn.OpenAsync(ct);
            await using var queueCmd = new SqlCommand(
                """
                SELECT q.is_receive_enabled
                FROM sys.service_queues AS q
                INNER JOIN sys.schemas AS s ON q.schema_id = s.schema_id
                WHERE s.name = N'sb' AND q.name = N'q_scheduler';
                """,
                conn);
            Assert.IsTrue(Convert.ToBoolean(await queueCmd.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture), "[sb].[q_scheduler] must remain enabled.");

            await using var statusCmd = new SqlCommand(
                "SELECT [TokenId], [Status], [DispatchedAtUtc] FROM [sb].[ScheduledMessages] WHERE [OperationKind] = 1 ORDER BY [CreatedAtUtc] ASC;",
                conn);
            var rows = new List<(Guid TokenId, byte Status, DateTime? DispatchedAtUtc)>();
            await using SqlDataReader reader = await statusCmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                rows.Add((reader.GetGuid(0), reader.GetByte(1), await reader.IsDBNullAsync(2, ct) ? null : reader.GetDateTime(2)));
            }

            Assert.HasCount(1, rows, "With default DeleteCompletedScheduledMessages=true, only the Failed row should remain.");
            Assert.AreEqual((byte)ScheduledMessageStatus.Failed, rows[0].Status);
            Assert.IsNotNull(rows[0].DispatchedAtUtc);

            // Verify Management API surfaces the Failed row (including via ?status=failed) and allows deleting it.
            using var http = new HttpClient { BaseAddress = server.HttpAddress };
            ScheduledMessagesResponse? listResp = await http.GetFromJsonAsync<ScheduledMessagesResponse>("/api/v1/scheduled", JsonOptions, ct);
            Assert.IsNotNull(listResp);
            Assert.AreEqual(1, listResp.TotalFailedCount);
            Assert.AreEqual(rows[0].TokenId, listResp.Messages[0].TokenId);
            Assert.AreEqual(ScheduledMessageStatus.Failed, listResp.Messages[0].Status);

            ScheduledMessagesResponse? failedOnly = await http.GetFromJsonAsync<ScheduledMessagesResponse>("/api/v1/scheduled?status=failed", JsonOptions, ct);
            Assert.IsNotNull(failedOnly);
            Assert.AreEqual(1, failedOnly.Count);
            Assert.AreEqual(rows[0].TokenId, failedOnly.Messages[0].TokenId);

            using HttpResponseMessage deleteResp = await http.DeleteAsync($"/api/v1/scheduled/{rows[0].TokenId:D}", ct);
            Assert.AreEqual(HttpStatusCode.OK, deleteResp.StatusCode);

            ScheduledMessagesResponse? afterDelete = await http.GetFromJsonAsync<ScheduledMessagesResponse>("/api/v1/scheduled", JsonOptions, ct);
            Assert.IsNotNull(afterDelete);
            Assert.AreEqual(0, afterDelete.TotalFailedCount);
            Assert.AreEqual(0, afterDelete.Count);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task ScheduledEventWithCorruptSubscriptionRow_DoesNotDisableSchedulerQueue_AndPreservesFailedRow()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using RoutingTestServerHost server = await RoutingTestServerHost.StartAsync(
            testDb.ConnectionString,
            static opt => opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1),
            ct);

        var recorder = new DeliveryRecorder();
        var healthyRecorder = new HealthyNoticeRecorder();
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            recorder,
            static cfg =>
            {
                cfg.ReceiveEndpoint("ep-eu", static ep =>
                {
                    ep.ConfigureConsumer<EuOrderConsumer>();
                    ep.BindRoutingKey<OrderPlaced>("orders.eu.*");
                });
                cfg.ReceiveEndpoint("ep-healthy", static ep =>
                {
                    ep.ConfigureConsumer<HealthyNoticeConsumer>();
                });
            },
            services => services.AddSingleton(healthyRecorder));

        await clientHost.StartAsync(ct);
        try
        {
            await using (var corruptConn = new SqlConnection(testDb.ConnectionString))
            {
                await corruptConn.OpenAsync(ct);
                await using var corruptCmd = new SqlCommand(
                    """
                    UPDATE [sb].[Subscriptions]
                    SET [HeaderFiltersJson] = N'not-json'
                    WHERE [MessageType] = @msgType;
                    """,
                    corruptConn);
                corruptCmd.Parameters.Add(new SqlParameter("@msgType", SqlDbType.NVarChar, 256) { Value = OrderPlacedUrn });
                Assert.IsGreaterThan(0, await corruptCmd.ExecuteNonQueryAsync(ct));
            }

            server.Services.GetRequiredService<ISubscriptionRegistry>().InvalidateCache();

            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            await bus.SchedulePublishAsync(
                TimeSpan.FromSeconds(1),
                new OrderPlaced("ORD-CORRUPT-SUB"),
                static ctx => ctx.RoutingKey = "orders.eu.corrupt",
                ct);

            await bus.SchedulePublishAsync(
                TimeSpan.FromSeconds(2),
                new HealthyNotice("HEALTHY-AFTER-CORRUPT"),
                configure: null,
                ct);

            await healthyRecorder.WaitForCountAsync(1, ct);
            Assert.AreEqual("HEALTHY-AFTER-CORRUPT", healthyRecorder.Items.Single());
            Assert.IsEmpty(recorder.GetDeliveries("ep-eu"));

            await using var conn = new SqlConnection(testDb.ConnectionString);
            await conn.OpenAsync(ct);
            await using var queueCmd = new SqlCommand(
                """
                SELECT q.is_receive_enabled
                FROM sys.service_queues AS q
                INNER JOIN sys.schemas AS s ON q.schema_id = s.schema_id
                WHERE s.name = N'sb' AND q.name = N'q_scheduler';
                """,
                conn);
            Assert.IsTrue(Convert.ToBoolean(await queueCmd.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture), "[sb].[q_scheduler] must remain enabled.");

            await using var statusCmd = new SqlCommand(
                "SELECT [Status], [DispatchedAtUtc] FROM [sb].[ScheduledMessages] WHERE [OperationKind] = 1;",
                conn);
            var rows = new List<(byte Status, DateTime? DispatchedAtUtc)>();
            await using SqlDataReader reader = await statusCmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                rows.Add((reader.GetByte(0), await reader.IsDBNullAsync(1, ct) ? null : reader.GetDateTime(1)));
            }

            Assert.HasCount(1, rows, "Corrupt subscription failure must retain the Failed row even with default DeleteCompletedScheduledMessages=true.");
            Assert.AreEqual((byte)ScheduledMessageStatus.Failed, rows[0].Status);
            Assert.IsNotNull(rows[0].DispatchedAtUtc);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task AlternateConsumerDownstreamReport_DoesNotBlockUnrelatedUnroutableEvent()
    {
        CancellationToken ct = TestContext.CancellationToken;
        const string alternateEndpoint = "unroutable-orders";
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using RoutingTestServerHost server = await RoutingTestServerHost.StartAsync(
            testDb.ConnectionString,
            static opt => opt.AlternateEndpoint = alternateEndpoint,
            ct);

        var recorder = new DeliveryRecorder();
        var reportRecorder = new StringEventRecorder();
        var unrelatedAltRecorder = new StringEventRecorder();
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            recorder,
            static cfg =>
            {
                cfg.ReceiveEndpoint(alternateEndpoint, static ep =>
                {
                    ep.ConfigureConsumer<AltOrderToReportConsumer>();
                    ep.ConfigureConsumer<UnrelatedAlternateConsumer>();
                    ep.BindHeaders<OrderPlaced>(new Dictionary<string, string>
                    {
                        [ServiceBrokerHeaders.AlternateReason] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers,
                    });
                    ep.BindHeaders<UnrelatedEvent>(new Dictionary<string, string>
                    {
                        [ServiceBrokerHeaders.AlternateReason] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers,
                    });
                });
                cfg.ReceiveEndpoint("reports-ep", static ep =>
                {
                    ep.ConfigureConsumer<ReportToUnrelatedConsumer>();
                });
            },
            services =>
            {
                services.AddKeyedSingleton("reports", reportRecorder);
                services.AddKeyedSingleton("unrelated-alt", unrelatedAltRecorder);
            });

        await clientHost.StartAsync(ct);
        try
        {
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            await bus.PublishAsync(
                new OrderPlaced("ORD-MULTIHOP"),
                static ctx => ctx.RoutingKey = "orders.missing.hop1",
                ct);

            await recorder.WaitForCountAsync(alternateEndpoint, 3, ct);
            await reportRecorder.WaitForCountAsync(3, ct);
            await unrelatedAltRecorder.WaitForCountAsync(2, ct);
            await Task.Delay(400, ct);

            Assert.HasCount(3, recorder.GetDeliveries(alternateEndpoint));
            Assert.HasCount(3, reportRecorder.Items);
            Assert.HasCount(2, unrelatedAltRecorder.Items);
            Assert.AreEqual("UNRELATED-ORD-MULTIHOP", unrelatedAltRecorder.Items.First());
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task AlternateConsumerRepublishingUnroutableEvent_StopsAtMaxAlternateRoutingHops()
    {
        CancellationToken ct = TestContext.CancellationToken;
        const string alternateEndpoint = "unroutable-orders";
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using RoutingTestServerHost server = await RoutingTestServerHost.StartAsync(
            testDb.ConnectionString,
            static opt => opt.AlternateEndpoint = alternateEndpoint,
            ct);

        var recorder = new DeliveryRecorder();
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            recorder,
            static cfg =>
            {
                cfg.ReceiveEndpoint("ep-eu", static ep =>
                {
                    ep.ConfigureConsumer<EuOrderConsumer>();
                    ep.BindRoutingKey<OrderPlaced>("orders.eu.*");
                });
                cfg.ReceiveEndpoint(alternateEndpoint, static ep =>
                {
                    ep.ConfigureConsumer<RepublishingAlternateConsumer>();
                    ep.BindHeaders<OrderPlaced>(new Dictionary<string, string>
                    {
                        [ServiceBrokerHeaders.AlternateReason] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers,
                    });
                });
            });

        await clientHost.StartAsync(ct);
        try
        {
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            await bus.PublishAsync(
                new OrderPlaced("ORD-LOOP-TEST"),
                static ctx => ctx.RoutingKey = "orders.nowhere.event",
                ct);

            await recorder.WaitForCountAsync(alternateEndpoint, 3, ct);
            await Task.Delay(500, ct);

            IReadOnlyList<RecordedDelivery> hits = recorder.GetDeliveries(alternateEndpoint);
            Assert.HasCount(3, hits, "Alternate consumer republishing an unroutable event must stop at MaxAlternateRoutingHops=3.");
            CollectionAssert.AreEqual(
                ExpectedThreeHops,
                hits.Select(static h => h.Headers[ServiceBrokerHeaders.AlternateHops]).ToArray());
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task AlternateTwoStepAndSendLoops_StopAtMaxAlternateRoutingHops()
    {
        CancellationToken ct = TestContext.CancellationToken;
        const string alternateEndpoint = "unroutable-loops";
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using RoutingTestServerHost server = await RoutingTestServerHost.StartAsync(
            testDb.ConnectionString,
            static opt => opt.AlternateEndpoint = alternateEndpoint,
            ct);

        var recorder = new DeliveryRecorder();
        var twoStepHits = new StringEventRecorder();
        var sendLoopHits = new StringEventRecorder();
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            recorder,
            static cfg =>
            {
                cfg.ReceiveEndpoint(alternateEndpoint, static ep =>
                {
                    ep.ConfigureConsumer<SqlTwoStepAltConsumer>();
                    ep.ConfigureConsumer<SqlSendLoopAltConsumer>();
                    ep.BindHeaders<SqlTwoStepEvent>(new Dictionary<string, string>
                    {
                        [ServiceBrokerHeaders.AlternateReason] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers,
                    });
                    ep.BindHeaders<SqlSendLoopEvent>(new Dictionary<string, string>
                    {
                        [ServiceBrokerHeaders.AlternateReason] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers,
                    });
                });
                cfg.ReceiveEndpoint("sql-two-step-report", static ep => ep.ConfigureConsumer<SqlTwoStepReportConsumer>());
                cfg.ReceiveEndpoint("sql-send-loop-worker", static ep => ep.ConfigureConsumer<SqlSendLoopWorkerConsumer>());
            },
            services =>
            {
                services.AddKeyedSingleton("two-step", twoStepHits);
                services.AddKeyedSingleton("send-loop", sendLoopHits);
            });

        await clientHost.StartAsync(ct);
        try
        {
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            await bus.PublishAsync(new SqlTwoStepEvent("SQL-TS"), static ctx => ctx.RoutingKey = "sql.ts.miss", ct);
            await bus.PublishAsync(new SqlSendLoopEvent("SQL-SL"), static ctx => ctx.RoutingKey = "sql.sl.miss", ct);

            await twoStepHits.WaitForCountAsync(3, ct);
            await sendLoopHits.WaitForCountAsync(3, ct);
            await Task.Delay(500, ct);

            Assert.HasCount(3, twoStepHits.Items, "SQL two-step alternate loop must stop at MaxAlternateRoutingHops=3.");
            Assert.HasCount(3, sendLoopHits.Items, "SQL Send-mediated alternate loop must stop at MaxAlternateRoutingHops=3.");
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task AlternatePublishFaultsLoop_StopsAtMaxAlternateRoutingHops()
    {
        CancellationToken ct = TestContext.CancellationToken;
        const string alternateEndpoint = "unroutable-faults";
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using RoutingTestServerHost server = await RoutingTestServerHost.StartAsync(
            testDb.ConnectionString,
            static opt => opt.AlternateEndpoint = alternateEndpoint,
            ct);

        var recorder = new DeliveryRecorder();
        var altHits = new StringEventRecorder();
        var faultHops = new StringEventRecorder();
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            recorder,
            static cfg =>
            {
                cfg.ReceiveEndpoint(alternateEndpoint, static ep =>
                {
                    ep.PublishFaults = true;
                    ep.ConfigureConsumer<SqlThrowingAlternateConsumer>();
                    ep.BindHeaders<SqlFaultLoopEvent>(new Dictionary<string, string>
                    {
                        [ServiceBrokerHeaders.AlternateReason] = ServiceBrokerHeaders.AlternateReasons.NoMatchingSubscribers,
                    });
                });
                cfg.ReceiveEndpoint("sql-fault-republisher", static ep =>
                {
                    ep.ConfigureConsumer<SqlFaultRepublishingConsumer>();
                });
            },
            services =>
            {
                services.AddKeyedSingleton("fault-alt", altHits);
                services.AddKeyedSingleton("fault-hops", faultHops);
            });

        await clientHost.StartAsync(ct);
        try
        {
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            await bus.PublishAsync(new SqlFaultLoopEvent("SQL-FLT"), static ctx => ctx.RoutingKey = "sql.flt.miss", ct);

            await altHits.WaitForCountAsync(3, ct);
            await faultHops.WaitForCountAsync(3, ct);
            await Task.Delay(500, ct);

            Assert.HasCount(3, altHits.Items, "SQL Fault<T>-mediated alternate loop must stop at MaxAlternateRoutingHops=3.");
            CollectionAssert.AreEqual(ExpectedThreeHops, faultHops.Items.ToArray());
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task TSqlSpPublish_UnderConcurrentReRegistrationWithRcsiOff_NeverMissesMatchingSubscriber()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        await using (var cfgConn = new SqlConnection(testDb.ConnectionString))
        {
            await cfgConn.OpenAsync(ct);
            await using var rcsiOffCmd = new SqlCommand(
                $"ALTER DATABASE [{cfgConn.Database}] SET READ_COMMITTED_SNAPSHOT OFF WITH ROLLBACK IMMEDIATE;",
                cfgConn);
            await rcsiOffCmd.ExecuteNonQueryAsync(ct);

            await using var verifyCmd = new SqlCommand(
                "SELECT is_read_committed_snapshot_on FROM sys.databases WHERE name = DB_NAME();",
                cfgConn);
            Assert.IsFalse(Convert.ToBoolean(await verifyCmd.ExecuteScalarAsync(ct), System.Globalization.CultureInfo.InvariantCulture));
        }

        await using RoutingTestServerHost server = await RoutingTestServerHost.StartAsync(
            testDb.ConnectionString,
            static _ => { },
            ct);

        // Ensure subscriber service endpoint exists in topology.
        IBrokerMessageDispatcher _ = server.Services.GetRequiredService<IBrokerMessageDispatcher>();
        ITopologyStateProvider topologyProvider = server.Services.GetRequiredService<ITopologyStateProvider>();
        EndpointTopologyModel ep = await topologyProvider.RegisterEndpointAsync("ep-lock-race", cancellationToken: ct);
        ISubscriptionStore subStore = server.Services.GetRequiredService<ISubscriptionStore>();

        SubscriptionBinding bindingA = SubscriptionBinding.Create(OrderPlacedUrn, routingKeyPattern: "orders.eu.*");
        SubscriptionBinding bindingB = SubscriptionBinding.Create(OrderPlacedUrn, routingKeyPattern: "orders.#");
        await subStore.UpsertSubscriptionBindingsAsync(
            topologyProvider.CurrentModel.SchemaName,
            ep.EndpointName,
            ep.ServiceUri,
            [bindingA],
            DateTime.UtcNow,
            ct);

        using var stopCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        int zeroMatches = 0;
        int publishedCount = 0;

        Task writerTask = Task.Run(async () =>
        {
            bool useA = false;
            for (int i = 0; i < 60 && !stopCts.Token.IsCancellationRequested; i++)
            {
                useA = !useA;
                await subStore.UpsertSubscriptionBindingsAsync(
                    topologyProvider.CurrentModel.SchemaName,
                    ep.EndpointName,
                    ep.ServiceUri,
                    [useA ? bindingA : bindingB],
                    DateTime.UtcNow,
                    stopCts.Token);
            }
        }, ct);

        Task readerTask = Task.Run(async () =>
        {
            await using var conn = new SqlConnection(testDb.ConnectionString);
            await conn.OpenAsync(stopCts.Token);
            for (int i = 0; i < 120 && !stopCts.Token.IsCancellationRequested; i++)
            {
                await using var spCmd = new SqlCommand("[sb].[sp_Publish]", conn)
                {
                    CommandType = CommandType.StoredProcedure,
                };
                spCmd.Parameters.Add(new SqlParameter("@MessageType", SqlDbType.NVarChar, 256) { Value = OrderPlacedUrn });
                spCmd.Parameters.Add(new SqlParameter("@PayloadJson", SqlDbType.NVarChar, -1) { Value = """{"orderId":"RACE"}""" });
                spCmd.Parameters.Add(new SqlParameter("@RoutingKey", SqlDbType.NVarChar, 255) { Value = "orders.eu.race" });
                SqlParameter matchedParam = spCmd.Parameters.Add(new SqlParameter("@MatchedSubscribers", SqlDbType.Int) { Direction = ParameterDirection.Output });
                await spCmd.ExecuteNonQueryAsync(stopCts.Token);
                int matched = (int)matchedParam.Value;
                Interlocked.Increment(ref publishedCount);
                if (matched == 0)
                {
                    Interlocked.Increment(ref zeroMatches);
                }
            }
        }, ct);

        await Task.WhenAll(writerTask, readerTask);
        Assert.IsGreaterThan(0, publishedCount);
        Assert.AreEqual(0, zeroMatches, $"sp_Publish observed {zeroMatches} zero-subscriber miss(es) out of {publishedCount} publishes during concurrent re-registration with RCSI=OFF.");
    }

    [TestMethod]
    public async Task TSqlSpPublish_InsideOpenCallerTransaction_ReleasesRegistrationLockImmediately()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using RoutingTestServerHost server = await RoutingTestServerHost.StartAsync(
            testDb.ConnectionString,
            static _ => { },
            ct);

        ITopologyStateProvider topologyProvider = server.Services.GetRequiredService<ITopologyStateProvider>();
        EndpointTopologyModel ep = await topologyProvider.RegisterEndpointAsync("ep-session-lock", cancellationToken: ct);
        ISubscriptionStore subStore = server.Services.GetRequiredService<ISubscriptionStore>();

        SubscriptionBinding binding = SubscriptionBinding.Create(OrderPlacedUrn, routingKeyPattern: "orders.eu.*");
        await subStore.UpsertSubscriptionBindingsAsync(
            topologyProvider.CurrentModel.SchemaName,
            ep.EndpointName,
            ep.ServiceUri,
            [binding],
            DateTime.UtcNow,
            ct);

        // 1. Open caller transaction on connA, call sp_Publish, and keep transaction open.
        await using (var connA = new SqlConnection(testDb.ConnectionString))
        {
            await connA.OpenAsync(ct);
            await using SqlTransaction txA = (SqlTransaction)await connA.BeginTransactionAsync(ct);
            await ExecuteSpPublishAsync(connA, txA, OrderPlacedUrn, "orders.eu.open", ct);

            // While txA stays open, both endpoint re-registration and another sp_Publish must complete quickly.
            using var fastCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            fastCts.CancelAfter(TimeSpan.FromSeconds(5));

            await subStore.UpsertSubscriptionBindingsAsync(
                topologyProvider.CurrentModel.SchemaName,
                ep.EndpointName,
                ep.ServiceUri,
                [binding],
                DateTime.UtcNow,
                fastCts.Token);

            await using var connB = new SqlConnection(testDb.ConnectionString);
            await connB.OpenAsync(fastCts.Token);
            await ExecuteSpPublishAsync(connB, null, OrderPlacedUrn, "orders.us.other", fastCts.Token);

            await txA.RollbackAsync(ct);
        }

        // 2. Error-path release verification under BOTH XACT_ABORT OFF and XACT_ABORT ON.
        await using (var corruptConn = new SqlConnection(testDb.ConnectionString))
        {
            await corruptConn.OpenAsync(ct);
            await using var corruptCmd = new SqlCommand(
                "UPDATE [sb].[Subscriptions] SET [HeaderFiltersJson] = N'not-json' WHERE [MessageType] = @msgType;",
                corruptConn);
            corruptCmd.Parameters.Add(new SqlParameter("@msgType", SqlDbType.NVarChar, 256) { Value = OrderPlacedUrn });
            Assert.IsGreaterThan(0, await corruptCmd.ExecuteNonQueryAsync(ct));
        }

        foreach (bool xactAbortOn in new[] { false, true })
        {
            await using var errConn = new SqlConnection(testDb.ConnectionString);
            await errConn.OpenAsync(ct);
            await using var setCmd = new SqlCommand(xactAbortOn ? "SET XACT_ABORT ON;" : "SET XACT_ABORT OFF;", errConn);
            await setCmd.ExecuteNonQueryAsync(ct);

            await using SqlTransaction errTx = (SqlTransaction)await errConn.BeginTransactionAsync(ct);
            await Assert.ThrowsExactlyAsync<SqlException>(() =>
                ExecuteSpPublishAsync(errConn, errTx, OrderPlacedUrn, "orders.eu.boom", ct));
            await errTx.RollbackAsync(ct);

            // Re-registration must succeed immediately without waiting 15 s for a leaked session lock.
            using var fastAfterErrCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            fastAfterErrCts.CancelAfter(TimeSpan.FromSeconds(5));
            await subStore.UpsertSubscriptionBindingsAsync(
                topologyProvider.CurrentModel.SchemaName,
                ep.EndpointName,
                ep.ServiceUri,
                [binding],
                DateTime.UtcNow,
                fastAfterErrCts.Token);

            // Re-corrupt for the next iteration.
            if (!xactAbortOn)
            {
                await using var recorruptCmd = new SqlCommand(
                    "UPDATE [sb].[Subscriptions] SET [HeaderFiltersJson] = N'not-json' WHERE [MessageType] = @msgType;",
                    errConn);
                recorruptCmd.Parameters.Add(new SqlParameter("@msgType", SqlDbType.NVarChar, 256) { Value = OrderPlacedUrn });
                await recorruptCmd.ExecuteNonQueryAsync(ct);
            }
        }
    }

    [TestMethod]
    public async Task TSqlSpPublish_ClientCommandTimeout_DoesNotLeakRegistrationLock()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        await using (var cfgConn = new SqlConnection(testDb.ConnectionString))
        {
            await cfgConn.OpenAsync(ct);
            await using var rcsiOffCmd = new SqlCommand(
                $"ALTER DATABASE [{cfgConn.Database}] SET READ_COMMITTED_SNAPSHOT OFF WITH ROLLBACK IMMEDIATE;",
                cfgConn);
            await rcsiOffCmd.ExecuteNonQueryAsync(ct);
        }

        await using RoutingTestServerHost server = await RoutingTestServerHost.StartAsync(
            testDb.ConnectionString,
            static _ => { },
            ct);

        ITopologyStateProvider topologyProvider = server.Services.GetRequiredService<ITopologyStateProvider>();
        EndpointTopologyModel ep = await topologyProvider.RegisterEndpointAsync("ep-timeout-lock", cancellationToken: ct);
        ISubscriptionStore subStore = server.Services.GetRequiredService<ISubscriptionStore>();
        SubscriptionBinding binding = SubscriptionBinding.Create(OrderPlacedUrn, routingKeyPattern: "orders.eu.*");
        await subStore.UpsertSubscriptionBindingsAsync(
            topologyProvider.CurrentModel.SchemaName,
            ep.EndpointName,
            ep.ServiceUri,
            [binding],
            DateTime.UtcNow,
            ct);

        foreach (bool withCallerTx in new[] { false, true })
        {
            await using var blockerConn = new SqlConnection(testDb.ConnectionString);
            await blockerConn.OpenAsync(ct);
            await using SqlTransaction blockerTx = (SqlTransaction)await blockerConn.BeginTransactionAsync(ct);
            await using (var lockCmd = new SqlCommand(
                "SELECT TOP (1) 1 FROM [sb].[Subscriptions] WITH (TABLOCKX, HOLDLOCK);",
                blockerConn,
                blockerTx))
            {
                await lockCmd.ExecuteScalarAsync(ct);
            }

            // Pooled connection (do NOT call ClearPool) times out inside sp_Publish.
            await using (var victimConn = new SqlConnection(testDb.ConnectionString))
            {
                await victimConn.OpenAsync(ct);
                SqlTransaction? victimTx = withCallerTx
                    ? (SqlTransaction)await victimConn.BeginTransactionAsync(ct)
                    : null;
                try
                {
                    await using var spCmd = new SqlCommand("[sb].[sp_Publish]", victimConn, victimTx)
                    {
                        CommandType = CommandType.StoredProcedure,
                        CommandTimeout = 2,
                    };
                    spCmd.Parameters.Add(new SqlParameter("@MessageType", SqlDbType.NVarChar, 256) { Value = OrderPlacedUrn });
                    spCmd.Parameters.Add(new SqlParameter("@PayloadJson", SqlDbType.NVarChar, -1) { Value = """{"orderId":"TMO"}""" });
                    spCmd.Parameters.Add(new SqlParameter("@RoutingKey", SqlDbType.NVarChar, 255) { Value = "orders.eu.tmo" });
                    spCmd.Parameters.Add(new SqlParameter("@MatchedSubscribers", SqlDbType.Int) { Direction = ParameterDirection.Output });

                    await Assert.ThrowsExactlyAsync<SqlException>(() => spCmd.ExecuteNonQueryAsync(ct));
                }
                finally
                {
                    if (victimTx is not null)
                    {
                        try
                        {
                            await victimTx.RollbackAsync(ct);
                        }
                        catch (InvalidOperationException)
                        {
                        }

                        await victimTx.DisposeAsync();
                    }
                }
            }

            await blockerTx.RollbackAsync(ct);

            // Registration must succeed immediately without hitting the 15 s sp_getapplock timeout.
            using var fastCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            fastCts.CancelAfter(TimeSpan.FromSeconds(5));
            await subStore.UpsertSubscriptionBindingsAsync(
                topologyProvider.CurrentModel.SchemaName,
                ep.EndpointName,
                ep.ServiceUri,
                [binding],
                DateTime.UtcNow,
                fastCts.Token);
        }
    }

    private static async Task ExecuteSpPublishAsync(
        SqlConnection connection,
        SqlTransaction? transaction,
        string messageType,
        string routingKey,
        CancellationToken ct)
    {
        await using var spCmd = new SqlCommand("[sb].[sp_Publish]", connection, transaction)
        {
            CommandType = CommandType.StoredProcedure,
        };
        spCmd.Parameters.Add(new SqlParameter("@MessageType", SqlDbType.NVarChar, 256) { Value = messageType });
        spCmd.Parameters.Add(new SqlParameter("@PayloadJson", SqlDbType.NVarChar, -1) { Value = """{"orderId":"LOCK"}""" });
        spCmd.Parameters.Add(new SqlParameter("@RoutingKey", SqlDbType.NVarChar, 255) { Value = routingKey });
        spCmd.Parameters.Add(new SqlParameter("@MatchedSubscribers", SqlDbType.Int) { Direction = ParameterDirection.Output });
        await spCmd.ExecuteNonQueryAsync(ct);
    }

    private static IHost BuildClientHost(
        Uri grpcAddress,
        DeliveryRecorder recorder,
        Action<IServiceBrokerClientConfigurator> configureEndpoints,
        Action<IServiceCollection>? configureServices = null)
    {
        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.Services.AddSingleton(recorder);
        configureServices?.Invoke(builder.Services);
        builder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = grpcAddress;
                opt.ApplicationName = "it11-routing-client";
            });
            configureEndpoints(cfg);
        });
        return builder.Build();
    }

    [MessageType(OrderPlacedUrn)]
    private sealed record OrderPlaced(string OrderId);

    [MessageType("urn:message:it11:healthy-notice:v1")]
    private sealed record HealthyNotice(string Id);

    [MessageType("urn:message:it11:report-created:v1")]
    private sealed record ReportCreated(string OrderId);

    [MessageType("urn:message:it11:unrelated-event:v1")]
    private sealed record UnrelatedEvent(string Id);

    [MessageType("urn:message:it11:two-step-event:v1")]
    private sealed record SqlTwoStepEvent(string Id);

    [MessageType("urn:message:it11:two-step-report:v1")]
    private sealed record SqlTwoStepReport(string Id);

    [MessageType("urn:message:it11:send-loop-event:v1")]
    private sealed record SqlSendLoopEvent(string Id);

    [MessageType("urn:message:it11:send-loop-cmd:v1")]
    private sealed record SqlSendLoopCmd(string Id);

    [MessageType("urn:message:it11:fault-loop-event:v1")]
    private sealed record SqlFaultLoopEvent(string Id);

    private sealed class HealthyNoticeRecorder
    {
        public ConcurrentQueue<string> Items { get; } = new();

        public async Task WaitForCountAsync(int expectedCount, CancellationToken ct)
        {
            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            timeoutCts.CancelAfter(TimeSpan.FromSeconds(15));
            while (Items.Count < expectedCount)
            {
                await Task.Delay(25, timeoutCts.Token);
            }
        }
    }

    private sealed class StringEventRecorder
    {
        public ConcurrentQueue<string> Items { get; } = new();

        public async Task WaitForCountAsync(int expectedCount, CancellationToken ct)
        {
            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            timeoutCts.CancelAfter(TimeSpan.FromSeconds(15));
            while (Items.Count < expectedCount)
            {
                await Task.Delay(25, timeoutCts.Token);
            }
        }
    }

    private sealed class HealthyNoticeConsumer(HealthyNoticeRecorder recorder) : IConsumer<HealthyNotice>
    {
        public Task ConsumeAsync(ConsumeContext<HealthyNotice> context, CancellationToken cancellationToken = default)
        {
            recorder.Items.Enqueue(context.Message.Id);
            return Task.CompletedTask;
        }
    }

    private sealed class AltOrderToReportConsumer(DeliveryRecorder recorder) : IConsumer<OrderPlaced>
    {
        public async Task ConsumeAsync(ConsumeContext<OrderPlaced> context, CancellationToken cancellationToken = default)
        {
            recorder.Record("unroutable-orders", context);
            await context.PublishAsync(new ReportCreated(context.Message.OrderId), cancellationToken);
            await context.PublishAsync(
                new OrderPlaced(context.Message.OrderId + "-loop"),
                static ctx => ctx.RoutingKey = "orders.missing.hop",
                cancellationToken);
        }
    }

    private sealed class SqlTwoStepAltConsumer([FromKeyedServices("two-step")] StringEventRecorder recorder) : IConsumer<SqlTwoStepEvent>
    {
        public Task ConsumeAsync(ConsumeContext<SqlTwoStepEvent> context, CancellationToken cancellationToken = default)
        {
            recorder.Items.Enqueue(context.Message.Id);
            return context.PublishAsync(new SqlTwoStepReport(context.Message.Id), cancellationToken);
        }
    }

    private sealed class SqlTwoStepReportConsumer : IConsumer<SqlTwoStepReport>
    {
        public Task ConsumeAsync(ConsumeContext<SqlTwoStepReport> context, CancellationToken cancellationToken = default) =>
            context.PublishAsync(new SqlTwoStepEvent(context.Message.Id), static ctx => ctx.RoutingKey = "sql.ts.miss", cancellationToken);
    }

    private sealed class SqlSendLoopAltConsumer([FromKeyedServices("send-loop")] StringEventRecorder recorder) : IConsumer<SqlSendLoopEvent>
    {
        public async Task ConsumeAsync(ConsumeContext<SqlSendLoopEvent> context, CancellationToken cancellationToken = default)
        {
            recorder.Items.Enqueue(context.Message.Id);
            ISendEndpoint worker = await context.GetSendEndpointAsync("sql-send-loop-worker", cancellationToken);
            await worker.SendAsync(new SqlSendLoopCmd(context.Message.Id), cancellationToken);
        }
    }

    private sealed class SqlSendLoopWorkerConsumer : IConsumer<SqlSendLoopCmd>
    {
        public Task ConsumeAsync(ConsumeContext<SqlSendLoopCmd> context, CancellationToken cancellationToken = default) =>
            context.PublishAsync(new SqlSendLoopEvent(context.Message.Id), static ctx => ctx.RoutingKey = "sql.sl.miss", cancellationToken);
    }

    private sealed class SqlThrowingAlternateConsumer([FromKeyedServices("fault-alt")] StringEventRecorder recorder) : IConsumer<SqlFaultLoopEvent>
    {
        public Task ConsumeAsync(ConsumeContext<SqlFaultLoopEvent> context, CancellationToken cancellationToken = default)
        {
            recorder.Items.Enqueue(context.Message.Id);
            throw new InvalidOperationException("Simulated alternate consumer failure.");
        }
    }

    private sealed class SqlFaultRepublishingConsumer([FromKeyedServices("fault-hops")] StringEventRecorder faultHops) : IConsumer<Fault<SqlFaultLoopEvent>>
    {
        public Task ConsumeAsync(ConsumeContext<Fault<SqlFaultLoopEvent>> context, CancellationToken cancellationToken = default)
        {
            faultHops.Items.Enqueue(context.Headers.TryGetValue(ServiceBrokerHeaders.AlternateHops, out string? h) ? h : string.Empty);
            return context.PublishAsync(
                new SqlFaultLoopEvent(context.Message.Message.Id),
                static ctx => ctx.RoutingKey = "sql.flt.miss",
                cancellationToken);
        }
    }

    private sealed class ReportToUnrelatedConsumer([FromKeyedServices("reports")] StringEventRecorder recorder) : IConsumer<ReportCreated>
    {
        public async Task ConsumeAsync(ConsumeContext<ReportCreated> context, CancellationToken cancellationToken = default)
        {
            recorder.Items.Enqueue(context.Message.OrderId);
            await context.PublishAsync(
                new UnrelatedEvent("UNRELATED-" + context.Message.OrderId),
                static ctx => ctx.RoutingKey = "unrelated.missing",
                cancellationToken);
        }
    }

    private sealed class UnrelatedAlternateConsumer([FromKeyedServices("unrelated-alt")] StringEventRecorder recorder) : IConsumer<UnrelatedEvent>
    {
        public Task ConsumeAsync(ConsumeContext<UnrelatedEvent> context, CancellationToken cancellationToken = default)
        {
            recorder.Items.Enqueue(context.Message.Id);
            return Task.CompletedTask;
        }
    }

    private sealed record RecordedDelivery(
        string OrderId,
        string? RoutingKey,
        IReadOnlyDictionary<string, string> Headers);

    private sealed class DeliveryRecorder
    {
        private readonly ConcurrentDictionary<string, ConcurrentQueue<RecordedDelivery>> _deliveries = new(StringComparer.Ordinal);

        public void Record(string endpoint, ConsumeContext<OrderPlaced> context)
        {
            ConcurrentQueue<RecordedDelivery> queue = _deliveries.GetOrAdd(endpoint, static _ => new ConcurrentQueue<RecordedDelivery>());
            queue.Enqueue(new RecordedDelivery(
                context.Message.OrderId,
                context.RoutingKey,
                new Dictionary<string, string>(context.Headers, StringComparer.OrdinalIgnoreCase)));
        }

        public IReadOnlyList<RecordedDelivery> GetDeliveries(string endpoint) =>
            _deliveries.TryGetValue(endpoint, out ConcurrentQueue<RecordedDelivery>? queue)
                ? [.. queue]
                : [];

        public async Task WaitForCountAsync(string endpoint, int expectedCount, CancellationToken ct)
        {
            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            timeoutCts.CancelAfter(TimeSpan.FromSeconds(15));

            while (GetDeliveries(endpoint).Count < expectedCount)
            {
                await Task.Delay(25, timeoutCts.Token);
            }
        }
    }

    private sealed class EuOrderConsumer(DeliveryRecorder recorder) : IConsumer<OrderPlaced>
    {
        public Task ConsumeAsync(ConsumeContext<OrderPlaced> context, CancellationToken cancellationToken = default)
        {
            recorder.Record("ep-eu", context);
            return Task.CompletedTask;
        }
    }

    private sealed class UsOrderConsumer(DeliveryRecorder recorder) : IConsumer<OrderPlaced>
    {
        public Task ConsumeAsync(ConsumeContext<OrderPlaced> context, CancellationToken cancellationToken = default)
        {
            recorder.Record("ep-us", context);
            return Task.CompletedTask;
        }
    }

    private sealed class AllOrderConsumer(DeliveryRecorder recorder) : IConsumer<OrderPlaced>
    {
        public Task ConsumeAsync(ConsumeContext<OrderPlaced> context, CancellationToken cancellationToken = default)
        {
            recorder.Record("ep-all", context);
            return Task.CompletedTask;
        }
    }

    private sealed class AllHeaderConsumer(DeliveryRecorder recorder) : IConsumer<OrderPlaced>
    {
        public Task ConsumeAsync(ConsumeContext<OrderPlaced> context, CancellationToken cancellationToken = default)
        {
            recorder.Record("ep-all-hdr", context);
            return Task.CompletedTask;
        }
    }

    private sealed class AnyHeaderConsumer(DeliveryRecorder recorder) : IConsumer<OrderPlaced>
    {
        public Task ConsumeAsync(ConsumeContext<OrderPlaced> context, CancellationToken cancellationToken = default)
        {
            recorder.Record("ep-any-hdr", context);
            return Task.CompletedTask;
        }
    }

    private sealed class CombinedConsumer(DeliveryRecorder recorder) : IConsumer<OrderPlaced>
    {
        public Task ConsumeAsync(ConsumeContext<OrderPlaced> context, CancellationToken cancellationToken = default)
        {
            recorder.Record("ep-combined", context);
            return Task.CompletedTask;
        }
    }

    private sealed class TSqlSourceConsumer(DeliveryRecorder recorder) : IConsumer<OrderPlaced>
    {
        public Task ConsumeAsync(ConsumeContext<OrderPlaced> context, CancellationToken cancellationToken = default)
        {
            recorder.Record("ep-tsql", context);
            return Task.CompletedTask;
        }
    }

    private sealed class MultiBindingConsumer(DeliveryRecorder recorder) : IConsumer<OrderPlaced>
    {
        public Task ConsumeAsync(ConsumeContext<OrderPlaced> context, CancellationToken cancellationToken = default)
        {
            recorder.Record("ep-multi", context);
            return Task.CompletedTask;
        }
    }

    private sealed class AlternateConsumer(DeliveryRecorder recorder) : IConsumer<OrderPlaced>
    {
        public Task ConsumeAsync(ConsumeContext<OrderPlaced> context, CancellationToken cancellationToken = default)
        {
            recorder.Record("unroutable-orders", context);
            return Task.CompletedTask;
        }
    }

    private sealed class RepublishingAlternateConsumer(DeliveryRecorder recorder) : IConsumer<OrderPlaced>
    {
        public async Task ConsumeAsync(ConsumeContext<OrderPlaced> context, CancellationToken cancellationToken = default)
        {
            recorder.Record("unroutable-orders", context);
            await context.PublishAsync(
                new OrderPlaced(context.Message.OrderId + "-repub"),
                ctx => ctx.RoutingKey = context.RoutingKey,
                cancellationToken);
        }
    }

    private sealed class RoutingTestServerHost : IAsyncDisposable
    {
        private readonly WebApplication _app;

        private RoutingTestServerHost(WebApplication app, Uri httpAddress, Uri grpcAddress)
        {
            _app = app;
            HttpAddress = httpAddress;
            GrpcAddress = grpcAddress;
        }

        public Uri HttpAddress { get; }
        public Uri GrpcAddress { get; }
        public IServiceProvider Services => _app.Services;

        public static async Task<RoutingTestServerHost> StartAsync(
            string sqlConnectionString,
            Action<SqlServerTransportOptions> configureSql,
            CancellationToken ct)
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.SetMinimumLevel(LogLevel.Warning);

            builder.WebHost.ConfigureKestrel(static kestrel =>
            {
                kestrel.Listen(IPAddress.Loopback, 0, static listen => listen.Protocols = HttpProtocols.Http1);
                kestrel.Listen(IPAddress.Loopback, 0, static listen => listen.Protocols = HttpProtocols.Http2);
            });

            builder.Services.AddServiceBrokerService(opt =>
            {
                opt.ConnectionString = sqlConnectionString;
                opt.ProvisioningMode = ProvisioningMode.AutoCreate;
                configureSql(opt);
            });

            WebApplication app = builder.Build();
            app.MapServiceBrokerGrpc();
            app.MapServiceBrokerManagementApi();

            await app.StartAsync(ct).ConfigureAwait(false);

            IServer server = app.Services.GetRequiredService<IServer>();
            string[] addresses = [.. server.Features.Get<IServerAddressesFeature>()!.Addresses];
            return new RoutingTestServerHost(app, new Uri(addresses[0]), new Uri(addresses[1]));
        }

        public async ValueTask DisposeAsync()
        {
            await _app.StopAsync(CancellationToken.None).ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
        }
    }
}
