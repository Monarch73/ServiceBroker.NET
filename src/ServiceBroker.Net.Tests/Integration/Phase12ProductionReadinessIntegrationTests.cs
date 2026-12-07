using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Net;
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
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Health;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Tests.Fixtures;
using Testcontainers.MsSql;

namespace ServiceBroker.Net.Tests.Integration;

/// <summary>
/// Phase 12 real SQL Server integration tests covering:
/// <c>IT-SEC-01</c> (least-privilege runtime SQL user with ZERO DDL rights running Send, Publish, Request/Response via static reply endpoint, Delayed Retry, DLQ &amp; HealthCheck, <c>NFR-009</c>),
/// <c>FR-044</c> (real SQL TTL expiration &amp; <c>EndpointRoutingOptions</c> <c>RelatedConversationGroupId</c> verification), and
/// <c>IT-COMP-02</c> (SQL Server 2019 full compatibility matrix alongside SQL Server 2022, <c>NFR-016</c>).
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed partial class Phase12ProductionReadinessIntegrationTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task LeastPrivilegeRuntimeRoleExecutesFullLifecycleWithZeroDdlPermissions()
    {
        // IT-SEC-01: NFR-009, OQ-03
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);

        // 1. Provision topology + least-privilege role grants offline as DBA (sa) using TopologyScriptGenerator
        var topologyOptions = new TopologyOptions
        {
            SchemaName = "sb",
            ReplyEndpointName = "svc0",
        };
        topologyOptions.Endpoints.Add(new EndpointTopologyDefinition("sec-orders"));
        topologyOptions.Endpoints.Add(new EndpointTopologyDefinition("sec-events"));
        topologyOptions.Endpoints.Add(new EndpointTopologyDefinition("sec-dlq"));
        TopologyModel model = TopologyModel.Build(topologyOptions);

        string roleName = "sb_service_runtime";
        string loginName = $"sb_lp_{Guid.NewGuid():N}"[..24];
        string loginPassword = $"Lp!{Guid.NewGuid():N}Aa9";

        string provisionScript = TopologyScriptGenerator.GenerateProvisioningScript(model, grantRoleName: roleName);

        await using (var saConn = new SqlConnection(testDb.ConnectionString))
        {
            await saConn.OpenAsync(TestContext.CancellationToken);

            // Create SQL login + database user + least-privilege role (ZERO DDL rights!)
            await using (var setupLogin = new SqlCommand(
                $"""
                 CREATE LOGIN [{loginName}] WITH PASSWORD = N'{loginPassword}', CHECK_POLICY = OFF;
                 CREATE USER [{loginName}] FOR LOGIN [{loginName}];
                 CREATE ROLE [{roleName}];
                 ALTER ROLE [{roleName}] ADD MEMBER [{loginName}];
                 """,
                saConn))
            {
                await setupLogin.ExecuteNonQueryAsync(TestContext.CancellationToken);
            }
        }

        string? restrictedConnectionString = null;
        try
        {
            await ExecuteBatchedScriptAsync(testDb.ConnectionString, provisionScript, TestContext.CancellationToken);

            // Build restricted least-privilege connection string (NO db_owner, NO db_ddladmin, NO CREATE QUEUE/SERVICE!)
            var restrictedBuilder = new SqlConnectionStringBuilder(testDb.ConnectionString)
            {
                UserID = loginName,
                Password = loginPassword,
            };
            restrictedConnectionString = restrictedBuilder.ConnectionString;

            // Verify restricted login genuinely lacks DDL privileges
            await using (var checkDdlConn = new SqlConnection(restrictedBuilder.ConnectionString))
            {
                await checkDdlConn.OpenAsync(TestContext.CancellationToken);
                await Assert.ThrowsExactlyAsync<SqlException>(async () =>
                {
                    await using var ddlCmd = new SqlCommand("CREATE QUEUE [sb].[q_unauthorized_ddl_test];", checkDdlConn);
                    await ddlCmd.ExecuteNonQueryAsync(TestContext.CancellationToken);
                });
            }

            // 2. Start ServiceBroker.Net.Service with ValidateOnly + static ReplyEndpointName under the restricted login!
            await using DualPortHost server = await DualPortHost.StartAsync(
                restrictedBuilder.ConnectionString,
                opt =>
                {
                    opt.ProvisioningMode = ProvisioningMode.ValidateOnly;
                    opt.ReplyEndpointName = "svc0";
                    opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                    opt.Endpoints.Add(new EndpointTopologyDefinition("sec-orders"));
                    opt.Endpoints.Add(new EndpointTopologyDefinition("sec-events"));
                    opt.Endpoints.Add(new EndpointTopologyDefinition("sec-dlq"));
                },
                TestContext.CancellationToken);

            var state = new LeastPrivState();
            HostApplicationBuilder clientBuilder = Host.CreateApplicationBuilder();
            clientBuilder.Logging.SetMinimumLevel(LogLevel.Warning);
            clientBuilder.Services.AddSingleton(state);
            clientBuilder.Services.AddServiceBrokerClient(cfg =>
            {
                cfg.UseBrokerService(opt =>
                {
                    opt.ServiceAddress = server.GrpcAddress;
                    opt.ApplicationName = "it-sec-01-client";
                    opt.ShutdownTimeout = TimeSpan.FromSeconds(3);
                });
                cfg.ReceiveEndpoint("sec-orders", ep =>
                {
                    ep.ConfigureConsumer<SecOrderAndRequestConsumer>();
                    ep.UseDelayedRedelivery(r => r.Intervals(TimeSpan.FromSeconds(1)));
                });
                cfg.ReceiveEndpoint("sec-events", ep => ep.ConfigureConsumer<SecEventConsumer>());
                cfg.ReceiveEndpoint("sec-dlq", ep => ep.ConfigureConsumer<SecAlwaysFailConsumer>());
            });

            using IHost clientHost = clientBuilder.Build();
            using var http = new HttpClient { BaseAddress = server.HttpAddress };

            await clientHost.StartAsync(TestContext.CancellationToken);
            try
            {
                IBus bus = clientHost.Services.GetRequiredService<IBus>();

                // (a) Health check works under least-privilege login (gracefully degrades VIEW DATABASE STATE if denied)
                using HttpResponseMessage readyResp = await http.GetAsync("/health/ready", TestContext.CancellationToken);
                Assert.AreEqual(HttpStatusCode.OK, readyResp.StatusCode, "Health check must return 200 OK under least-privilege login (IT-SEC-01).");

                // (b) Point-to-point Send + Tier 2 DialogTimer Delayed Redelivery
                ISendEndpoint orders = await bus.GetSendEndpointAsync("sec-orders", TestContext.CancellationToken);
                await orders.SendAsync(new SecOrderCommand("LP-DELAY-1", FailOnce: true), TestContext.CancellationToken);

                // (c) Publish/Subscribe multicast fan-out
                await bus.PublishAsync(new SecOrderEvent("LP-EVT-1"), TestContext.CancellationToken);

                // (d) Request/Response via static pre-provisioned reply queue [sb].[q_reply_svc0] (zero runtime DDL!)
                IRequestClient<SecStatusRequest> reqClient = bus.CreateRequestClient<SecStatusRequest>("sec-orders", TimeSpan.FromSeconds(10));
                Response<SecStatusReply> reply = await reqClient.GetResponseAsync<SecStatusReply>(new SecStatusRequest("LP-REQ-1"), TestContext.CancellationToken);
                Assert.AreEqual("OK:LP-REQ-1", reply.Message.Status);

                // (e) DLQ routing under least-privilege login
                ISendEndpoint dlqEp = await bus.GetSendEndpointAsync("sec-dlq", TestContext.CancellationToken);
                await dlqEp.SendAsync(new SecOrderCommand("LP-DLQ-1", FailOnce: false), TestContext.CancellationToken);

                await Task.WhenAll(
                    state.OrderRedelivered.Task.WaitAsync(TimeSpan.FromSeconds(15), TestContext.CancellationToken),
                    state.EventReceived.Task.WaitAsync(TimeSpan.FromSeconds(15), TestContext.CancellationToken));

                // Confirm DLQ entry arrived in [sb].[q_sec_dlq_dlq]
                var sw = Stopwatch.StartNew();
                int dlqCount = 0;
                while (sw.Elapsed < TimeSpan.FromSeconds(10))
                {
                    await using var verifyConn = new SqlConnection(testDb.ConnectionString);
                    await verifyConn.OpenAsync(TestContext.CancellationToken);
                    await using var countCmd = new SqlCommand("SELECT COUNT(*) FROM [sb].[q_sec_dlq_dlq];", verifyConn);
                    dlqCount = Convert.ToInt32(await countCmd.ExecuteScalarAsync(TestContext.CancellationToken), CultureInfo.InvariantCulture);
                    if (dlqCount >= 1)
                    {
                        break;
                    }

                    await Task.Delay(TimeSpan.FromMilliseconds(150), TestContext.CancellationToken);
                }

                Assert.IsGreaterThanOrEqualTo(1, dlqCount, "DLQ message must arrive cleanly under least-privilege login.");
            }
            finally
            {
                await clientHost.StopAsync(CancellationToken.None);
            }
        }
        finally
        {
            // Clean up server-level test login
            var masterBuilder = new SqlConnectionStringBuilder(testDb.ConnectionString) { InitialCatalog = "master" };
            using (var testPool = new SqlConnection(testDb.ConnectionString))
            {
                SqlConnection.ClearPool(testPool);
            }

            if (restrictedConnectionString is not null)
            {
                using var restrictedPool = new SqlConnection(restrictedConnectionString);
                SqlConnection.ClearPool(restrictedPool);
            }

            await using var masterConn = new SqlConnection(masterBuilder.ConnectionString);
            await masterConn.OpenAsync(CancellationToken.None);
            await using var dropLogin = new SqlCommand(
                $"IF EXISTS (SELECT 1 FROM sys.server_principals WHERE name = N'{loginName}') DROP LOGIN [{loginName}];",
                masterConn);
            await dropLogin.ExecuteNonQueryAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task ExpiredMessageTtlAndEndpointRoutingRelatedConversationGroupWorkAgainstRealSqlServer()
    {
        // FR-044: TTL MoveToDeadLetter + EndpointRoutingOptions.RelatedConversationGroupId
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        Guid sharedGroupId = Guid.NewGuid();

        await using DualPortHost server = await DualPortHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.EndpointRoutes["fr44-routed"] = new EndpointRoutingOptions
                {
                    DialogPoolSizeOverride = 2,
                    RelatedConversationGroupId = sharedGroupId,
                };
            },
            TestContext.CancellationToken);

        // Pre-provision endpoints before sending expired message
        BrokerEngine engine = server.Services.GetRequiredService<BrokerEngine>();
        await engine.RegisterEndpointAsync("fr44-ttl-dlq", cancellationToken: TestContext.CancellationToken);
        await engine.RegisterEndpointAsync("fr44-routed", cancellationToken: TestContext.CancellationToken);

        // 1. Send message with 300ms TTL while NO consumer is attached yet, then wait 600ms so it expires in SQL queue!
        HostApplicationBuilder producerBuilder = Host.CreateApplicationBuilder();
        producerBuilder.Logging.SetMinimumLevel(LogLevel.Warning);
        producerBuilder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = server.GrpcAddress;
                opt.ApplicationName = "fr44-producer";
            });
        });
        using IHost producerHost = producerBuilder.Build();
        await producerHost.StartAsync(TestContext.CancellationToken);
        try
        {
            IBus producerBus = producerHost.Services.GetRequiredService<IBus>();
            ISendEndpoint ttlEp = await producerBus.GetSendEndpointAsync("fr44-ttl-dlq", TestContext.CancellationToken);
            await ttlEp.SendAsync(new SecOrderCommand("EXPIRED-IN-QUEUE", false), ctx => ctx.TimeToLive = TimeSpan.FromMilliseconds(300), TestContext.CancellationToken);

            // Also send 2 messages to fr44-routed (should both share RelatedConversationGroupId!)
            ISendEndpoint routedEp = await producerBus.GetSendEndpointAsync("fr44-routed", TestContext.CancellationToken);
            await routedEp.SendAsync(new SecOrderCommand("ROUTED-1", false), TestContext.CancellationToken);
            await routedEp.SendAsync(new SecOrderCommand("ROUTED-2", false), TestContext.CancellationToken);
        }
        finally
        {
            await producerHost.StopAsync(CancellationToken.None);
        }

        // Verify SQL sys.conversation_endpoints honored RelatedConversationGroupId on initiator dialogs
        await using (var conn = new SqlConnection(testDb.ConnectionString))
        {
            await conn.OpenAsync(TestContext.CancellationToken);
            await using var cmd = new SqlCommand(
                """
                SELECT COUNT(*)
                FROM sys.conversation_endpoints
                WHERE far_service = N'//servicebroker.net/services/fr44-routed'
                  AND conversation_group_id = @groupId;
                """,
                conn);
            cmd.Parameters.AddWithValue("@groupId", sharedGroupId);
            int matchedDialogs = Convert.ToInt32(await cmd.ExecuteScalarAsync(TestContext.CancellationToken), CultureInfo.InvariantCulture);
            Assert.IsGreaterThanOrEqualTo(1, matchedDialogs, "EndpointRoutingOptions.RelatedConversationGroupId must be applied to SQL BEGIN DIALOG CONVERSATION (FR-044).");
        }

        // Wait past the 300ms TTL before attaching consumer
        await Task.Delay(TimeSpan.FromMilliseconds(600), TestContext.CancellationToken);

        var ttlState = new TtlConsumerState();
        HostApplicationBuilder consumerBuilder = Host.CreateApplicationBuilder();
        consumerBuilder.Logging.SetMinimumLevel(LogLevel.Warning);
        consumerBuilder.Services.AddSingleton(ttlState);
        consumerBuilder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = server.GrpcAddress;
                opt.ApplicationName = "fr44-consumer";
                opt.ShutdownTimeout = TimeSpan.FromSeconds(2);
            });
            cfg.ReceiveEndpoint("fr44-ttl-dlq", ep =>
            {
                ep.ExpiredMessagePolicy = ExpiredMessagePolicy.MoveToDeadLetter;
                ep.ConfigureConsumer<TtlTrackingConsumer>();
            });
        });

        using IHost consumerHost = consumerBuilder.Build();
        await consumerHost.StartAsync(TestContext.CancellationToken);
        try
        {
            DeadLetterEnvelope? dlqEntry = null;
            var sw = Stopwatch.StartNew();
            while (sw.Elapsed < TimeSpan.FromSeconds(10))
            {
                await using var conn = new SqlConnection(testDb.ConnectionString);
                await conn.OpenAsync(TestContext.CancellationToken);
                await using var cmd = new SqlCommand("SELECT TOP (1) message_body FROM [sb].[q_fr44_ttl_dlq_dlq];", conn);
                object? bodyObj = await cmd.ExecuteScalarAsync(TestContext.CancellationToken);
                if (bodyObj is byte[] bytes && bytes.Length > 0)
                {
                    dlqEntry = DeadLetterRouter.DeserializeDeadLetterEnvelope(bytes);
                    break;
                }

                await Task.Delay(TimeSpan.FromMilliseconds(150), TestContext.CancellationToken);
            }

            Assert.IsNotNull(dlqEntry, "Expired message must be routed to native DLQ under ExpiredMessagePolicy.MoveToDeadLetter (FR-044).");
            Assert.AreEqual(DeadLetterReason.MessageExpired, dlqEntry.Reason);
            Assert.AreEqual(0, ttlState.InvokedCount, "Expired message must never invoke IConsumer<T> (FR-044).");
        }
        finally
        {
            await consumerHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task CoreMessagingLifecycleSucceedsOnSqlServer2019CompatibilityMatrix()
    {
        // IT-COMP-02: NFR-016 (SQL Server 2019 Linux container compatibility matrix alongside 2022)
        string? external2019 = Environment.GetEnvironmentVariable("SERVICEBROKER_TEST_SQL2019_CONNECTION");
        MsSqlContainer? sql2019Container = null;
        string? masterConnStr = null;
        string? dbConnStr = null;
        string dbName = $"sb_test_sql2019_{Guid.NewGuid():N}"[..28];
        try
        {
            if (!string.IsNullOrWhiteSpace(external2019))
            {
                masterConnStr = new SqlConnectionStringBuilder(external2019) { InitialCatalog = "master" }.ConnectionString;
            }
            else
            {
                sql2019Container = new MsSqlBuilder("mcr.microsoft.com/mssql/server:2019-latest").Build();
                await sql2019Container.StartAsync(TestContext.CancellationToken);
                masterConnStr = new SqlConnectionStringBuilder(sql2019Container.GetConnectionString()) { InitialCatalog = "master" }.ConnectionString;
            }

            await using (var master = new SqlConnection(masterConnStr))
            {
                await master.OpenAsync(TestContext.CancellationToken);
                await using var createDb = new SqlCommand(
                    $"CREATE DATABASE [{dbName}]; ALTER DATABASE [{dbName}] SET ENABLE_BROKER WITH ROLLBACK IMMEDIATE;",
                    master);
                await createDb.ExecuteNonQueryAsync(TestContext.CancellationToken);

                await using var verCmd = new SqlCommand("SELECT CAST(SERVERPROPERTY('ProductMajorVersion') AS INT);", master);
                int majorVersion = Convert.ToInt32(await verCmd.ExecuteScalarAsync(TestContext.CancellationToken), CultureInfo.InvariantCulture);
                Assert.AreEqual(15, majorVersion, "Expected SQL Server 2019 (ProductMajorVersion == 15) for IT-COMP-02.");
            }

            dbConnStr = new SqlConnectionStringBuilder(masterConnStr) { InitialCatalog = dbName }.ConnectionString;
            await using DualPortHost server = await DualPortHost.StartAsync(dbConnStr, opt => opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1), TestContext.CancellationToken);

            var state = new LeastPrivState();
            HostApplicationBuilder clientBuilder = Host.CreateApplicationBuilder();
            clientBuilder.Logging.SetMinimumLevel(LogLevel.Warning);
            clientBuilder.Services.AddSingleton(state);
            clientBuilder.Services.AddServiceBrokerClient(cfg =>
            {
                cfg.UseBrokerService(opt =>
                {
                    opt.ServiceAddress = server.GrpcAddress;
                    opt.ApplicationName = "it-comp-02-sql2019";
                    opt.ShutdownTimeout = TimeSpan.FromSeconds(3);
                });
                cfg.ReceiveEndpoint("sql19-orders", ep =>
                {
                    ep.ConfigureConsumer<SecOrderAndRequestConsumer>();
                    ep.UseDelayedRedelivery(r => r.Intervals(TimeSpan.FromSeconds(1)));
                });
                cfg.ReceiveEndpoint("sql19-events", ep => ep.ConfigureConsumer<SecEventConsumer>());
            });

            using IHost clientHost = clientBuilder.Build();
            await clientHost.StartAsync(TestContext.CancellationToken);
            try
            {
                IBus bus = clientHost.Services.GetRequiredService<IBus>();
                ISendEndpoint orders = await bus.GetSendEndpointAsync("sql19-orders", TestContext.CancellationToken);
                await orders.SendAsync(new SecOrderCommand("SQL19-1", FailOnce: true), TestContext.CancellationToken);
                await bus.PublishAsync(new SecOrderEvent("SQL19-EVT"), TestContext.CancellationToken);

                IRequestClient<SecStatusRequest> req = bus.CreateRequestClient<SecStatusRequest>("sql19-orders", TimeSpan.FromSeconds(10));
                Response<SecStatusReply> reply = await req.GetResponseAsync<SecStatusReply>(new SecStatusRequest("SQL19-REQ"), TestContext.CancellationToken);
                Assert.AreEqual("OK:SQL19-REQ", reply.Message.Status);

                await Task.WhenAll(
                    state.OrderRedelivered.Task.WaitAsync(TimeSpan.FromSeconds(15), TestContext.CancellationToken),
                    state.EventReceived.Task.WaitAsync(TimeSpan.FromSeconds(15), TestContext.CancellationToken));
            }
            finally
            {
                await clientHost.StopAsync(CancellationToken.None);
            }
        }
        finally
        {
            if (dbConnStr is not null)
            {
                using var dbPool = new SqlConnection(dbConnStr);
                SqlConnection.ClearPool(dbPool);
            }

            if (sql2019Container is not null)
            {
                await sql2019Container.DisposeAsync();
            }
            else if (masterConnStr is not null)
            {
                await using var dropConn = new SqlConnection(masterConnStr);
                await dropConn.OpenAsync(CancellationToken.None);
                await using var dropDbCmd = new SqlCommand(
                    $"""
                    IF DB_ID(@dbName) IS NOT NULL
                    BEGIN
                        ALTER DATABASE [{dbName}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE;
                        DROP DATABASE [{dbName}];
                    END
                    """,
                    dropConn);
                dropDbCmd.Parameters.Add("@dbName", System.Data.SqlDbType.NVarChar, 128).Value = dbName;
                await dropDbCmd.ExecuteNonQueryAsync(CancellationToken.None);
            }
        }
    }

    private static async Task ExecuteBatchedScriptAsync(string connectionString, string script, CancellationToken ct)
    {
        string[] batches = GoSplitterRegex().Split(script);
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
    private static partial Regex GoSplitterRegex();

    private sealed class DualPortHost : IAsyncDisposable
    {
        private readonly WebApplication _app;

        private DualPortHost(WebApplication app, Uri httpAddress, Uri grpcAddress)
        {
            _app = app;
            HttpAddress = httpAddress;
            GrpcAddress = grpcAddress;
        }

        public Uri HttpAddress { get; }
        public Uri GrpcAddress { get; }
        public IServiceProvider Services => _app.Services;

        public static async Task<DualPortHost> StartAsync(
            string sqlConnectionString,
            Action<SqlServerTransportOptions> configure,
            CancellationToken ct)
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.SetMinimumLevel(LogLevel.Warning);

            builder.WebHost.ConfigureKestrel(kestrel =>
            {
                kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http1);
                kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
            });

            builder.Services.AddServiceBrokerService(opt =>
            {
                opt.ConnectionString = sqlConnectionString;
                opt.ProvisioningMode = ProvisioningMode.AutoCreate;
                configure(opt);
            });
            builder.Services.AddHealthChecks().AddServiceBrokerHealthCheck();

            WebApplication app = builder.Build();
            app.MapServiceBrokerHealthChecks();
            app.MapServiceBrokerGrpc();
            await app.StartAsync(ct).ConfigureAwait(false);

            IServer server = app.Services.GetRequiredService<IServer>();
            string[] addresses = server.Features.Get<IServerAddressesFeature>()!.Addresses.ToArray();
            return new DualPortHost(app, new Uri(addresses[0]), new Uri(addresses[1]));
        }

        public async ValueTask DisposeAsync()
        {
            await _app.StopAsync(CancellationToken.None).ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
        }
    }

    [MessageType("urn:message:it12:sec-order-command:v1")]
    private sealed record SecOrderCommand(string OrderId, bool FailOnce);

    [MessageType("urn:message:it12:sec-order-event:v1")]
    private sealed record SecOrderEvent(string EventId);

    [MessageType("urn:message:it12:sec-status-request:v1")]
    private sealed record SecStatusRequest(string OrderId);

    [MessageType("urn:message:it12:sec-status-reply:v1")]
    private sealed record SecStatusReply(string Status);

    private sealed class LeastPrivState
    {
        public TaskCompletionSource OrderRedelivered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource EventReceived { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class SecOrderAndRequestConsumer(LeastPrivState state) : IConsumer<SecOrderCommand>, IConsumer<SecStatusRequest>
    {
        public Task ConsumeAsync(ConsumeContext<SecOrderCommand> context, CancellationToken cancellationToken = default)
        {
            if (context.Message.FailOnce && context.BrokerInfo.RedeliveryAttempt == 0)
            {
                throw new InvalidOperationException("Triggering Tier 2 delayed redelivery under least-privilege role.");
            }

            state.OrderRedelivered.TrySetResult();
            return Task.CompletedTask;
        }

        public Task ConsumeAsync(ConsumeContext<SecStatusRequest> context, CancellationToken cancellationToken = default) =>
            context.RespondAsync(new SecStatusReply($"OK:{context.Message.OrderId}"), cancellationToken);
    }

    private sealed class SecEventConsumer(LeastPrivState state) : IConsumer<SecOrderEvent>
    {
        public Task ConsumeAsync(ConsumeContext<SecOrderEvent> context, CancellationToken cancellationToken = default)
        {
            state.EventReceived.TrySetResult();
            return Task.CompletedTask;
        }
    }

    private sealed class SecAlwaysFailConsumer : IConsumer<SecOrderCommand>
    {
        public Task ConsumeAsync(ConsumeContext<SecOrderCommand> context, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("Deliberate DLQ failure under least-privilege role.");
    }

    private sealed class TtlConsumerState
    {
        private int _invoked;
        public int InvokedCount => Volatile.Read(ref _invoked);
        public void Record() => Interlocked.Increment(ref _invoked);
    }

    private sealed class TtlTrackingConsumer(TtlConsumerState state) : IConsumer<SecOrderCommand>
    {
        public Task ConsumeAsync(ConsumeContext<SecOrderCommand> context, CancellationToken cancellationToken = default)
        {
            state.Record();
            return Task.CompletedTask;
        }
    }
}
