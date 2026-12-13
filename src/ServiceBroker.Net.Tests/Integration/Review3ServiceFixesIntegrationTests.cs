using System.Data;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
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

namespace ServiceBroker.Net.Tests.Integration;

/// <summary>
/// Real SQL Server 2022 + Kestrel integration tests covering Review 3 Service fixes (B1, B2, M1, M2, M3, M4, M6).
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed class Review3ServiceFixesIntegrationTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task DualPortIsolationServesHttpControlPlaneAndGrpcDataPlaneSeparately()
    {
        // B1: Dual-port Kestrel isolation (:httpPort HTTP control plane vs :grpcPort gRPC data plane)
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);

        int httpPort = ReserveEphemeralPort();
        int grpcPort = ReserveEphemeralPort();
        while (grpcPort == httpPort)
        {
            grpcPort = ReserveEphemeralPort();
        }

        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.WebHost.ConfigureKestrel(kestrel =>
        {
            kestrel.Listen(IPAddress.Loopback, httpPort, static listen => listen.Protocols = HttpProtocols.Http1AndHttp2);
            kestrel.Listen(IPAddress.Loopback, grpcPort, static listen => listen.Protocols = HttpProtocols.Http2);
        });

        builder.Services.AddServiceBrokerService(
            opt =>
            {
                opt.ConnectionString = testDb.ConnectionString;
                opt.ProvisioningMode = ProvisioningMode.AutoCreate;
                opt.Endpoints.Add(new EndpointTopologyDefinition("b1-orders"));
            },
            mgmt => mgmt.EnableWebUi = true);
        builder.Services.AddHealthChecks().AddServiceBrokerHealthCheck();

        await using WebApplication app = builder.Build();
        app.UseServiceBrokerPortIsolation(httpPort, grpcPort);
        app.MapServiceBrokerHealthChecks();
        app.MapServiceBrokerGrpc();
        app.MapServiceBrokerManagementApi();
        app.MapServiceBrokerWebUi();

        await app.StartAsync(TestContext.CancellationToken);
        try
        {
            var httpUri = new Uri($"http://127.0.0.1:{httpPort}");
            var grpcUri = new Uri($"http://127.0.0.1:{grpcPort}");

            using var httpClient = new HttpClient { BaseAddress = httpUri };

            // 1. HTTP port serves /health/live, /api/v1/diagnostics/overview, and WebUI /
            using HttpResponseMessage liveResp = await httpClient.GetAsync("/health/live", TestContext.CancellationToken);
            Assert.AreEqual(HttpStatusCode.OK, liveResp.StatusCode);

            using HttpResponseMessage overviewResp = await httpClient.GetAsync("/api/v1/diagnostics/overview", TestContext.CancellationToken);
            Assert.AreEqual(HttpStatusCode.OK, overviewResp.StatusCode);

            using HttpResponseMessage webUiResp = await httpClient.GetAsync("/", TestContext.CancellationToken);
            Assert.AreEqual(HttpStatusCode.OK, webUiResp.StatusCode);

            // 2. HTTP port rejects gRPC requests with 404
            using var grpcOnHttpReq = new HttpRequestMessage(HttpMethod.Post, "/servicebroker.v1.BrokerService/Send")
            {
                Content = new ByteArrayContent([]),
            };
            grpcOnHttpReq.Content.Headers.ContentType = new System.Net.Http.Headers.MediaTypeHeaderValue("application/grpc");
            using HttpResponseMessage grpcOnHttpResp = await httpClient.SendAsync(grpcOnHttpReq, TestContext.CancellationToken);
            Assert.AreEqual(HttpStatusCode.NotFound, grpcOnHttpResp.StatusCode);

            using var http2Handler = new SocketsHttpHandler { EnableMultipleHttp2Connections = true };
            using var http2Client = new HttpClient(http2Handler);

            // 3. gRPC port serves real gRPC RPCs cleanly
            using var grpcTransport = new GrpcBrokerTransport(new ServiceBrokerClientOptions
            {
                ServiceAddress = grpcUri,
                ApplicationName = "b1-integration-client",
            });
            await grpcTransport.RegisterEndpointAsync(
                new ClientEndpointRegistration(
                    EndpointName: "b1-orders",
                    ConcurrencyLimit: 2,
                    ReceiveBatchSize: 1,
                    ReceiveWaitTimeout: TimeSpan.FromSeconds(1),
                    EnableNativePoisonMessageHandling: true,
                    PoisonRollbackThreshold: 3,
                    UnhandledMessagePolicy: UnhandledMessagePolicy.MoveToDeadLetter,
                    ExpiredMessagePolicy: ExpiredMessagePolicy.MoveToDeadLetter,
                    ConsumerBindings: [],
                    EndpointConsumeFilterTypes: [],
                    ImmediateRetryPolicy: RetryPolicyDefinition.Disabled,
                    DelayedRedeliveryPolicy: RetryPolicyDefinition.Disabled),
                TestContext.CancellationToken);

            // 4. gRPC port rejects Management API and WebUI routes with 404 over HTTP/2
            using var overviewOnGrpcReq = new HttpRequestMessage(HttpMethod.Get, new Uri(grpcUri, "/api/v1/diagnostics/overview"))
            {
                Version = HttpVersion.Version20,
                VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            };
            using HttpResponseMessage overviewOnGrpcResp = await http2Client.SendAsync(overviewOnGrpcReq, TestContext.CancellationToken);
            Assert.AreEqual(HttpStatusCode.NotFound, overviewOnGrpcResp.StatusCode);

            using var rootOnGrpcReq = new HttpRequestMessage(HttpMethod.Get, new Uri(grpcUri, "/"))
            {
                Version = HttpVersion.Version20,
                VersionPolicy = HttpVersionPolicy.RequestVersionExact,
            };
            using HttpResponseMessage rootOnGrpcResp = await http2Client.SendAsync(rootOnGrpcReq, TestContext.CancellationToken);
            Assert.AreEqual(HttpStatusCode.NotFound, rootOnGrpcResp.StatusCode);
        }
        finally
        {
            await app.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task BatchedReceiveProcessesRequestAndEndDialogOnSameHandleWithoutQueueDisablement()
    {
        // B2: [Request, EndDialog] on same handle in single RECEIVE TOP(10) batch
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using DualPortHost server = await DualPortHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.Endpoints.Add(new EndpointTopologyDefinition("b2-req"));
            },
            TestContext.CancellationToken);

        BrokerEngine engine = server.Services.GetRequiredService<BrokerEngine>();
        await engine.InitializeAsync(TestContext.CancellationToken);
        EndpointTopologyModel endpoint = await engine.RegisterEndpointAsync("b2-req", enableNativePoisonHandling: true, TestContext.CancellationToken);

        var serializer = new SystemTextJsonMessageSerializer();
        Guid msgId = Guid.CreateVersion7();
        var envelope = new MessageEnvelope
        {
            EnvelopeVersion = "1.0",
            MessageId = msgId,
            MessageType = "urn:message:review3:b2-ping:v1",
            MessageTypes = ["urn:message:review3:b2-ping:v1"],
            SchemaVersion = 1,
            CorrelationId = msgId,
            SentAt = DateTimeOffset.UtcNow,
            SourceService = engine.CurrentModel.BusInitiatorServiceUri,
            DestinationService = endpoint.ServiceUri,
            ResponseService = engine.CurrentModel.BusInitiatorServiceUri,
            ContentType = serializer.ContentType,
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                [ServiceBrokerHeaders.MessageKind] = "request",
            },
            Payload = serializer.SerializePayload(new B2Ping("batch-test"), typeof(B2Ping)),
        };

        IServiceBrokerTransport transport = server.Services.GetRequiredService<IServiceBrokerTransport>();
        await using (SqlConnection conn = await testDb.CreateConnectionFactory().CreateOpenConnectionAsync(TestContext.CancellationToken))
        await using (var tx = (SqlTransaction)await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, TestContext.CancellationToken))
        {
            SqlBrokerTransactionContext txCtx = SqlBrokerTransactionContext.Wrap(conn, tx);
            Guid handle = await transport.BeginDialogAsync(
                txCtx,
                engine.CurrentModel.BusInitiatorServiceUri,
                endpoint.ServiceUri,
                engine.CurrentModel.MessagingContractUri,
                cancellationToken: TestContext.CancellationToken);
            await transport.SendAsync(
                txCtx,
                handle,
                engine.CurrentModel.EnvelopeMessageTypeUri,
                serializer.SerializeEnvelope(envelope),
                TestContext.CancellationToken);
            await transport.EndConversationAsync(txCtx, handle, cancellationToken: TestContext.CancellationToken);
            await tx.CommitAsync(TestContext.CancellationToken);
        }

        var responderState = new B2ResponderState();
        HostApplicationBuilder clientBuilder = Host.CreateApplicationBuilder();
        clientBuilder.Logging.SetMinimumLevel(LogLevel.Warning);
        clientBuilder.Services.AddSingleton(responderState);
        clientBuilder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = server.GrpcAddress;
                opt.ApplicationName = "b2-responder-client";
            });
            cfg.ReceiveEndpoint("b2-req", ep =>
            {
                ep.ConcurrencyLimit = 10;
                ep.ReceiveBatchSize = 10;
                ep.ConfigureConsumer<B2PingResponder>();
            });
        });

        using IHost clientHost = clientBuilder.Build();
        await clientHost.StartAsync(TestContext.CancellationToken);
        try
        {
            await responderState.HandledTcs.Task.WaitAsync(TimeSpan.FromSeconds(15), TestContext.CancellationToken);
            await WaitUntilAsync(
                async () => await CountQueueRowsAsync(testDb, "sb", endpoint.QueueName, TestContext.CancellationToken) == 0,
                TimeSpan.FromSeconds(10),
                TestContext.CancellationToken);

            EndpointReceiveCoordinator coordinator = server.Services.GetRequiredService<EndpointReceiveCoordinator>();
            Assert.AreEqual(0L, coordinator.QueueDisabledDetectionCount);
            Assert.IsTrue(await IsQueueReceiveEnabledAsync(testDb, "sb", endpoint.QueueName, TestContext.CancellationToken));
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task CleanupOrphanedDialogsPreservesFreshEncryptionOffDialogsAndCleansAgedDialogPoolAtomically()
    {
        // M1: ENCRYPTION = OFF security_timestamp='1900-01-01' bug & atomic DialogPool invalidation
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);

        SqlConnectionFactory factory = testDb.CreateConnectionFactory();
        var transport = new SqlServiceBrokerTransport();
        IOptions<SqlServerTransportOptions> transportOpts = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = testDb.ConnectionString,
            ProvisioningMode = ProvisioningMode.AutoCreate,
            Endpoints = { new EndpointTopologyDefinition("m1-orders") },
        });

        var txFactory = new SqlBrokerTransactionFactory(factory);
        var dialogPoolStore = new SqlDialogPoolStore(txFactory);
        var subscriptionStore = new SqlSubscriptionStore(txFactory);
        var delayedRetryStore = new SqlDelayedRetryStore();
        using var dialogPool = new DialogPoolManager(dialogPoolStore, txFactory, transport, transportOpts.Value);
        using var subscriptions = new SubscriptionRegistry(subscriptionStore, transportOpts.Value);
        var multicast = new MulticastPublishEndpoint(dialogPoolStore, transport, subscriptions, dialogPool, transportOpts.Value);
        var provisioner = new TopologyProvisioner(factory);
        using var engine = new BrokerEngine(factory, txFactory, provisioner, dialogPool, multicast, transportOpts);
        await engine.InitializeAsync(TestContext.CancellationToken);

        var serializer = new SystemTextJsonMessageSerializer();
        var sysHandler = new ServiceBrokerSystemMessageHandler(transport);
        using var lifetime = new TestLifetime();
        var dlqRouter = new DeadLetterRouter(dialogPool);
        using var coordinator = new EndpointReceiveCoordinator(
            engine,
            engine,
            txFactory,
            transport,
            transportOpts,
            serializer,
            sysHandler,
            dlqRouter,
            new DelayedRetryScheduler(delayedRetryStore, transport, serializer),
            new PoisonMessageGuard(),
            lifetime,
            Microsoft.Extensions.Logging.Abstractions.NullLogger<EndpointReceiveCoordinator>.Instance);
        var mgmt = new ServiceBrokerManagementService(
            engine,
            engine,
            factory,
            transport,
            dialogPool,
            subscriptions,
            coordinator,
            provisioner,
            sysHandler,
            dlqRouter,
            serializer,
            transportOpts,
            Options.Create(new ManagementOptions { AllowAdministrativeDialogCleanup = true }));

        ReadOnlyMemory<byte> payload = serializer.SerializeEnvelope(new MessageEnvelope
        {
            EnvelopeVersion = "1.0",
            MessageId = Guid.CreateVersion7(),
            MessageType = "urn:message:m1:order:v1",
            MessageTypes = ["urn:message:m1:order:v1"],
            SchemaVersion = 1,
            SentAt = DateTimeOffset.UtcNow,
            SourceService = engine.CurrentModel.BusInitiatorServiceUri,
            ContentType = serializer.ContentType,
            Payload = serializer.SerializePayload(new B2Ping("fresh"), typeof(B2Ping)),
        });

        await engine.SendAsync("m1-orders", payload, cancellationToken: TestContext.CancellationToken);

        // Transition the pooled ENCRYPTION = OFF dialog into 'ER'/'DI' via target-side END CONVERSATION WITH ERROR
        Guid poolHandle;
        await using (SqlConnection conn = await factory.CreateOpenConnectionAsync(TestContext.CancellationToken))
        {
            await using (var poolCmd = new SqlCommand("SELECT TOP (1) [ConversationHandle] FROM [sb].[DialogPool];", conn))
            {
                object? scalar = await poolCmd.ExecuteScalarAsync(TestContext.CancellationToken);
                Assert.IsInstanceOfType<Guid>(scalar);
                poolHandle = (Guid)scalar;
            }

            Guid targetHandle;
            await using (var targetCmd = new SqlCommand(
                """
                SELECT conversation_handle
                FROM sys.conversation_endpoints
                WHERE conversation_id = (
                    SELECT conversation_id FROM sys.conversation_endpoints WHERE conversation_handle = @poolHandle
                )
                  AND is_initiator = 0;
                """,
                conn))
            {
                targetCmd.Parameters.Add(new SqlParameter("@poolHandle", SqlDbType.UniqueIdentifier) { Value = poolHandle });
                object? targetScalar = await targetCmd.ExecuteScalarAsync(TestContext.CancellationToken);
                Assert.IsInstanceOfType<Guid>(targetScalar);
                targetHandle = (Guid)targetScalar;
            }

            await using var errCmd = new SqlCommand(
                "END CONVERSATION @targetHandle WITH ERROR = 50001 DESCRIPTION = N'simulated orphan';",
                conn);
            errCmd.Parameters.Add(new SqlParameter("@targetHandle", SqlDbType.UniqueIdentifier) { Value = targetHandle });
            await errCmd.ExecuteNonQueryAsync(TestContext.CancellationToken);
        }

        await WaitUntilAsync(
            async () =>
            {
                await using SqlConnection checkConn = await factory.CreateOpenConnectionAsync(TestContext.CancellationToken);
                await using var stateCmd = new SqlCommand(
                    "SELECT state FROM sys.conversation_endpoints WHERE conversation_handle = @poolHandle;",
                    checkConn);
                stateCmd.Parameters.Add(new SqlParameter("@poolHandle", SqlDbType.UniqueIdentifier) { Value = poolHandle });
                string? state = await stateCmd.ExecuteScalarAsync(TestContext.CancellationToken) as string;
                return state is "ER" or "DI";
            },
            TimeSpan.FromSeconds(10),
            TestContext.CancellationToken);

        // Fresh ENCRYPTION = OFF dialog (even in ER/DI state) MUST NOT be cleaned up while CreatedAtUtc < OlderThanMinutes
        CleanupDialogsResponse freshCleanup = await mgmt.CleanupOrphanedDialogsAsync(
            new CleanupDialogsRequest(ConfirmForce: true, OlderThanMinutes: 60),
            TestContext.CancellationToken);
        Assert.AreEqual(0, freshCleanup.CleanedUpCount);

        // Age the DialogPool row 2 hours back -> MUST be cleaned AND removed from [sb].[DialogPool] atomically
        await using (SqlConnection conn = await factory.CreateOpenConnectionAsync(TestContext.CancellationToken))
        await using (var ageCmd = new SqlCommand(
            "UPDATE [sb].[DialogPool] SET [CreatedAtUtc] = DATEADD(MINUTE, -120, SYSUTCDATETIME());",
            conn))
        {
            int updated = await ageCmd.ExecuteNonQueryAsync(TestContext.CancellationToken);
            Assert.IsGreaterThanOrEqualTo(1, updated);
        }

        CleanupDialogsResponse agedCleanup = await mgmt.CleanupOrphanedDialogsAsync(
            new CleanupDialogsRequest(ConfirmForce: true, OlderThanMinutes: 60),
            TestContext.CancellationToken);
        Assert.IsGreaterThanOrEqualTo(1, agedCleanup.CleanedUpCount);

        await using (SqlConnection conn = await factory.CreateOpenConnectionAsync(TestContext.CancellationToken))
        await using (var countPoolCmd = new SqlCommand("SELECT COUNT(*) FROM [sb].[DialogPool];", conn))
        {
            int remainingPoolRows = Convert.ToInt32(await countPoolCmd.ExecuteScalarAsync(TestContext.CancellationToken), CultureInfo.InvariantCulture);
            Assert.AreEqual(0, remainingPoolRows, "Cleaned dialog handles must be deleted from [sb].[DialogPool] atomically.");
        }
    }

    [TestMethod]
    public async Task ShutdownTimeoutAbortsSlowInFlightDeliveryAndRollsBackCleanly()
    {
        // M2: ApplicationStopping triggers ShutdownTimeout enforcement while delivery is in-flight
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using DualPortHost server = await DualPortHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ShutdownTimeout = TimeSpan.FromSeconds(1);
                opt.DeliveryLeaseTimeout = TimeSpan.FromSeconds(30);
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.Endpoints.Add(new EndpointTopologyDefinition("m2-slow"));
            },
            TestContext.CancellationToken);

        var slowState = new SlowConsumerState();
        HostApplicationBuilder clientBuilder = Host.CreateApplicationBuilder();
        clientBuilder.Logging.SetMinimumLevel(LogLevel.Warning);
        clientBuilder.Services.AddSingleton(slowState);
        clientBuilder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = server.GrpcAddress;
                opt.ApplicationName = "m2-slow-client";
            });
            cfg.ReceiveEndpoint("m2-slow", ep =>
            {
                ep.ConcurrencyLimit = 1;
                ep.ReceiveBatchSize = 1;
                ep.ConfigureConsumer<SlowConsumer>();
            });
        });

        using IHost clientHost = clientBuilder.Build();
        await clientHost.StartAsync(TestContext.CancellationToken);
        try
        {
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            ISendEndpoint sendEp = await bus.GetSendEndpointAsync("m2-slow", TestContext.CancellationToken);
            await sendEp.SendAsync(new B2Ping("slow-work"), TestContext.CancellationToken);

            await slowState.EnteredTcs.Task.WaitAsync(TimeSpan.FromSeconds(15), TestContext.CancellationToken);

            var sw = Stopwatch.StartNew();
            IHostApplicationLifetime lifetime = server.Services.GetRequiredService<IHostApplicationLifetime>();
            lifetime.StopApplication();
            await server.StopAsync(TestContext.CancellationToken);
            sw.Stop();

            Assert.IsLessThan(6.0, sw.Elapsed.TotalSeconds, $"Shutdown should enforce ~1s ShutdownTimeout (elapsed {sw.Elapsed.TotalSeconds:F2}s).");
            int queueRows = await CountQueueRowsAsync(testDb, "sb", "q_m2_slow", TestContext.CancellationToken);
            Assert.AreEqual(1, queueRows, "Aborted in-flight delivery must roll back cleanly to [sb].[q_m2_slow].");
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task LeastPrivilegeRoleCanPeekDeadLettersBehindSystemMessages()
    {
        // M3: GRANT SELECT on DLQ + SQL-level filtering of EndDialog system messages before TOP(@maxCount)
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);

        var options = new TopologyOptions { ProvisioningMode = ProvisioningMode.AutoCreate };
        options.Endpoints.Add(new EndpointTopologyDefinition("m3-dlq"));
        TopologyModel model = TopologyModel.Build(options);

        SqlConnectionFactory adminFactory = testDb.CreateConnectionFactory();
        var provisioner = new TopologyProvisioner(adminFactory);
        await provisioner.ProvisionAsync(model, options, TestContext.CancellationToken);

        string loginName = $"sb_m3_{Guid.NewGuid():N}"[..24];
        string password = $"Str0ng!{Guid.NewGuid():N}Aa";
        string escapedLogin = SqlIdentifierValidator.EscapeBracketIdentifier(loginName);

        try
        {
            await ExecuteMasterDatabaseCommandAsync(
                testDb,
                $"CREATE LOGIN {escapedLogin} WITH PASSWORD = N'{password}', CHECK_POLICY = OFF;");

            await using (SqlConnection adminConn = await adminFactory.CreateOpenConnectionAsync(TestContext.CancellationToken))
            {
                string grantScript = TopologyScriptGenerator.GenerateLeastPrivilegeGrantScript(model, loginName, includeDlqReceiveGrant: true);
                await using var grantCmd = new SqlCommand($"CREATE USER {escapedLogin} FOR LOGIN {escapedLogin};\n{grantScript}", adminConn);
                await grantCmd.ExecuteNonQueryAsync(TestContext.CancellationToken);
            }

            // Enqueue 3 EndDialog system messages ahead of 1 real DLQ message
            var transport = new SqlServiceBrokerTransport();
            EndpointTopologyModel endpoint = model.Endpoints[0];

            await using (SqlConnection adminConn = await adminFactory.CreateOpenConnectionAsync(TestContext.CancellationToken))
            await using (var tx = (SqlTransaction)await adminConn.BeginTransactionAsync(IsolationLevel.ReadCommitted, TestContext.CancellationToken))
            {
                SqlBrokerTransactionContext txCtx = SqlBrokerTransactionContext.Wrap(adminConn, tx);
                for (int i = 0; i < 3; i++)
                {
                    Guid sysHandle = await transport.BeginDialogAsync(
                        txCtx,
                        model.BusInitiatorServiceUri,
                        endpoint.DeadLetterServiceUri,
                        model.DlqContractUri,
                        cancellationToken: TestContext.CancellationToken);
                    await transport.EndConversationAsync(txCtx, sysHandle, cancellationToken: TestContext.CancellationToken);
                }

                await tx.CommitAsync(TestContext.CancellationToken);
            }

            var adminTxFactory = new SqlBrokerTransactionFactory(adminFactory);
            using var dlqPool = new DialogPoolManager(
                new SqlDialogPoolStore(adminTxFactory),
                adminTxFactory,
                transport,
                new SqlServerTransportOptions { ConnectionString = testDb.ConnectionString });
            var dlqRouter = new DeadLetterRouter(dlqPool);
            await using (SqlConnection adminConn = await adminFactory.CreateOpenConnectionAsync(TestContext.CancellationToken))
            await using (var tx = (SqlTransaction)await adminConn.BeginTransactionAsync(IsolationLevel.ReadCommitted, TestContext.CancellationToken))
            {
                await dlqRouter.SendToDeadLetterAsync(
                    model,
                    endpoint,
                    SqlBrokerTransactionContext.Wrap(adminConn, tx),
                    new ReceivedBrokerMessage(
                        Guid.NewGuid(),
                        Guid.NewGuid(),
                        1,
                        model.EnvelopeMessageTypeUri,
                        "{}"u8.ToArray(),
                        endpoint.ServiceUri,
                        model.MessagingContractUri,
                        1),
                    parsedEnvelope: null,
                    DeadLetterReason.DeserializationFailed,
                    new FaultMetadata("System.FormatException", "Corrupt payload", null, 0, 0, "test-host"),
                    TestContext.CancellationToken);
                await tx.CommitAsync(TestContext.CancellationToken);
            }

            var lpConnBuilder = new SqlConnectionStringBuilder(testDb.ConnectionString)
            {
                IntegratedSecurity = false,
                UserID = loginName,
                Password = password,
            };
            IOptions<SqlServerTransportOptions> lpOpts = Options.Create(new SqlServerTransportOptions
            {
                ConnectionString = lpConnBuilder.ConnectionString,
                ProvisioningMode = ProvisioningMode.ValidateOnly,
            });
            var lpFactory = new SqlConnectionFactory(lpConnBuilder.ConnectionString);
            var lpTxFactory = new SqlBrokerTransactionFactory(lpFactory);
            var lpDialogPoolStore = new SqlDialogPoolStore(lpTxFactory);
            var lpSubscriptionStore = new SqlSubscriptionStore(lpTxFactory);
            var lpDelayedRetryStore = new SqlDelayedRetryStore();
            using var lpPool = new DialogPoolManager(lpDialogPoolStore, lpTxFactory, transport, lpOpts.Value);
            using var lpSubs = new SubscriptionRegistry(lpSubscriptionStore, lpOpts.Value);
            var lpMulti = new MulticastPublishEndpoint(lpDialogPoolStore, transport, lpSubs, lpPool, lpOpts.Value);
            var lpProvisioner = new TopologyProvisioner(lpFactory);
            using var lpEngine = new BrokerEngine(lpFactory, lpTxFactory, lpProvisioner, lpPool, lpMulti, lpOpts);
            await lpEngine.InitializeAsync(TestContext.CancellationToken);

            var serializer = new SystemTextJsonMessageSerializer();
            var sysHandler = new ServiceBrokerSystemMessageHandler(transport);
            using var lifetime = new TestLifetime();
            var lpDlq = new DeadLetterRouter(lpPool);
            using var lpCoord = new EndpointReceiveCoordinator(
                lpEngine,
                lpEngine,
                lpTxFactory,
                transport,
                lpOpts,
                serializer,
                sysHandler,
                lpDlq,
                new DelayedRetryScheduler(lpDelayedRetryStore, transport, serializer),
                new PoisonMessageGuard(),
                lifetime,
                Microsoft.Extensions.Logging.Abstractions.NullLogger<EndpointReceiveCoordinator>.Instance);
            var lpMgmt = new ServiceBrokerManagementService(
                lpEngine,
                lpEngine,
                lpFactory,
                transport,
                lpPool,
                lpSubs,
                lpCoord,
                lpProvisioner,
                sysHandler,
                lpDlq,
                serializer,
                lpOpts,
                Options.Create(new ManagementOptions()));

            DeadLetterPeekResponse peeked = await lpMgmt.PeekDeadLettersAsync("m3-dlq", maxCount: 1, TestContext.CancellationToken);
            Assert.AreEqual(1, peeked.Count);
            Assert.AreEqual("m3-dlq", peeked.Messages[0].OriginalEndpoint);
        }
        finally
        {
            await TryDropLoginAsync(testDb, loginName);
        }
    }

    [TestMethod]
    public async Task HealthCheckRetainsRuntime9617UnhealthyWithoutViewDefinitionAndEvaluatesDlqThresholdWhenEndpointsEmpty()
    {
        // M4: 0-row sys.service_queues preservation of 9617 flag + DLQ check when Endpoints.Count == 0
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);

        var options = new TopologyOptions { ProvisioningMode = ProvisioningMode.AutoCreate };
        options.Endpoints.Add(new EndpointTopologyDefinition("m4-orders"));
        TopologyModel model = TopologyModel.Build(options);

        SqlConnectionFactory adminFactory = testDb.CreateConnectionFactory();
        var provisioner = new TopologyProvisioner(adminFactory);
        await provisioner.ProvisionAsync(model, options, TestContext.CancellationToken);

        string loginName = $"sb_m4_{Guid.NewGuid():N}"[..24];
        string password = $"Str0ng!{Guid.NewGuid():N}Aa";
        string escapedLogin = SqlIdentifierValidator.EscapeBracketIdentifier(loginName);

        try
        {
            await ExecuteMasterDatabaseCommandAsync(
                testDb,
                $"CREATE LOGIN {escapedLogin} WITH PASSWORD = N'{password}', CHECK_POLICY = OFF;");

            // Grant least-privilege runtime DML/RECEIVE/SEND permissions WITHOUT any VIEW DEFINITION grants
            // so RegisterEndpoint/worker startup succeed while sys.service_queues still returns 0 rows.
            string fullGrants = TopologyScriptGenerator.GenerateLeastPrivilegeGrantScript(model, loginName, includeDlqReceiveGrant: true);
            string noViewDefGrants = string.Join(
                '\n',
                fullGrants.Split('\n')
                    .Where(static line => !line.TrimStart().StartsWith("GRANT VIEW DEFINITION", StringComparison.OrdinalIgnoreCase)));

            await using (SqlConnection adminConn = await adminFactory.CreateOpenConnectionAsync(TestContext.CancellationToken))
            {
                await using var grantCmd = new SqlCommand(
                    $"CREATE USER {escapedLogin} FOR LOGIN {escapedLogin};\n{noViewDefGrants}",
                    adminConn);
                await grantCmd.ExecuteNonQueryAsync(TestContext.CancellationToken);
                await using var disableCmd = new SqlCommand("ALTER QUEUE [sb].[q_m4_orders] WITH STATUS = OFF;", adminConn);
                await disableCmd.ExecuteNonQueryAsync(TestContext.CancellationToken);
            }

            var lpConnBuilder = new SqlConnectionStringBuilder(testDb.ConnectionString)
            {
                IntegratedSecurity = false,
                UserID = loginName,
                Password = password,
            };

            await using DualPortHost lpHost = await DualPortHost.StartAsync(
                lpConnBuilder.ConnectionString,
                opt =>
                {
                    opt.ProvisioningMode = ProvisioningMode.None;
                    opt.SkipBrokerReadinessCheck = true;
                    opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                    opt.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(50);
                    opt.SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(100);
                    opt.Endpoints.Add(new EndpointTopologyDefinition("m4-orders"));
                },
                TestContext.CancellationToken);

            // Connect a client briefly so worker hits SQL 9617 on disabled queue
            HostApplicationBuilder clientBuilder = Host.CreateApplicationBuilder();
            clientBuilder.Logging.SetMinimumLevel(LogLevel.Warning);
            clientBuilder.Services.AddServiceBrokerClient(cfg =>
            {
                cfg.UseBrokerService(opt =>
                {
                    opt.ServiceAddress = lpHost.GrpcAddress;
                    opt.ApplicationName = "m4-client";
                });
                cfg.ReceiveEndpoint("m4-orders", ep => ep.ConfigureConsumer<NoOpConsumer>());
            });

            EndpointReceiveCoordinator lpCoord = lpHost.Services.GetRequiredService<EndpointReceiveCoordinator>();
            using (IHost clientHost = clientBuilder.Build())
            {
                await clientHost.StartAsync(TestContext.CancellationToken);
                await WaitUntilAsync(() => Task.FromResult(lpCoord.IsQueueDisabled("m4-orders")), TimeSpan.FromSeconds(15), TestContext.CancellationToken);
                await clientHost.StopAsync(CancellationToken.None);
            }

            var lpHealth = new ServiceBrokerHealthCheck(
                lpHost.Services.GetRequiredService<ITopologyStateProvider>(),
                lpHost.Services.GetRequiredService<ISqlConnectionFactory>(),
                lpCoord,
                lpHost.Services.GetRequiredService<IHostApplicationLifetime>());

            HealthCheckResult healthResult = await lpHealth.CheckHealthAsync(new HealthCheckContext(), TestContext.CancellationToken);
            Assert.AreEqual(HealthStatus.Unhealthy, healthResult.Status);
            Assert.IsTrue(lpCoord.IsQueueDisabled("m4-orders"), "0-row sys.service_queues must NOT clear runtime 9617 disabled flag.");

            // Part B: Empty Endpoints list + dead-letter message -> HealthStatus.Degraded
            var transport = new SqlServiceBrokerTransport();
            var adminTxFactory = new SqlBrokerTransactionFactory(adminFactory);
            var adminDialogPoolStore = new SqlDialogPoolStore(adminTxFactory);
            using var dlqPool = new DialogPoolManager(
                adminDialogPoolStore,
                adminTxFactory,
                transport,
                new SqlServerTransportOptions { ConnectionString = testDb.ConnectionString });
            var dlqRouter = new DeadLetterRouter(dlqPool);
            await using (SqlConnection adminConn = await adminFactory.CreateOpenConnectionAsync(TestContext.CancellationToken))
            {
                await using var enableCmd = new SqlCommand("ALTER QUEUE [sb].[q_m4_orders] WITH STATUS = ON;", adminConn);
                await enableCmd.ExecuteNonQueryAsync(TestContext.CancellationToken);

                await using var tx = (SqlTransaction)await adminConn.BeginTransactionAsync(IsolationLevel.ReadCommitted, TestContext.CancellationToken);
                await dlqRouter.SendToDeadLetterAsync(
                    model,
                    model.Endpoints[0],
                    SqlBrokerTransactionContext.Wrap(adminConn, tx),
                    new ReceivedBrokerMessage(
                        Guid.NewGuid(),
                        Guid.NewGuid(),
                        1,
                        model.EnvelopeMessageTypeUri,
                        "{}"u8.ToArray(),
                        model.Endpoints[0].ServiceUri,
                        model.MessagingContractUri,
                        1),
                    parsedEnvelope: null,
                    DeadLetterReason.NonRetryableException,
                    new FaultMetadata("System.Exception", "fail", null, 0, 0, "host"),
                    TestContext.CancellationToken);
                await tx.CommitAsync(TestContext.CancellationToken);
            }

            IOptions<SqlServerTransportOptions> emptyEpOpts = Options.Create(new SqlServerTransportOptions
            {
                ConnectionString = testDb.ConnectionString,
                ProvisioningMode = ProvisioningMode.None,
                SkipBrokerReadinessCheck = true,
            });
            var adminSubscriptionStore = new SqlSubscriptionStore(adminTxFactory);
            var adminDelayedRetryStore = new SqlDelayedRetryStore();
            using var emptyPool = new DialogPoolManager(adminDialogPoolStore, adminTxFactory, transport, emptyEpOpts.Value);
            using var emptySubs = new SubscriptionRegistry(adminSubscriptionStore, emptyEpOpts.Value);
            var emptyMulti = new MulticastPublishEndpoint(adminDialogPoolStore, transport, emptySubs, emptyPool, emptyEpOpts.Value);
            using var emptyEngine = new BrokerEngine(adminFactory, adminTxFactory, new TopologyProvisioner(adminFactory), emptyPool, emptyMulti, emptyEpOpts);
            Assert.IsEmpty(emptyEngine.CurrentModel.Endpoints);

            var serializer = new SystemTextJsonMessageSerializer();
            using var lifetime = new TestLifetime();
            var emptyDlq = new DeadLetterRouter(emptyPool);
            using var emptyCoord = new EndpointReceiveCoordinator(
                emptyEngine,
                emptyEngine,
                adminTxFactory,
                transport,
                emptyEpOpts,
                serializer,
                new ServiceBrokerSystemMessageHandler(transport),
                emptyDlq,
                new DelayedRetryScheduler(adminDelayedRetryStore, transport, serializer),
                new PoisonMessageGuard(),
                lifetime,
                Microsoft.Extensions.Logging.Abstractions.NullLogger<EndpointReceiveCoordinator>.Instance);

            var dlqHealthCheck = new ServiceBrokerHealthCheck(
                emptyEngine,
                adminFactory,
                emptyCoord,
                lifetime,
                Options.Create(new ServiceBrokerHealthCheckOptions
                {
                    CheckTransmissionQueue = false,
                    DegradedDeadLetterQueueThreshold = 1,
                }));

            HealthCheckResult dlqResult = await dlqHealthCheck.CheckHealthAsync(new HealthCheckContext(), TestContext.CancellationToken);
            Assert.AreEqual(HealthStatus.Degraded, dlqResult.Status);
            Assert.IsGreaterThanOrEqualTo(1L, (long)dlqResult.Data["deadLetterQueueDepth"]);
        }
        finally
        {
            await TryDropLoginAsync(testDb, loginName);
        }
    }

    [TestMethod]
    public async Task DeadLetterRouterReusesDlqDialogAcrossRestartsViaDialogPool()
    {
        // M6: Persist & reuse DLQ dialog handles in [sb].[DialogPool] with zero extra CO leaks
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);

        var options = new TopologyOptions { ProvisioningMode = ProvisioningMode.AutoCreate };
        options.Endpoints.Add(new EndpointTopologyDefinition("m6-orders"));
        TopologyModel model = TopologyModel.Build(options);

        SqlConnectionFactory factory = testDb.CreateConnectionFactory();
        await new TopologyProvisioner(factory).ProvisionAsync(model, options, TestContext.CancellationToken);

        var transport = new SqlServiceBrokerTransport();
        var transportOpts = new SqlServerTransportOptions { ConnectionString = testDb.ConnectionString };
        EndpointTopologyModel endpoint = model.Endpoints[0];

        var txFactory = new SqlBrokerTransactionFactory(factory);
        var dialogPoolStore = new SqlDialogPoolStore(txFactory);

        Guid handle1;
        using (var pool1 = new DialogPoolManager(dialogPoolStore, txFactory, transport, transportOpts))
        {
            var dlq1 = new DeadLetterRouter(pool1);
            await using SqlConnection conn = await factory.CreateOpenConnectionAsync(TestContext.CancellationToken);
            await using var tx = (SqlTransaction)await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, TestContext.CancellationToken);
            await dlq1.SendToDeadLetterAsync(
                model,
                endpoint,
                SqlBrokerTransactionContext.Wrap(conn, tx),
                new ReceivedBrokerMessage(Guid.NewGuid(), Guid.NewGuid(), 1, model.EnvelopeMessageTypeUri, "{}"u8.ToArray(), endpoint.ServiceUri, model.MessagingContractUri, 1),
                parsedEnvelope: null,
                DeadLetterReason.NonRetryableException,
                new FaultMetadata("System.Exception", "first", null, 0, 0, "host"),
                TestContext.CancellationToken);
            await tx.CommitAsync(TestContext.CancellationToken);

            handle1 = await QuerySingleDialogPoolHandleAsync(testDb, endpoint.DeadLetterServiceUri, TestContext.CancellationToken);
        }

        Guid handle2;
        using (var pool2 = new DialogPoolManager(dialogPoolStore, txFactory, transport, transportOpts))
        {
            var dlq2 = new DeadLetterRouter(pool2);
            await using SqlConnection conn = await factory.CreateOpenConnectionAsync(TestContext.CancellationToken);
            await using var tx = (SqlTransaction)await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, TestContext.CancellationToken);
            await dlq2.SendToDeadLetterAsync(
                model,
                endpoint,
                SqlBrokerTransactionContext.Wrap(conn, tx),
                new ReceivedBrokerMessage(Guid.NewGuid(), Guid.NewGuid(), 2, model.EnvelopeMessageTypeUri, "{}"u8.ToArray(), endpoint.ServiceUri, model.MessagingContractUri, 2),
                parsedEnvelope: null,
                DeadLetterReason.NonRetryableException,
                new FaultMetadata("System.Exception", "second", null, 0, 0, "host"),
                TestContext.CancellationToken);
            await tx.CommitAsync(TestContext.CancellationToken);

            handle2 = await QuerySingleDialogPoolHandleAsync(testDb, endpoint.DeadLetterServiceUri, TestContext.CancellationToken);
        }

        Assert.AreNotEqual(Guid.Empty, handle1);
        Assert.AreEqual(handle1, handle2, "DeadLetterRouter #2 must reuse the persisted DLQ dialog handle from [sb].[DialogPool].");

        await using SqlConnection verifyConn = await factory.CreateOpenConnectionAsync(TestContext.CancellationToken);
        await using var coCmd = new SqlCommand(
            """
            SELECT COUNT(*)
            FROM sys.conversation_endpoints
            WHERE far_service = @dlqService
              AND is_initiator = 1
              AND state = 'CO';
            """,
            verifyConn);
        coCmd.Parameters.Add(new SqlParameter("@dlqService", SqlDbType.NVarChar, 256) { Value = endpoint.DeadLetterServiceUri });
        int coCount = Convert.ToInt32(await coCmd.ExecuteScalarAsync(TestContext.CancellationToken), CultureInfo.InvariantCulture);
        Assert.AreEqual(1, coCount, "Expected exactly 1 persisted CO dialog for the DLQ service across restarts.");
    }

    private static int ReserveEphemeralPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        int port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    private static async Task<int> CountQueueRowsAsync(IsolatedTestDatabase testDb, string schemaName, string queueName, CancellationToken ct)
    {
        string qualifiedQueue = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, queueName);
        await using SqlConnection conn = await testDb.CreateConnectionFactory().CreateOpenConnectionAsync(ct);
        await using var cmd = new SqlCommand($"SELECT COUNT(*) FROM {qualifiedQueue};", conn);
        return Convert.ToInt32(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task<bool> IsQueueReceiveEnabledAsync(IsolatedTestDatabase testDb, string schemaName, string queueName, CancellationToken ct)
    {
        await using SqlConnection conn = await testDb.CreateConnectionFactory().CreateOpenConnectionAsync(ct);
        await using var cmd = new SqlCommand(
            """
            SELECT CAST(q.is_receive_enabled AS BIT)
            FROM sys.service_queues AS q
            INNER JOIN sys.schemas AS s ON s.schema_id = q.schema_id
            WHERE s.name = @schemaName AND q.name = @queueName;
            """,
            conn);
        cmd.Parameters.Add(new SqlParameter("@schemaName", SqlDbType.NVarChar, 128) { Value = schemaName });
        cmd.Parameters.Add(new SqlParameter("@queueName", SqlDbType.NVarChar, 128) { Value = queueName });
        return cmd.ExecuteScalarAsync(ct) is Task<object?> t && await t is bool enabled && enabled;
    }

    private static async Task<Guid> QuerySingleDialogPoolHandleAsync(IsolatedTestDatabase testDb, string targetServiceUri, CancellationToken ct)
    {
        await using SqlConnection conn = await testDb.CreateConnectionFactory().CreateOpenConnectionAsync(ct);
        await using var cmd = new SqlCommand(
            "SELECT [ConversationHandle] FROM [sb].[DialogPool] WHERE [TargetService] = @target;",
            conn);
        cmd.Parameters.Add(new SqlParameter("@target", SqlDbType.NVarChar, 256) { Value = targetServiceUri });
        object? scalar = await cmd.ExecuteScalarAsync(ct);
        return scalar is Guid g ? g : Guid.Empty;
    }

    private static async Task WaitUntilAsync(Func<Task<bool>> condition, TimeSpan timeout, CancellationToken ct)
    {
        var sw = Stopwatch.StartNew();
        while (sw.Elapsed < timeout)
        {
            if (await condition().ConfigureAwait(false))
            {
                return;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(100), ct).ConfigureAwait(false);
        }

        Assert.Fail($"Condition not met within {timeout.TotalSeconds:F1}s.");
    }

    private static async Task ExecuteMasterDatabaseCommandAsync(IsolatedTestDatabase testDb, string sql)
    {
        var masterBuilder = new SqlConnectionStringBuilder(testDb.ConnectionString) { InitialCatalog = "master" };
        await using var masterConn = new SqlConnection(masterBuilder.ConnectionString);
        await masterConn.OpenAsync(CancellationToken.None);
        await using var cmd = new SqlCommand(sql, masterConn);
        await cmd.ExecuteNonQueryAsync(CancellationToken.None);
    }

    private static async Task TryDropLoginAsync(IsolatedTestDatabase testDb, string loginName)
    {
        try
        {
            string escaped = SqlIdentifierValidator.EscapeBracketIdentifier(loginName);
            await ExecuteMasterDatabaseCommandAsync(
                testDb,
                $"IF SUSER_ID(N'{loginName.Replace("'", "''", StringComparison.Ordinal)}') IS NOT NULL DROP LOGIN {escaped};");
        }
        catch (SqlException)
        {
            // Best-effort cleanup.
        }
    }

    [MessageType("urn:message:review3:b2-ping:v1")]
    private sealed record B2Ping(string Text);

    [MessageType("urn:message:review3:b2-pong:v1")]
    private sealed record B2Pong(string Reply);

    private sealed class B2ResponderState
    {
        public TaskCompletionSource HandledTcs { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class B2PingResponder(B2ResponderState state) : IConsumer<B2Ping>
    {
        public async Task ConsumeAsync(ConsumeContext<B2Ping> context, CancellationToken cancellationToken)
        {
            await context.RespondAsync(new B2Pong($"echo:{context.Message.Text}"), cancellationToken).ConfigureAwait(false);
            state.HandledTcs.TrySetResult();
        }
    }

    private sealed class SlowConsumerState
    {
        public TaskCompletionSource EnteredTcs { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class SlowConsumer(SlowConsumerState state) : IConsumer<B2Ping>
    {
        public async Task ConsumeAsync(ConsumeContext<B2Ping> context, CancellationToken cancellationToken)
        {
            state.EnteredTcs.TrySetResult();
            await Task.Delay(TimeSpan.FromSeconds(15), cancellationToken).ConfigureAwait(false);
        }
    }

    private sealed class NoOpConsumer : IConsumer<B2Ping>
    {
        public Task ConsumeAsync(ConsumeContext<B2Ping> context, CancellationToken cancellationToken) => Task.CompletedTask;
    }

    private sealed class TestLifetime : IHostApplicationLifetime, IDisposable
    {
        private readonly CancellationTokenSource _stopping = new();
        private readonly CancellationTokenSource _stopped = new();

        public CancellationToken ApplicationStarted => CancellationToken.None;
        public CancellationToken ApplicationStopping => _stopping.Token;
        public CancellationToken ApplicationStopped => _stopped.Token;

        public void StopApplication() => _stopping.Cancel();

        public void Dispose()
        {
            _stopping.Dispose();
            _stopped.Dispose();
        }
    }

    private sealed class DualPortHost : IAsyncDisposable
    {
        private readonly WebApplication _app;
        private int _stopped;

        private DualPortHost(WebApplication app, Uri grpcAddress)
        {
            _app = app;
            GrpcAddress = grpcAddress;
        }

        public Uri GrpcAddress { get; }
        public IServiceProvider Services => _app.Services;

        public static async Task<DualPortHost> StartAsync(
            string sqlConnectionString,
            Action<SqlServerTransportOptions> configure,
            CancellationToken cancellationToken,
            Action<ManagementOptions>? configureMgmt = null)
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.SetMinimumLevel(LogLevel.Warning);
            builder.WebHost.ConfigureKestrel(kestrel =>
            {
                kestrel.Listen(IPAddress.Loopback, 0, static listen => listen.Protocols = HttpProtocols.Http2);
            });

            builder.Services.AddServiceBrokerService(
                opt =>
                {
                    opt.ConnectionString = sqlConnectionString;
                    opt.ProvisioningMode = ProvisioningMode.AutoCreate;
                    configure(opt);
                },
                configureMgmt);

            WebApplication app = builder.Build();
            app.MapServiceBrokerGrpc();
            await app.StartAsync(cancellationToken).ConfigureAwait(false);

            IServer server = app.Services.GetRequiredService<IServer>();
            string address = server.Features.Get<IServerAddressesFeature>()!.Addresses.First();
            return new DualPortHost(app, new Uri(address));
        }

        public async Task StopAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _stopped, 1) == 0)
            {
                await _app.StopAsync(cancellationToken).ConfigureAwait(false);
            }
        }

        public async ValueTask DisposeAsync()
        {
            await StopAsync(CancellationToken.None).ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
        }
    }
}
