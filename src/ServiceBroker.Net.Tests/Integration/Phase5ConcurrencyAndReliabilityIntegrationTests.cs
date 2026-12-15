using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Net;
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
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Tests.Fixtures;

namespace ServiceBroker.Net.Tests.Integration;

/// <summary>
/// Phase 5 real SQL Server 2022 + gRPC HTTP/2 integration tests covering:
/// <c>IT-MSG-02</c> (dialog reuse, graceful rotation, <c>Error</c> handling &amp; zero leaked <c>DI</c> endpoints),
/// <c>IT-CONC-01</c> (parallel unordered consumption),
/// <c>IT-CONC-02</c> (strict <c>PartitionKey</c> FIFO across 2 Services &amp; 2 Clients),
/// <c>IT-CONC-03</c> (multi-instance competing consumers across 3 Clients &amp; 2 Services),
/// <c>IT-CONC-04</c> (<c>ReceiveBatchSize = 10</c> SQL batching),
/// <c>IT-REL-07</c> (SQL <c>KILL &lt;spid&gt;</c> &amp; <c>Service</c> restart recovery), and
/// <c>IT-REL-08</c> (<c>NEW_BROKER</c> database restore recovery).
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed class Phase5ConcurrencyAndReliabilityIntegrationTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task DialogPoolReusesRotatesHandlesInjectedErrorAndLeavesZeroLeakedDiEndpoints()
    {
        // IT-MSG-02: 2,000 messages with DialogPoolSize = 4, MaxMessagesPerDialog = 50 + injected SQL Error dialog
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using BrokerServerHost server = await BrokerServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.DialogPoolSize = 4;
                opt.MaxMessagesPerDialog = 50;
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
            },
            TestContext.CancellationToken);

        const int totalMessages = 2_000;
        var collector = new SequenceCollector(totalMessages);

        using IHost clientHost = BuildClientHost(server.GrpcAddress, "it-msg-02-client", collector, cfg =>
        {
            cfg.ReceiveEndpoint("recycle-orders", ep =>
            {
                ep.ConcurrencyLimit = 4;
                ep.ReceiveBatchSize = 10;
                ep.ConfigureConsumer<SequenceCaptureConsumer>();
            });
        });

        await clientHost.StartAsync(TestContext.CancellationToken);
        try
        {
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            ISendEndpoint endpoint = await bus.GetSendEndpointAsync("recycle-orders", TestContext.CancellationToken);

            // Phase A: send first 200 messages to populate pool and trigger initial rotations
            for (int i = 1; i <= 200; i++)
            {
                await endpoint.SendAsync(new NumberedWorkItem(i, "phase-a"), TestContext.CancellationToken);
            }

            // Inject a real Service Broker Error on one active target conversation endpoint to verify Error handling & slot recovery
            await using (SqlConnection sqlConn = await testDb.CreateConnectionFactory().CreateOpenConnectionAsync(TestContext.CancellationToken))
            await using (var findCmd = new SqlCommand(
                """
                SELECT TOP (1) conversation_handle
                FROM sys.conversation_endpoints
                WHERE is_initiator = 0
                  AND state = 'CO'
                  AND far_service = N'//servicebroker.net/services/broker/bus';
                """,
                sqlConn))
            {
                object? targetHandleObj = await findCmd.ExecuteScalarAsync(TestContext.CancellationToken);
                if (targetHandleObj is Guid targetHandle)
                {
                    await using var errCmd = new SqlCommand(
                        "END CONVERSATION @h WITH ERROR = 50001 DESCRIPTION = N'IT-MSG-02 simulated dialog error';",
                        sqlConn);
                    errCmd.Parameters.Add(new SqlParameter("@h", System.Data.SqlDbType.UniqueIdentifier) { Value = targetHandle });
                    await errCmd.ExecuteNonQueryAsync(TestContext.CancellationToken);
                }
            }

            // Phase B: send remaining 1,800 messages concurrently across 4 senders
            await Parallel.ForEachAsync(
                Enumerable.Range(201, totalMessages - 200),
                new ParallelOptions { MaxDegreeOfParallelism = 4, CancellationToken = TestContext.CancellationToken },
                async (seq, ct) =>
                {
                    await endpoint.SendAsync(new NumberedWorkItem(seq, "phase-b"), ct);
                });

            await collector.AllReceived.WaitAsync(TimeSpan.FromSeconds(45), TestContext.CancellationToken);
            Assert.AreEqual(totalMessages, collector.UniqueMessageIds.Count, "All 2,000 messages must be delivered.");

            DialogPoolManager pool = server.Services.GetRequiredService<DialogPoolManager>();
            Assert.IsGreaterThanOrEqualTo(
                20L,
                pool.RotationCount,
                $"Expected multiple graceful dialog rotations with MaxMessagesPerDialog=50 across 2,000 msgs (actual: {pool.RotationCount}).");

            // Allow InitiatorBusCleanerWorker a brief moment to complete final two-way EndDialog handshakes
            int leakedDi = await WaitForZeroLeakedDiEndpointsAsync(testDb, TimeSpan.FromSeconds(10), TestContext.CancellationToken);
            Assert.AreEqual(0, leakedDi, "Zero conversation endpoints should remain leaked in DI (DISCONNECTED_INBOUND) state (FR-013, NFR-002).");

            int activeOpen = await QueryEndpointCountByStatesAsync(testDb, "'SO','CO'", TestContext.CancellationToken);
            Assert.IsLessThanOrEqualTo(
                12, // DialogPoolSize (4) * 2 sides + small headroom for in-flight closing handshake
                activeOpen,
                $"Active open SO/CO endpoints ({activeOpen}) must remain strictly bounded by DialogPoolSize (NFR-002).");
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    [DoNotParallelize]
    public async Task ParallelUnorderedConsumptionCompletes64SlowMessagesUnderThreeSeconds()
    {
        // IT-CONC-01: 64 unordered messages, DialogPoolSize = 16, ConcurrencyLimit = 8, 200ms sleep each => < 3s (serial = 12.8s)
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using BrokerServerHost server = await BrokerServerHost.StartAsync(
            testDb.ConnectionString,
            opt => opt.DialogPoolSize = 16,
            TestContext.CancellationToken);

        const int messageCount = 64;
        var collector = new SequenceCollector(messageCount);

        using IHost clientHost = BuildClientHost(server.GrpcAddress, "it-conc-01-client", collector, cfg =>
        {
            cfg.ReceiveEndpoint("parallel-orders", ep =>
            {
                ep.ConcurrencyLimit = 8;
                ep.ReceiveBatchSize = 1;
                ep.ConfigureConsumer<Sleep200MsConsumer>();
            });
        });

        await clientHost.StartAsync(TestContext.CancellationToken);
        try
        {
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            ISendEndpoint endpoint = await bus.GetSendEndpointAsync("parallel-orders", TestContext.CancellationToken);

            var sw = Stopwatch.StartNew();
            await Parallel.ForEachAsync(
                Enumerable.Range(1, messageCount),
                new ParallelOptions { MaxDegreeOfParallelism = 8, CancellationToken = TestContext.CancellationToken },
                async (seq, ct) =>
                {
                    await endpoint.SendAsync(new NumberedWorkItem(seq, "unordered"), ct);
                });

            await collector.AllReceived.WaitAsync(TimeSpan.FromSeconds(15), TestContext.CancellationToken);
            sw.Stop();

            Assert.AreEqual(messageCount, collector.UniqueMessageIds.Count);
            Assert.IsLessThan(
                3_000L,
                sw.ElapsedMilliseconds,
                $"Expected 64 x 200ms messages across 8 workers to finish in < 3000 ms (actual: {sw.ElapsedMilliseconds} ms; FR-020).");
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task PartitionKeyEnforcesStrictFifoOrderingAcrossTwoServiceReplicasAndTwoClientHosts()
    {
        // IT-CONC-02: 100 numbered messages with PartitionKey="order-42" across 2 Service replicas & 2 Client hosts (ConcurrencyLimit=8)
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using BrokerServerHost service1 = await BrokerServerHost.StartAsync(testDb.ConnectionString, opt => opt.DialogPoolSize = 16, TestContext.CancellationToken);
        await using BrokerServerHost service2 = await BrokerServerHost.StartAsync(testDb.ConnectionString, opt => opt.DialogPoolSize = 16, TestContext.CancellationToken);

        const int messageCount = 100;
        var collector = new SequenceCollector(messageCount);

        using IHost client1 = BuildClientHost(service1.GrpcAddress, "it-conc-02-client-1", collector, cfg =>
        {
            cfg.ReceiveEndpoint("ordered-orders", ep =>
            {
                ep.ConcurrencyLimit = 8;
                ep.ConfigureConsumer<SequenceCaptureConsumer>();
            });
        });
        using IHost client2 = BuildClientHost(service2.GrpcAddress, "it-conc-02-client-2", collector, cfg =>
        {
            cfg.ReceiveEndpoint("ordered-orders", ep =>
            {
                ep.ConcurrencyLimit = 8;
                ep.ConfigureConsumer<SequenceCaptureConsumer>();
            });
        });

        await client1.StartAsync(TestContext.CancellationToken);
        await client2.StartAsync(TestContext.CancellationToken);
        try
        {
            ISendEndpoint epViaService1 = await client1.Services.GetRequiredService<IBus>().GetSendEndpointAsync("ordered-orders", TestContext.CancellationToken);
            ISendEndpoint epViaService2 = await client2.Services.GetRequiredService<IBus>().GetSendEndpointAsync("ordered-orders", TestContext.CancellationToken);

            // Alternate sending through BOTH Service replicas with the same PartitionKey="order-42"
            for (int i = 1; i <= messageCount; i++)
            {
                ISendEndpoint target = (i % 2 == 1) ? epViaService1 : epViaService2;
                await target.SendAsync(
                    new NumberedWorkItem(i, "order-42"),
                    ctx => ctx.PartitionKey = "order-42",
                    TestContext.CancellationToken);
            }

            await collector.AllReceived.WaitAsync(TimeSpan.FromSeconds(30), TestContext.CancellationToken);

            int[] expected = Enumerable.Range(1, messageCount).ToArray();
            int[] actual = collector.OrderedSequencesSnapshot();
            CollectionAssert.AreEqual(expected, actual, "PartitionKey='order-42' MUST preserve strict FIFO [1..100] across 2 Services and 2 Clients (FR-022).");
        }
        finally
        {
            await client1.StopAsync(CancellationToken.None);
            await client2.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task MultiInstanceCompetingConsumersProcess1000MessagesOnceAcrossThreeClientsAndTwoServices()
    {
        // IT-CONC-03: 3 independent Client hosts connected across 2 Service replicas consume 1,000 messages (0 duplicates, 0 losses, distributed)
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using BrokerServerHost service1 = await BrokerServerHost.StartAsync(testDb.ConnectionString, opt => opt.DialogPoolSize = 16, TestContext.CancellationToken);
        await using BrokerServerHost service2 = await BrokerServerHost.StartAsync(testDb.ConnectionString, opt => opt.DialogPoolSize = 16, TestContext.CancellationToken);

        const int messageCount = 1_000;
        var collector = new SequenceCollector(messageCount);

        using IHost client1 = BuildClientHost(service1.GrpcAddress, "host-1", collector, cfg =>
        {
            cfg.ReceiveEndpoint("competing-orders", ep =>
            {
                ep.ConcurrencyLimit = 4;
                ep.ConfigureConsumer<HostTrackingConsumer>();
            });
        });
        using IHost client2 = BuildClientHost(service1.GrpcAddress, "host-2", collector, cfg =>
        {
            cfg.ReceiveEndpoint("competing-orders", ep =>
            {
                ep.ConcurrencyLimit = 4;
                ep.ConfigureConsumer<HostTrackingConsumer>();
            });
        });
        using IHost client3 = BuildClientHost(service2.GrpcAddress, "host-3", collector, cfg =>
        {
            cfg.ReceiveEndpoint("competing-orders", ep =>
            {
                ep.ConcurrencyLimit = 4;
                ep.ConfigureConsumer<HostTrackingConsumer>();
            });
        });

        await client1.StartAsync(TestContext.CancellationToken);
        await client2.StartAsync(TestContext.CancellationToken);
        await client3.StartAsync(TestContext.CancellationToken);
        try
        {
            ISendEndpoint ep1 = await client1.Services.GetRequiredService<IBus>().GetSendEndpointAsync("competing-orders", TestContext.CancellationToken);
            ISendEndpoint ep2 = await client3.Services.GetRequiredService<IBus>().GetSendEndpointAsync("competing-orders", TestContext.CancellationToken);

            await Parallel.ForEachAsync(
                Enumerable.Range(1, messageCount),
                new ParallelOptions { MaxDegreeOfParallelism = 8, CancellationToken = TestContext.CancellationToken },
                async (seq, ct) =>
                {
                    ISendEndpoint target = (seq % 2 == 0) ? ep1 : ep2;
                    await target.SendAsync(new NumberedWorkItem(seq, "competing"), ct);
                });

            await collector.AllReceived.WaitAsync(TimeSpan.FromSeconds(45), TestContext.CancellationToken);

            Assert.AreEqual(messageCount, collector.TotalDeliveries, "Total deliveries must equal 1,000 with zero duplicates.");
            Assert.AreEqual(messageCount, collector.UniqueMessageIds.Count, "Every MessageId must be processed exactly once.");
            Assert.IsGreaterThanOrEqualTo(
                2,
                collector.DeliveriesByHost.Count,
                $"Expected work to distribute across multiple competing client hosts (actual hosts: {string.Join(", ", collector.DeliveriesByHost.Select(static kv => $"{kv.Key}={kv.Value}"))}; FR-023).");
        }
        finally
        {
            await client1.StopAsync(CancellationToken.None);
            await client2.StopAsync(CancellationToken.None);
            await client3.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task ReceiveBatchingDelivers50MessagesInExactOrderWithinTenSqlBatches()
    {
        // IT-CONC-04: 50 messages enqueued on 1 dialog -> ReceiveBatchSize = 10 -> all 50 delivered in exact order in <= 10 SQL batches
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using BrokerServerHost server = await BrokerServerHost.StartAsync(testDb.ConnectionString, opt => opt.DialogPoolSize = 4, TestContext.CancellationToken);

        // Pre-register endpoint & enqueue all 50 messages onto 1 dialog BEFORE connecting the consumer client
        BrokerEngine engine = server.Services.GetRequiredService<BrokerEngine>();
        await engine.RegisterEndpointAsync("batched-orders", cancellationToken: TestContext.CancellationToken);

        const int messageCount = 50;
        var collector = new SequenceCollector(messageCount);

        using IHost producerOnly = BuildClientHost(server.GrpcAddress, "it-conc-04-producer", collector, _ => { });
        await producerOnly.StartAsync(TestContext.CancellationToken);
        try
        {
            ISendEndpoint endpoint = await producerOnly.Services.GetRequiredService<IBus>().GetSendEndpointAsync("batched-orders", TestContext.CancellationToken);
            for (int i = 1; i <= messageCount; i++)
            {
                await endpoint.SendAsync(
                    new NumberedWorkItem(i, "batch-dialog"),
                    ctx => ctx.PartitionKey = "batch-dialog",
                    TestContext.CancellationToken);
            }
        }
        finally
        {
            await producerOnly.StopAsync(CancellationToken.None);
        }

        using IHost consumerHost = BuildClientHost(server.GrpcAddress, "it-conc-04-consumer", collector, cfg =>
        {
            cfg.ReceiveEndpoint("batched-orders", ep =>
            {
                ep.ConcurrencyLimit = 10;
                ep.ReceiveBatchSize = 10;
                ep.ConfigureConsumer<SequenceCaptureConsumer>();
            });
        });

        await consumerHost.StartAsync(TestContext.CancellationToken);
        try
        {
            await collector.AllReceived.WaitAsync(TimeSpan.FromSeconds(15), TestContext.CancellationToken);

            CollectionAssert.AreEqual(Enumerable.Range(1, messageCount).ToArray(), collector.OrderedSequencesSnapshot());

            IReceiveEndpointDiagnostics receiveDiagnostics = server.Services.GetRequiredService<IReceiveEndpointDiagnostics>();
            long sqlBatches = receiveDiagnostics.GetReceiveBatchCount("batched-orders");
            Assert.IsTrue(
                sqlBatches is >= 5 and <= 10,
                $"Expected 50 messages with ReceiveBatchSize=10 to require 5..10 SQL RECEIVE batches (actual: {sqlBatches}; FR-021).");
        }
        finally
        {
            await consumerHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    [DoNotParallelize]
    public async Task TransientSqlKillAndServiceRestartRecoverAutomaticallyWithinSla()
    {
        // IT-REL-07: (A) KILL active SQL worker sessions mid-load; (B) stop & restart Service on same port -> Client auto-reconnects & drains 100%
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        BrokerServerHost server = await BrokerServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.DialogPoolSize = 4;
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(2);
                opt.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(150);
                opt.SqlReconnectMaxDelay = TimeSpan.FromSeconds(1);
            },
            TestContext.CancellationToken);

        int boundPort = server.GrpcAddress.Port;
        var collector = new SequenceCollector(expectedCount: 10);

        using IHost clientHost = BuildClientHost(server.GrpcAddress, "it-rel-07-client", collector, cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = server.GrpcAddress;
                opt.ApplicationName = "it-rel-07-client";
                opt.ReconnectMinDelay = TimeSpan.FromMilliseconds(150);
                opt.ReconnectMaxDelay = TimeSpan.FromSeconds(1);
            });
            cfg.ReceiveEndpoint("resilient-orders", ep =>
            {
                ep.ConcurrencyLimit = 2;
                ep.ConfigureConsumer<SequenceCaptureConsumer>();
            });
        });

        await clientHost.StartAsync(TestContext.CancellationToken);
        try
        {
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            ISendEndpoint endpoint = await bus.GetSendEndpointAsync("resilient-orders", TestContext.CancellationToken);

            // Warm-up: 10 messages before fault injection
            for (int i = 1; i <= 10; i++)
            {
                await endpoint.SendAsync(new NumberedWorkItem(i, "pre-kill"), TestContext.CancellationToken);
            }

            await collector.AllReceived.WaitAsync(TimeSpan.FromSeconds(15), TestContext.CancellationToken);

            // Part A: KILL all active SQL worker sessions connected to the isolated test database
            collector.ResetTarget(35);
            await KillDatabaseSessionsAsync(testDb, TestContext.CancellationToken);

            // Send 25 more messages; retry transient client send once if a killed pooled SQL connection was hit
            for (int i = 11; i <= 35; i++)
            {
                await SendWithTransientRetryAsync(endpoint, new NumberedWorkItem(i, "post-kill"), TestContext.CancellationToken);
            }

            await collector.AllReceived.WaitAsync(TimeSpan.FromSeconds(20), TestContext.CancellationToken);
            Assert.AreEqual(35, collector.UniqueMessageIds.Count, "Service SQL workers must recover cleanly after KILL <spid>.");

            // Part B: Stop ServiceBroker.Net.Service completely and restart a fresh replica on the SAME port
            var sw = Stopwatch.StartNew();
            await server.DisposeAsync();
            await Task.Delay(TimeSpan.FromMilliseconds(350), TestContext.CancellationToken);

            server = await BrokerServerHost.StartAsync(
                testDb.ConnectionString,
                opt =>
                {
                    opt.DialogPoolSize = 4;
                    opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(2);
                    opt.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(150);
                    opt.SqlReconnectMaxDelay = TimeSpan.FromSeconds(1);
                },
                TestContext.CancellationToken,
                fixedPort: boundPort);

            collector.ResetTarget(60);
            for (int i = 36; i <= 60; i++)
            {
                await SendWithTransientRetryAsync(endpoint, new NumberedWorkItem(i, "post-restart"), TestContext.CancellationToken);
            }

            await collector.AllReceived.WaitAsync(TimeSpan.FromSeconds(30), TestContext.CancellationToken);
            sw.Stop();

            Assert.AreEqual(60, collector.UniqueMessageIds.Count, "Client must automatically reconnect after Service restart and drain 100% of messages.");
            Assert.IsLessThan(35_000L, sw.ElapsedMilliseconds, $"Recovery exceeded 35s SLA (actual: {sw.ElapsedMilliseconds} ms; NFR-003).");
        }
        finally
        {
            try
            {
                await clientHost.StopAsync(CancellationToken.None);
            }
            finally
            {
                await server.DisposeAsync();
            }
        }
    }

    [TestMethod]
    public async Task NewBrokerDatabaseResetPurgesStaleDialogPoolAndResumesSendingCleanly()
    {
        // IT-REL-08: ALTER DATABASE ... SET NEW_BROKER WITH ROLLBACK IMMEDIATE -> Service detects stale handles, purges DialogPool, resumes cleanly
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using BrokerServerHost server = await BrokerServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.DialogPoolSize = 4;
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(2);
                opt.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(150);
                opt.SqlReconnectMaxDelay = TimeSpan.FromSeconds(1);
            },
            TestContext.CancellationToken);

        var collector = new SequenceCollector(expectedCount: 10);
        using IHost clientHost = BuildClientHost(server.GrpcAddress, "it-rel-08-client", collector, cfg =>
        {
            cfg.ReceiveEndpoint("newbroker-orders", ep =>
            {
                ep.ConcurrencyLimit = 2;
                ep.ConfigureConsumer<SequenceCaptureConsumer>();
            });
        });

        await clientHost.StartAsync(TestContext.CancellationToken);
        try
        {
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            ISendEndpoint endpoint = await bus.GetSendEndpointAsync("newbroker-orders", TestContext.CancellationToken);

            for (int i = 1; i <= 10; i++)
            {
                await endpoint.SendAsync(new NumberedWorkItem(i, "pre-new-broker"), TestContext.CancellationToken);
            }

            await collector.AllReceived.WaitAsync(TimeSpan.FromSeconds(15), TestContext.CancellationToken);

            // Execute SET NEW_BROKER WITH ROLLBACK IMMEDIATE from master (simulating DB restore with new broker identity)
            await ExecuteNewBrokerAsync(testDb, TestContext.CancellationToken);

            collector.ResetTarget(20);
            for (int i = 11; i <= 20; i++)
            {
                await SendWithTransientRetryAsync(endpoint, new NumberedWorkItem(i, "post-new-broker"), TestContext.CancellationToken);
            }

            await collector.AllReceived.WaitAsync(TimeSpan.FromSeconds(25), TestContext.CancellationToken);

            DialogPoolManager pool = server.Services.GetRequiredService<DialogPoolManager>();
            Assert.IsGreaterThanOrEqualTo(
                1L,
                pool.NewBrokerRecoveryCount,
                "Expected DialogPoolManager to detect changed service_broker_guid and purge stale handles (IT-REL-08).");
            Assert.AreEqual(20, collector.UniqueMessageIds.Count);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    private static IHost BuildClientHost(
        Uri grpcAddress,
        string appName,
        SequenceCollector collector,
        Action<IServiceBrokerClientConfigurator> configureEndpoints)
    {
        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.Services.AddSingleton(collector);
        builder.Services.AddSingleton(new HostIdentity(appName));
        builder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = grpcAddress;
                opt.ApplicationName = appName;
            });
            configureEndpoints(cfg);
        });
        return builder.Build();
    }

    private static async Task SendWithTransientRetryAsync(ISendEndpoint endpoint, NumberedWorkItem item, CancellationToken ct)
    {
        var sw = Stopwatch.StartNew();
        while (true)
        {
            try
            {
                await endpoint.SendAsync(item, ct);
                return;
            }
            catch (BrokerUnavailableException) when (sw.Elapsed < TimeSpan.FromSeconds(15))
            {
                await Task.Delay(TimeSpan.FromMilliseconds(250), ct);
            }
        }
    }

    private static string BuildMasterConnectionString(IsolatedTestDatabase testDb) =>
        new SqlConnectionStringBuilder(testDb.ConnectionString) { InitialCatalog = "master" }.ConnectionString;

    private static async Task KillDatabaseSessionsAsync(IsolatedTestDatabase testDb, CancellationToken ct)
    {
        string masterConnStr = BuildMasterConnectionString(testDb);
        await using var conn = new SqlConnection(masterConnStr);
        await conn.OpenAsync(ct);

        var spids = new List<short>();
        await using (var selectCmd = new SqlCommand(
            """
            SELECT session_id
            FROM sys.dm_exec_sessions
            WHERE database_id = DB_ID(@dbName)
              AND session_id <> @@SPID
              AND is_user_process = 1;
            """,
            conn))
        {
            selectCmd.Parameters.Add(new SqlParameter("@dbName", System.Data.SqlDbType.NVarChar, 128) { Value = testDb.DatabaseName });
            await using SqlDataReader reader = await selectCmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                spids.Add(reader.GetInt16(0));
            }
        }

        foreach (short spid in spids)
        {
            try
            {
                await using var killCmd = new SqlCommand(string.Create(CultureInfo.InvariantCulture, $"KILL {spid};"), conn);
                await killCmd.ExecuteNonQueryAsync(ct);
            }
            catch (SqlException)
            {
                // Session already exited.
            }
        }
    }

    private static async Task ExecuteNewBrokerAsync(IsolatedTestDatabase testDb, CancellationToken ct)
    {
        string masterConnStr = BuildMasterConnectionString(testDb);
        string escapedDb = ServiceBroker.Net.Service.Infrastructure.SqlIdentifierValidator.EscapeBracketIdentifier(testDb.DatabaseName);
        await using var conn = new SqlConnection(masterConnStr);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand(
            $"ALTER DATABASE {escapedDb} SET NEW_BROKER WITH ROLLBACK IMMEDIATE;",
            conn);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task<int> WaitForZeroLeakedDiEndpointsAsync(
        IsolatedTestDatabase testDb,
        TimeSpan timeout,
        CancellationToken ct)
    {
        var deadline = Stopwatch.StartNew();
        int count = -1;
        while (deadline.Elapsed < timeout)
        {
            count = await QueryEndpointCountByStatesAsync(testDb, "'DI'", ct);
            if (count == 0)
            {
                return 0;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(200), ct);
        }

        return count;
    }

    private static async Task<int> QueryEndpointCountByStatesAsync(
        IsolatedTestDatabase testDb,
        string stateSqlList,
        CancellationToken ct)
    {
        await using SqlConnection conn = await testDb.CreateConnectionFactory().CreateOpenConnectionAsync(ct);
        await using var cmd = new SqlCommand(
            $"SELECT COUNT(*) FROM sys.conversation_endpoints WHERE state IN ({stateSqlList});",
            conn);
        return Convert.ToInt32(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private sealed class BrokerServerHost : IAsyncDisposable
    {
        private readonly WebApplication _app;

        private BrokerServerHost(WebApplication app, Uri grpcAddress)
        {
            _app = app;
            GrpcAddress = grpcAddress;
        }

        public Uri GrpcAddress { get; }
        public IServiceProvider Services => _app.Services;

        public static async Task<BrokerServerHost> StartAsync(
            string sqlConnectionString,
            Action<SqlServerTransportOptions> configure,
            CancellationToken cancellationToken,
            int fixedPort = 0)
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.SetMinimumLevel(LogLevel.Warning);
            builder.WebHost.ConfigureKestrel(kestrel =>
            {
                kestrel.Listen(IPAddress.Loopback, fixedPort, listen => listen.Protocols = HttpProtocols.Http2);
            });

            builder.Services.AddServiceBrokerService(opt =>
            {
                opt.ConnectionString = sqlConnectionString;
                opt.ProvisioningMode = ProvisioningMode.AutoCreate;
                configure(opt);
            });

            WebApplication app = builder.Build();
            app.MapServiceBrokerGrpc();

            await app.StartAsync(cancellationToken).ConfigureAwait(false);

            IServer server = app.Services.GetRequiredService<IServer>();
            string address = server.Features.Get<IServerAddressesFeature>()!.Addresses.First();
            return new BrokerServerHost(app, new Uri(address));
        }

        public async ValueTask DisposeAsync()
        {
            await _app.StopAsync(CancellationToken.None).ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
        }
    }

    [MessageType("urn:message:it5:numbered-work-item:v1")]
    private sealed record NumberedWorkItem(int Sequence, string Tag);

    private sealed record HostIdentity(string Name);

    private sealed class SequenceCollector(int expectedCount)
    {
        private readonly Lock _sync = new();
        private readonly List<int> _orderedSequences = [];
        private TaskCompletionSource _allTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _expected = expectedCount;
        private int _totalDeliveries;

        public ConcurrentDictionary<Guid, int> UniqueMessageIds { get; } = new();
        public ConcurrentDictionary<string, int> DeliveriesByHost { get; } = new(StringComparer.Ordinal);
        public int TotalDeliveries => Volatile.Read(ref _totalDeliveries);
        public Task AllReceived => _allTcs.Task;

        public void ResetTarget(int newTotalExpected)
        {
            lock (_sync)
            {
                _expected = newTotalExpected;
                _allTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                if (UniqueMessageIds.Count >= _expected)
                {
                    _allTcs.TrySetResult();
                }
            }
        }

        public void Record(Guid messageId, int sequence, string? hostName = null)
        {
            Interlocked.Increment(ref _totalDeliveries);
            if (!string.IsNullOrEmpty(hostName))
            {
                DeliveriesByHost.AddOrUpdate(hostName, 1, static (_, prev) => prev + 1);
            }

            lock (_sync)
            {
                if (UniqueMessageIds.TryAdd(messageId, sequence))
                {
                    _orderedSequences.Add(sequence);
                }

                if (UniqueMessageIds.Count >= _expected)
                {
                    _allTcs.TrySetResult();
                }
            }
        }

        public int[] OrderedSequencesSnapshot()
        {
            lock (_sync)
            {
                return [.. _orderedSequences];
            }
        }
    }

    private sealed class SequenceCaptureConsumer(SequenceCollector collector) : IConsumer<NumberedWorkItem>
    {
        public Task ConsumeAsync(ConsumeContext<NumberedWorkItem> context, CancellationToken cancellationToken = default)
        {
            collector.Record(context.MessageId, context.Message.Sequence);
            return Task.CompletedTask;
        }
    }

    private sealed class Sleep200MsConsumer(SequenceCollector collector) : IConsumer<NumberedWorkItem>
    {
        public async Task ConsumeAsync(ConsumeContext<NumberedWorkItem> context, CancellationToken cancellationToken = default)
        {
            await Task.Delay(TimeSpan.FromMilliseconds(200), cancellationToken);
            collector.Record(context.MessageId, context.Message.Sequence);
        }
    }

    private sealed class HostTrackingConsumer(SequenceCollector collector, HostIdentity host) : IConsumer<NumberedWorkItem>
    {
        public async Task ConsumeAsync(ConsumeContext<NumberedWorkItem> context, CancellationToken cancellationToken = default)
        {
            // Tiny delay encourages natural competing consumer distribution across hosts
            await Task.Delay(TimeSpan.FromMilliseconds(2), cancellationToken);
            collector.Record(context.MessageId, context.Message.Sequence, host.Name);
        }
    }
}
