using System.Collections.Concurrent;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Text;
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
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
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
/// Phase 9 real SQL Server 2022 + gRPC HTTP/2 integration tests verifying the full four-tier reliability model:
/// <c>IT-REL-01</c> (Tier 1 immediate retries with downstream discard &amp; 0 SQL rollbacks),
/// <c>IT-REL-02</c> (Tier 2 native <c>BEGIN CONVERSATION TIMER</c> delayed redelivery releasing group lock immediately),
/// <c>IT-REL-03</c> (Tier 4 native DLQ routing for exhausted retries &amp; corrupt raw JSON bytes),
/// <c>IT-REL-04</c> (Tier 3 <c>PoisonMessageGuard</c> quarantining crash/lease-loop poison before SQL disables queue),
/// <c>IT-REL-05</c> (SQL error <c>9617</c> disabled-queue detection logging Critical <c>EventId 5001</c> &amp; recovery), and
/// <c>IT-REL-06</c> (abrupt mid-flight client abort recovering 100% of 200 messages with 0 loss, <c>NFR-001</c>).
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed class Phase9ReliabilityIntegrationTests
{
    private static readonly string[] ColdSubBuckets = ["cold-a-sub1", "cold-a-sub2", "cold-a-sub3"];

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task Tier1ImmediateRetriesDiscardFailedDownstreamSendsWithZeroSqlRollbacks()
    {
        // IT-REL-01: FR-036
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using BrokerServerHost server = await BrokerServerHost.StartAsync(testDb.ConnectionString, _ => { }, TestContext.CancellationToken);

        var capture = new RelCapture();
        using IHost clientHost = BuildClientHost(server.GrpcAddress, "it-rel-01-client", capture, cfg =>
        {
            cfg.ReceiveEndpoint("rel1-orders", ep =>
            {
                ep.ConfigureConsumer<FailTwiceThenSucceedConsumer>();
                ep.UseImmediateRetry(r => r.Intervals(TimeSpan.FromMilliseconds(25), TimeSpan.FromMilliseconds(25)));
            });
            cfg.ReceiveEndpoint("rel1-downstream", ep => ep.ConfigureConsumer<DownstreamCaptureConsumer>());
        });

        await clientHost.StartAsync(TestContext.CancellationToken);
        try
        {
            ISendEndpoint orders = await clientHost.Services.GetRequiredService<IBus>().GetSendEndpointAsync("rel1-orders", TestContext.CancellationToken);
            await orders.SendAsync(new RelWorkItem("ORD-RETRY-1"), TestContext.CancellationToken);

            await capture.WaitForCountAsync("rel1-downstream", 1, TimeSpan.FromSeconds(15), TestContext.CancellationToken);
            await Task.Delay(TimeSpan.FromMilliseconds(300), TestContext.CancellationToken);

            Assert.AreEqual(3, capture.GetItems("rel1-attempts").Count, "Expected 3 total attempts (2 failures + 1 success).");
            Assert.AreEqual(1, capture.GetItems("rel1-downstream").Count, "Only 1 downstream message must be sent (attempts 1 & 2 discarded; IT-REL-01).");
            Assert.AreEqual("ORD-RETRY-1:attempt=2", capture.GetItems("rel1-downstream")[0].Value);

            PoisonMessageGuard guard = server.Services.GetRequiredService<PoisonMessageGuard>();
            Assert.AreEqual(0, guard.Count, "Tier 1 immediate retries must produce 0 SQL rollbacks.");
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task Tier2DelayedRedeliveryViaDialogTimerReleasesGroupLockAndRedeliversAfterDelay()
    {
        // IT-REL-02: FR-037, OQ-04
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using BrokerServerHost server = await BrokerServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.DialogPoolSize = 4;
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
            },
            TestContext.CancellationToken);

        var capture = new RelCapture();
        using IHost clientHost = BuildClientHost(server.GrpcAddress, "it-rel-02-client", capture, cfg =>
        {
            cfg.ReceiveEndpoint("rel2-orders", ep =>
            {
                ep.ConcurrencyLimit = 2;
                ep.ConfigureConsumer<DelayFirstMessageConsumer>();
                ep.UseDelayedRedelivery(r => r.Intervals(TimeSpan.FromSeconds(2)));
            });
        });

        await clientHost.StartAsync(TestContext.CancellationToken);
        try
        {
            ISendEndpoint orders = await clientHost.Services.GetRequiredService<IBus>().GetSendEndpointAsync("rel2-orders", TestContext.CancellationToken);

            var sw = Stopwatch.StartNew();
            // Send 2 messages on the EXACT SAME PartitionKey (same conversation group):
            // #1 triggers 2s DialogTimer delayed redelivery; #2 MUST process immediately without waiting 2s!
            await orders.SendAsync(new RelWorkItem("DELAY-FIRST"), ctx => ctx.PartitionKey = "pk-delay", TestContext.CancellationToken);
            await orders.SendAsync(new RelWorkItem("FAST-SECOND"), ctx => ctx.PartitionKey = "pk-delay", TestContext.CancellationToken);

            await capture.WaitForCountAsync("fast-second-done", 1, TimeSpan.FromSeconds(5), TestContext.CancellationToken);
            long fastSecondElapsedMs = sw.ElapsedMilliseconds;

            await capture.WaitForCountAsync("delay-first-redelivered", 1, TimeSpan.FromSeconds(15), TestContext.CancellationToken);
            long redeliveredElapsedMs = sw.ElapsedMilliseconds;

            Assert.IsLessThan(
                redeliveredElapsedMs,
                fastSecondElapsedMs,
                $"Second message on same PartitionKey must process immediately once DialogTimer commits (fast={fastSecondElapsedMs}ms, redelivered={redeliveredElapsedMs}ms; IT-REL-02).");
            Assert.IsGreaterThanOrEqualTo(
                1_500L,
                redeliveredElapsedMs,
                $"Delayed redelivery must wait for the 2s SQL BEGIN CONVERSATION TIMER (actual: {redeliveredElapsedMs} ms).");

            CapturedRelItem redelivered = capture.GetItems("delay-first-redelivered")[0];
            Assert.AreEqual(1, redelivered.RedeliveryAttempt, "Redelivered message must carry RedeliveryAttempt == 1.");

            // Confirm [sb].[DelayedRetryState] row was deleted atomically upon timer wakeup
            await using SqlConnection conn = await testDb.CreateConnectionFactory().CreateOpenConnectionAsync(TestContext.CancellationToken);
            await using var cmd = new SqlCommand("SELECT COUNT(*) FROM [sb].[DelayedRetryState];", conn);
            int remainingStateRows = Convert.ToInt32(await cmd.ExecuteScalarAsync(TestContext.CancellationToken), CultureInfo.InvariantCulture);
            Assert.AreEqual(0, remainingStateRows, "[sb].[DelayedRetryState] must be clean after DialogTimer fires.");
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task NativeDlqRoutesExhaustedRetriesAndCorruptRawBytesWithDiagnosticHeaders()
    {
        // IT-REL-03 (DLQ routing part): FR-038
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using BrokerServerHost server = await BrokerServerHost.StartAsync(testDb.ConnectionString, _ => { }, TestContext.CancellationToken);

        var capture = new RelCapture();
        using IHost clientHost = BuildClientHost(server.GrpcAddress, "it-rel-03-client", capture, cfg =>
        {
            cfg.ReceiveEndpoint("rel3-orders", ep =>
            {
                ep.ConfigureConsumer<AlwaysFailDlqConsumer>();
                ep.UseImmediateRetry(r => r.Immediate(2));
            });
        });

        await clientHost.StartAsync(TestContext.CancellationToken);
        try
        {
            // 1. Exhausted retries message -> RetryExhausted in [sb].[q_rel3_orders_dlq]
            ISendEndpoint orders = await clientHost.Services.GetRequiredService<IBus>().GetSendEndpointAsync("rel3-orders", TestContext.CancellationToken);
            await orders.SendAsync(new RelWorkItem("EXHAUST-ME"), TestContext.CancellationToken);

            // 2. Corrupt raw non-JSON bytes injected directly into [sb].[q_rel3_orders] -> DeserializationFailed with RawBodyBase64
            byte[] corruptRaw = Encoding.UTF8.GetBytes("<<<CORRUPT-NON-JSON-PAYLOAD>>>");
            BrokerEngine engine = server.Services.GetRequiredService<BrokerEngine>();
            await engine.SendAsync("rel3-orders", corruptRaw, cancellationToken: TestContext.CancellationToken);

            // Wait until both messages land in native DLQ [sb].[q_rel3_orders_dlq]
            List<DeadLetterEnvelope> dlqMessages = await ReceiveDlqEnvelopesAsync(testDb, "q_rel3_orders_dlq", expectedCount: 2, TimeSpan.FromSeconds(15), TestContext.CancellationToken);

            DeadLetterEnvelope exhausted = dlqMessages.Single(static d => d.Reason == DeadLetterReason.RetryExhausted);
            Assert.AreEqual("rel3-orders", exhausted.OriginalEndpoint);
            Assert.IsNotNull(exhausted.OriginalEnvelope);
            Assert.IsNull(exhausted.RawBodyBase64);
            Assert.AreEqual(2, exhausted.Fault.RetryAttempts);
            Assert.IsNull(exhausted.Fault.StackTrace, "Stack trace must be omitted by default.");
            Assert.AreEqual("rel3-orders", exhausted.OriginalEnvelope.Headers[ServiceBrokerHeaders.OriginalEndpoint]);
            Assert.AreEqual("2", exhausted.OriginalEnvelope.Headers[ServiceBrokerHeaders.RetryCount]);
            Assert.Contains("Permanent DLQ failure", exhausted.OriginalEnvelope.Headers[ServiceBrokerHeaders.FaultMessage], StringComparison.Ordinal);

            DeadLetterEnvelope corrupt = dlqMessages.Single(static d => d.Reason == DeadLetterReason.DeserializationFailed);
            Assert.IsNull(corrupt.OriginalEnvelope);
            Assert.IsNotNull(corrupt.RawBodyBase64);
            CollectionAssert.AreEqual(corruptRaw, Convert.FromBase64String(corrupt.RawBodyBase64));
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task PoisonMessageGuardQuarantinesCrashLoopingMessageBeforeSqlQueueShutdown()
    {
        // IT-REL-04: FR-039 (quarantines at threshold 3 < 5 keeping is_receive_enabled == 1 and healthy message flowing)
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using BrokerServerHost server = await BrokerServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.DialogPoolSize = 4;
                opt.DeliveryLeaseTimeout = TimeSpan.FromMilliseconds(500);
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
            },
            TestContext.CancellationToken);

        var capture = new RelCapture();
        using IHost clientHost = BuildClientHost(server.GrpcAddress, "it-rel-04-client", capture, cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = server.GrpcAddress;
                opt.ApplicationName = "it-rel-04-client";
                opt.DeliveryLeaseHeartbeatInterval = Timeout.InfiniteTimeSpan; // allow poison message to expire 3 leases (3 outer SQL rollbacks)
                opt.ShutdownTimeout = TimeSpan.FromMilliseconds(400);
            });
            cfg.ReceiveEndpoint("rel4-orders", ep =>
            {
                ep.PoisonRollbackThreshold = 3;
                ep.ConfigureConsumer<PoisonFreezeConsumer>();
            });
        });

        await clientHost.StartAsync(TestContext.CancellationToken);
        try
        {
            ISendEndpoint orders = await clientHost.Services.GetRequiredService<IBus>().GetSendEndpointAsync("rel4-orders", TestContext.CancellationToken);
            await orders.SendAsync(new RelWorkItem("POISON-FREEZE"), ctx => ctx.PartitionKey = "same-group", TestContext.CancellationToken);
            await orders.SendAsync(new RelWorkItem("HEALTHY-AFTER-POISON"), ctx => ctx.PartitionKey = "same-group", TestContext.CancellationToken);

            // After 3 lease-expiry rollbacks (< 5 SQL limit!), PoisonMessageGuard quarantines POISON-FREEZE directly to DLQ,
            // commits (resetting SQL rollback counter to 0!), and HEALTHY-AFTER-POISON immediately processes cleanly!
            await capture.WaitForCountAsync("rel4-healthy", 1, TimeSpan.FromSeconds(20), TestContext.CancellationToken);

            IReceiveEndpointDiagnostics receiveDiagnostics = server.Services.GetRequiredService<IReceiveEndpointDiagnostics>();
            Assert.IsGreaterThanOrEqualTo(1L, receiveDiagnostics.QuarantinedPoisonCount);

            // Verify native SQL queue stayed ENABLED (is_receive_enabled == 1)
            Assert.IsTrue(await QueryQueueIsReceiveEnabledAsync(testDb, "q_rel4_orders", TestContext.CancellationToken), "Queue must remain enabled because PoisonMessageGuard quarantined at 3 < 5.");

            // Verify quarantined message landed in native DLQ with PoisonMessageQuarantined reason
            List<DeadLetterEnvelope> dlq = await ReceiveDlqEnvelopesAsync(testDb, "q_rel4_orders_dlq", expectedCount: 1, TimeSpan.FromSeconds(10), TestContext.CancellationToken);
            Assert.AreEqual(DeadLetterReason.PoisonMessageQuarantined, dlq[0].Reason);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task QueueDisabledSqlError9617LogsCriticalEvent5001AndRecoversWhenReEnabled()
    {
        // IT-REL-05: FR-039 (ALTER QUEUE ... WITH STATUS = OFF -> Critical EventId 5001 -> re-enable recovers cleanly)
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        var logCapture = new LogCaptureProvider();
        await using BrokerServerHost server = await BrokerServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(150);
                opt.SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(400);
            },
            TestContext.CancellationToken,
            logCapture);

        var capture = new RelCapture();
        using IHost clientHost = BuildClientHost(server.GrpcAddress, "it-rel-05-client", capture, cfg =>
        {
            cfg.ReceiveEndpoint("rel5-orders", ep => ep.ConfigureConsumer<SimpleCaptureConsumer>());
        });

        await clientHost.StartAsync(TestContext.CancellationToken);
        try
        {
            // Disable queue directly in SQL Server
            await ExecuteQueueStatusAsync(testDb, "q_rel5_orders", enable: false, TestContext.CancellationToken);

            IReceiveEndpointDiagnostics receiveDiagnostics = server.Services.GetRequiredService<IReceiveEndpointDiagnostics>();
            var sw = Stopwatch.StartNew();
            while (sw.Elapsed < TimeSpan.FromSeconds(10) && !receiveDiagnostics.IsQueueDisabled("rel5-orders"))
            {
                await Task.Delay(TimeSpan.FromMilliseconds(100), TestContext.CancellationToken);
            }

            Assert.IsTrue(receiveDiagnostics.IsQueueDisabled("rel5-orders"), "Service must flag queue as disabled on SQL error 9617.");
            Assert.IsTrue(
                logCapture.Entries.Any(static e => e.Level == LogLevel.Critical && e.EventId == 5001),
                "Service must emit Critical EventId 5001 (QueueDisabledDetected) on SQL error 9617 (IT-REL-05).");

            // Re-enable queue -> worker recovers automatically and processes new message!
            await ExecuteQueueStatusAsync(testDb, "q_rel5_orders", enable: true, TestContext.CancellationToken);
            ISendEndpoint orders = await clientHost.Services.GetRequiredService<IBus>().GetSendEndpointAsync("rel5-orders", TestContext.CancellationToken);
            await orders.SendAsync(new RelWorkItem("AFTER-REENABLE"), TestContext.CancellationToken);

            await capture.WaitForCountAsync("rel5-simple", 1, TimeSpan.FromSeconds(15), TestContext.CancellationToken);
            Assert.IsFalse(receiveDiagnostics.IsQueueDisabled("rel5-orders"), "Queue disabled flag must clear once queue recovers.");
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task UncleanClientAbortMidFlightRecovers100PercentOf200MessagesWithoutLoss()
    {
        // IT-REL-06: NFR-001 (abrupt mid-flight client abort -> uncommitted SQL txs roll back -> surviving client drains 100% of 200 messages)
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);
        await using BrokerServerHost server = await BrokerServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.DialogPoolSize = 8;
                opt.DeliveryLeaseTimeout = TimeSpan.FromSeconds(5);
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
            },
            TestContext.CancellationToken);

        await server.Services.GetRequiredService<BrokerEngine>()
            .RegisterEndpointAsync("rel6-crash-committed", cancellationToken: TestContext.CancellationToken);

        const int totalMessages = 200;
        var host1Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int host1Count = 0;

        var state = new CrashRecoveryState(host1Started, () =>
        {
            if (Interlocked.Increment(ref host1Count) >= 20)
            {
                host1Started.TrySetResult();
            }
        });

        using IHost client1 = BuildCrashClientHost(server.GrpcAddress, "crash-host-1", state, isVictim: true, "rel6-crash-orders", "rel6-crash-committed");
        using IHost client2 = BuildCrashClientHost(server.GrpcAddress, "crash-host-2", state, isVictim: false, "rel6-crash-orders", "rel6-crash-committed");

        await client1.StartAsync(TestContext.CancellationToken);
        await client2.StartAsync(TestContext.CancellationToken);
        try
        {
            ISendEndpoint ep = await client2.Services.GetRequiredService<IBus>().GetSendEndpointAsync("rel6-crash-orders", TestContext.CancellationToken);
            RelWorkItem[] batch = Enumerable.Range(1, totalMessages).Select(i => new RelWorkItem($"MSG-{i:D3}")).ToArray();
            await ep.SendBatchAsync(batch, cancellationToken: TestContext.CancellationToken);

            // Wait until victim client1 is actively consuming mid-flight, then abruptly kill its underlying gRPC channel WITHOUT graceful drain!
            await host1Started.Task.WaitAsync(TimeSpan.FromSeconds(15), TestContext.CancellationToken);
            await client1.Services.GetRequiredService<IBrokerGrpcTransport>().DisposeAsync();

            // Surviving client2 MUST drain 100% of rolled-back & remaining messages to SQL-committed downstream queue!
            await WaitForQueueAndDlqEmptyAsync(testDb, "q_rel6_crash_orders", "q_rel6_crash_orders_dlq", TimeSpan.FromSeconds(30), TestContext.CancellationToken);
            HashSet<string> committedKeys = await DrainCommittedQueueKeysAsync(
                testDb,
                "q_rel6_crash_committed",
                totalMessages,
                TimeSpan.FromSeconds(15),
                TestContext.CancellationToken);

            Assert.AreEqual(totalMessages, committedKeys.Count, "100% of 200 SQL-committed messages must complete with 0 loss after abrupt client abort (NFR-001).");
            for (int i = 1; i <= totalMessages; i++)
            {
                Assert.IsTrue(committedKeys.Contains($"MSG-{i:D3}"), $"Missing SQL-committed key MSG-{i:D3}.");
            }
        }
        finally
        {
            await client2.StopAsync(CancellationToken.None);
            try
            {
                await client1.StopAsync(CancellationToken.None);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // Expected because client1's channel was forcibly disposed to simulate crash.
            }
        }
    }

    [TestMethod]
    public async Task UncleanServiceRestartMidFlightRecovers100PercentOfMessagesWithoutLoss()
    {
        // IT-REL-06 companion: NFR-001 (abrupt mid-flight Service kill/dispose -> uncommitted SQL txs roll back -> restarted Service #2 drains 100% without loss)
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);

        const int totalMessages = 100;
        var inFlightReached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int inFlightCount = 0;

        var state = new CrashRecoveryState(inFlightReached, () =>
        {
            if (Interlocked.Increment(ref inFlightCount) >= 10)
            {
                inFlightReached.TrySetResult();
            }
        });

        BrokerServerHost? server1 = await BrokerServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.DialogPoolSize = 8;
                opt.DeliveryLeaseTimeout = TimeSpan.FromSeconds(5);
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.ShutdownTimeout = TimeSpan.FromMilliseconds(25);
            },
            TestContext.CancellationToken,
            hostShutdownTimeout: TimeSpan.FromMilliseconds(25));

        IHost? client1 = null;
        try
        {
            await server1.Services.GetRequiredService<BrokerEngine>()
                .RegisterEndpointAsync("rel6-svc-committed", cancellationToken: TestContext.CancellationToken);

            client1 = BuildCrashClientHost(server1.GrpcAddress, "svc-crash-client-1", state, isVictim: true, "rel6-svc-orders", "rel6-svc-committed", victimDelayMs: 60);
            await client1.StartAsync(TestContext.CancellationToken);

            ISendEndpoint ep = await client1.Services.GetRequiredService<IBus>().GetSendEndpointAsync("rel6-svc-orders", TestContext.CancellationToken);
            RelWorkItem[] batch = Enumerable.Range(1, totalMessages).Select(i => new RelWorkItem($"SVC-{i:D3}")).ToArray();
            await ep.SendBatchAsync(batch, cancellationToken: TestContext.CancellationToken);

            // Wait until Service #1 has multiple uncommitted deliveries in-flight inside ConsumeAsync, then abruptly kill Service #1!
            await inFlightReached.Task.WaitAsync(TimeSpan.FromSeconds(15), TestContext.CancellationToken);
            await server1.KillAbruptlyAsync();
            server1 = null;
        }
        finally
        {
            if (server1 is not null)
            {
                await server1.DisposeAsync();
            }

            if (client1 is not null)
            {
                try
                {
                    await client1.StopAsync(CancellationToken.None);
                }
                catch (Exception ex) when (ex is not OutOfMemoryException)
                {
                    // Expected after abrupt Service termination.
                }

                client1.Dispose();
            }
        }

        // Start Service #2 on the same database + endpoint and verify 100% recovery with 0 loss
        await using BrokerServerHost server2 = await BrokerServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.DialogPoolSize = 8;
                opt.DeliveryLeaseTimeout = TimeSpan.FromSeconds(5);
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
            },
            TestContext.CancellationToken);

        var recoveryState = new CrashRecoveryState(new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously), static () => { });
        using IHost client2 = BuildCrashClientHost(server2.GrpcAddress, "svc-crash-client-2", recoveryState, isVictim: false, "rel6-svc-orders", "rel6-svc-committed");
        await client2.StartAsync(TestContext.CancellationToken);
        try
        {
            await WaitForQueueAndDlqEmptyAsync(testDb, "q_rel6_svc_orders", "q_rel6_svc_orders_dlq", TimeSpan.FromSeconds(30), TestContext.CancellationToken);
            HashSet<string> committedKeys = await DrainCommittedQueueKeysAsync(
                testDb,
                "q_rel6_svc_committed",
                totalMessages,
                TimeSpan.FromSeconds(15),
                TestContext.CancellationToken);

            Assert.AreEqual(totalMessages, committedKeys.Count, "100% of 100 SQL-committed messages must recover with 0 loss after abrupt Service crash (NFR-001).");
            for (int i = 1; i <= totalMessages; i++)
            {
                Assert.IsTrue(committedKeys.Contains($"SVC-{i:D3}"), $"Missing SQL-committed key SVC-{i:D3}.");
            }
        }
        finally
        {
            await client2.StopAsync(CancellationToken.None);
        }
    }

    private static async Task WaitForQueueAndDlqEmptyAsync(
        IsolatedTestDatabase testDb,
        string queueName,
        string dlqQueueName,
        TimeSpan timeout,
        CancellationToken ct)
    {
        var sw = Stopwatch.StartNew();
        await using SqlConnection conn = await testDb.CreateConnectionFactory().CreateOpenConnectionAsync(ct);

        while (sw.Elapsed < timeout)
        {
            await using var cmd = new SqlCommand(
                $"SELECT (SELECT COUNT(*) FROM [sb].[{queueName}]), (SELECT COUNT(*) FROM [sb].[{dlqQueueName}]);",
                conn);
            await using SqlDataReader r = await cmd.ExecuteReaderAsync(ct);
            if (await r.ReadAsync(ct))
            {
                int qCount = r.GetInt32(0);
                int dlqCount = r.GetInt32(1);
                if (qCount == 0 && dlqCount == 0)
                {
                    return;
                }
            }

            await Task.Delay(TimeSpan.FromMilliseconds(150), ct);
        }

        await using var finalCmd = new SqlCommand(
            $"SELECT (SELECT COUNT(*) FROM [sb].[{queueName}]), (SELECT COUNT(*) FROM [sb].[{dlqQueueName}]);",
            conn);
        await using SqlDataReader finalReader = await finalCmd.ExecuteReaderAsync(ct);
        _ = await finalReader.ReadAsync(ct);
        Assert.Fail($"Queue [sb].[{queueName}] ({finalReader.GetInt32(0)}) and DLQ [sb].[{dlqQueueName}] ({finalReader.GetInt32(1)}) did not reach 0 within {timeout.TotalSeconds:F1}s.");
    }

    private static async Task<HashSet<string>> DrainCommittedQueueKeysAsync(
        IsolatedTestDatabase testDb,
        string queueName,
        int expectedUniqueCount,
        TimeSpan timeout,
        CancellationToken ct)
    {
        var serializer = new SystemTextJsonMessageSerializer();
        var keys = new HashSet<string>(StringComparer.Ordinal);
        var sw = Stopwatch.StartNew();
        await using SqlConnection conn = await testDb.CreateConnectionFactory().CreateOpenConnectionAsync(ct);

        while (keys.Count < expectedUniqueCount && sw.Elapsed < timeout)
        {
            await using var cmd = new SqlCommand(
                $"WAITFOR (RECEIVE TOP (50) [message_type_name], [message_body] FROM [sb].[{queueName}]), TIMEOUT 250;",
                conn);
            await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                string messageTypeName = reader.GetString(0);
                if (!string.Equals(messageTypeName, "//servicebroker.net/v1/messages/envelope", StringComparison.Ordinal)
                    || await reader.IsDBNullAsync(1, ct))
                {
                    continue;
                }

                byte[] body = reader.GetFieldValue<byte[]>(1);
                MessageEnvelope envelope = serializer.DeserializeEnvelope(body);
                var item = (RelWorkItem?)serializer.DeserializePayload(envelope.Payload, typeof(RelWorkItem));
                if (item is not null)
                {
                    keys.Add(item.Value);
                }
            }
        }

        return keys;
    }

    private static async Task<List<DeadLetterEnvelope>> ReceiveDlqEnvelopesAsync(
        IsolatedTestDatabase testDb,
        string dlqQueueName,
        int expectedCount,
        TimeSpan timeout,
        CancellationToken ct)
    {
        var results = new List<DeadLetterEnvelope>(expectedCount);
        var sw = Stopwatch.StartNew();
        await using SqlConnection conn = await testDb.CreateConnectionFactory().CreateOpenConnectionAsync(ct);

        while (results.Count < expectedCount && sw.Elapsed < timeout)
        {
            await using var cmd = new SqlCommand(
                $"WAITFOR (RECEIVE TOP (10) [message_body] FROM [sb].[{dlqQueueName}]), TIMEOUT 500;",
                conn);
            await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
            {
                if (!await reader.IsDBNullAsync(0, ct))
                {
                    byte[] body = reader.GetFieldValue<byte[]>(0);
                    results.Add(DeadLetterRouter.DeserializeDeadLetterEnvelope(body));
                }
            }
        }

        Assert.AreEqual(expectedCount, results.Count, $"Expected {expectedCount} DLQ messages in [sb].[{dlqQueueName}].");
        return results;
    }

    private static async Task<bool> QueryQueueIsReceiveEnabledAsync(IsolatedTestDatabase testDb, string queueName, CancellationToken ct)
    {
        await using SqlConnection conn = await testDb.CreateConnectionFactory().CreateOpenConnectionAsync(ct);
        await using var cmd = new SqlCommand(
            """
            SELECT q.is_receive_enabled
            FROM sys.service_queues AS q
            INNER JOIN sys.schemas AS s ON q.schema_id = s.schema_id
            WHERE s.name = N'sb' AND q.name = @queueName;
            """,
            conn);
        cmd.Parameters.Add(new SqlParameter("@queueName", System.Data.SqlDbType.NVarChar, 128) { Value = queueName });
        return Convert.ToBoolean(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task ExecuteQueueStatusAsync(IsolatedTestDatabase testDb, string queueName, bool enable, CancellationToken ct)
    {
        string status = enable ? "ON" : "OFF";
        await using SqlConnection conn = await testDb.CreateConnectionFactory().CreateOpenConnectionAsync(ct);
        await using var cmd = new SqlCommand($"ALTER QUEUE [sb].[{queueName}] WITH STATUS = {status};", conn);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static IHost BuildClientHost(
        Uri grpcAddress,
        string appName,
        RelCapture capture,
        Action<IServiceBrokerClientConfigurator> configureEndpoints,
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
            });
            configureEndpoints(cfg);
        });
        return builder.Build();
    }

    private static IHost BuildCrashClientHost(
        Uri grpcAddress,
        string appName,
        CrashRecoveryState state,
        bool isVictim,
        string sourceEndpoint,
        string committedEndpoint,
        int victimDelayMs = 25)
    {
        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.Services.AddSingleton(state);
        builder.Services.AddSingleton(new CrashRole(isVictim, committedEndpoint, victimDelayMs));
        builder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = grpcAddress;
                opt.ApplicationName = appName;
                opt.ShutdownTimeout = TimeSpan.FromMilliseconds(500);
            });
            cfg.ReceiveEndpoint(sourceEndpoint, ep =>
            {
                ep.ConcurrencyLimit = 4;
                ep.ConfigureConsumer<CrashRecoveryConsumer>();
            });
        });
        return builder.Build();
    }

    [TestMethod]
    public async Task EndpointReceiveCoordinatorDrainTimeoutAbortsWorkersAndAwaitsDrainingFrameBeforeDisposal()
    {
        // Blocker #2 regression: ShutdownTimeout expiration must catch TimeoutException (not miss TaskCanceledException)
        // and await worker + TrySendDrainingAsync completion before disposing synchronization primitives.
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);

        var workerStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var workerRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var workerFinished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var blockingFactory = new BlockingAfterInitSqlConnectionFactory(
            new SqlConnectionFactory(testDb.ConnectionString),
            workerStarted,
            workerRelease,
            workerFinished);
        using var logCapture = new ExceptionCaptureLoggerProvider();

        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.Logging.AddProvider(logCapture);

        builder.WebHost.ConfigureKestrel(kestrel =>
            kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2));

        builder.Services.AddServiceBrokerService(opt =>
        {
            opt.ConnectionString = testDb.ConnectionString;
            opt.ProvisioningMode = ProvisioningMode.AutoCreate;
            opt.ShutdownTimeout = TimeSpan.FromMilliseconds(50);
        });

        ServiceDescriptor[] hostedDescriptors = builder.Services
            .Where(static d => d.ServiceType == typeof(IHostedService))
            .ToArray();
        foreach (ServiceDescriptor d in hostedDescriptors)
        {
            builder.Services.Remove(d);
        }

        builder.Services.AddSingleton<ISqlConnectionFactory>(blockingFactory);

        await using WebApplication app = builder.Build();
        app.MapServiceBrokerGrpc();
        await app.StartAsync(TestContext.CancellationToken);

        try
        {
            IServer server = app.Services.GetRequiredService<IServer>();
            Uri grpcUri = new(server.Features.Get<IServerAddressesFeature>()!.Addresses.Single());
            IReceiveEndpointDiagnostics receiveDiagnostics = app.Services.GetRequiredService<IReceiveEndpointDiagnostics>();

            await using var transport = new GrpcBrokerTransport(new ServiceBrokerClientOptions
            {
                ServiceAddress = grpcUri,
                ApplicationName = "blocker2-integration",
            });

            var reg = new ClientEndpointRegistration(
                "rel-drain-orders",
                ConcurrencyLimit: 1,
                ReceiveBatchSize: 1,
                ReceiveWaitTimeout: TimeSpan.FromSeconds(5),
                EnableNativePoisonMessageHandling: true,
                PoisonRollbackThreshold: 3,
                UnhandledMessagePolicy.MoveToDeadLetter,
                ExpiredMessagePolicy.Discard,
                ConsumerBindings: [],
                EndpointConsumeFilterTypes: [],
                RetryPolicyDefinition.Disabled,
                RetryPolicyDefinition.Disabled);

            await transport.RegisterEndpointAsync(reg, TestContext.CancellationToken);
            blockingFactory.Arm();

            await using IBrokerConsumeStream stream = await transport.OpenConsumeStreamAsync(reg, TestContext.CancellationToken);
            await workerStarted.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
            Assert.AreEqual(1L, receiveDiagnostics.ActiveStreamCount);

            app.Lifetime.StopApplication();
            await stream.CompleteRequestsAsync(TestContext.CancellationToken);

            // Wait past ShutdownTimeout (50ms): coordinator must catch TimeoutException and STILL await workerRelease
            await Task.Delay(TimeSpan.FromMilliseconds(120), TestContext.CancellationToken);
            Assert.AreEqual(1L, receiveDiagnostics.ActiveStreamCount, "Coordinator must wait for blocked worker after ShutdownTimeout expires.");
            Assert.AreEqual(1L, receiveDiagnostics.ActiveSqlWorkerCount);

            workerRelease.TrySetException(new OperationCanceledException("Simulated worker abort."));
            await workerFinished.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);

            var deadline = DateTimeOffset.UtcNow.AddSeconds(5);
            while (receiveDiagnostics.ActiveStreamCount > 0 && DateTimeOffset.UtcNow < deadline)
            {
                await Task.Delay(10, TestContext.CancellationToken);
            }

            Assert.AreEqual(0L, receiveDiagnostics.ActiveStreamCount);
            Assert.AreEqual(0L, receiveDiagnostics.ActiveSqlWorkerCount);
            Assert.IsFalse(
                logCapture.Entries.Any(static e => e.Exception is TaskCanceledException or ObjectDisposedException),
                "Coordinator shutdown must not fault with TaskCanceledException or ObjectDisposedException.");
        }
        finally
        {
            await app.StopAsync(CancellationToken.None);
        }
    }

    private sealed class BlockingAfterInitSqlConnectionFactory(
        ISqlConnectionFactory inner,
        TaskCompletionSource workerStarted,
        TaskCompletionSource workerRelease,
        TaskCompletionSource workerFinished) : ISqlConnectionFactory
    {
        private int _armed;

        public void Arm() => Volatile.Write(ref _armed, 1);

        public async ValueTask<SqlConnection> CreateOpenConnectionAsync(CancellationToken cancellationToken = default)
        {
            if (Volatile.Read(ref _armed) == 0)
            {
                return await inner.CreateOpenConnectionAsync(cancellationToken).ConfigureAwait(false);
            }

            workerStarted.TrySetResult();
            try
            {
                await workerRelease.Task.ConfigureAwait(false);
                throw new OperationCanceledException("Unreachable");
            }
            finally
            {
                workerFinished.TrySetResult();
            }
        }

        public string DescribeTarget() => inner.DescribeTarget();
    }

    private sealed class ExceptionCaptureLoggerProvider : ILoggerProvider
    {
        public ConcurrentQueue<(LogLevel Level, Exception? Exception)> Entries { get; } = new();

        public ILogger CreateLogger(string categoryName) => new CaptureLogger(Entries);

        public void Dispose()
        {
        }

        private sealed class CaptureLogger(ConcurrentQueue<(LogLevel Level, Exception? Exception)> entries) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Warning;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                if (IsEnabled(logLevel))
                {
                    entries.Enqueue((logLevel, exception));
                }
            }
        }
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
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
                entries.Enqueue((logLevel, eventId.Id, formatter(state, exception)));
        }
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
            ILoggerProvider? extraLoggerProvider = null,
            TimeSpan? hostShutdownTimeout = null,
            Action<IServiceCollection>? configureServices = null)
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.SetMinimumLevel(LogLevel.Warning);
            if (extraLoggerProvider is not null)
            {
                builder.Logging.AddProvider(extraLoggerProvider);
            }

            if (hostShutdownTimeout.HasValue)
            {
                builder.Services.Configure<HostOptions>(o => o.ShutdownTimeout = hostShutdownTimeout.Value);
            }

            builder.WebHost.ConfigureKestrel(kestrel =>
            {
                kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
            });

            builder.Services.AddServiceBrokerService(opt =>
            {
                opt.ConnectionString = sqlConnectionString;
                opt.ProvisioningMode = ProvisioningMode.AutoCreate;
                configure(opt);
            });
            configureServices?.Invoke(builder.Services);

            WebApplication app = builder.Build();
            app.MapServiceBrokerGrpc();

            await app.StartAsync(cancellationToken).ConfigureAwait(false);

            IServer server = app.Services.GetRequiredService<IServer>();
            string address = server.Features.Get<IServerAddressesFeature>()!.Addresses.First();
            return new BrokerServerHost(app, new Uri(address));
        }

        public async ValueTask KillAbruptlyAsync()
        {
            try
            {
                using var abortedCts = new CancellationTokenSource();
                abortedCts.Cancel();
                await _app.StopAsync(abortedCts.Token).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // Expected during abrupt kill simulation.
            }
            finally
            {
                await _app.DisposeAsync().ConfigureAwait(false);
            }
        }

        public async ValueTask DisposeAsync()
        {
            await _app.StopAsync(CancellationToken.None).ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
        }
    }

    [MessageType("urn:message:it9:rel-work-item:v1")]
    private sealed record RelWorkItem(string Value);

    private sealed record CapturedRelItem(string Value, int RetryAttempt, int RedeliveryAttempt);

    private sealed class RelCapture
    {
        private readonly ConcurrentDictionary<string, List<CapturedRelItem>> _buckets = new(StringComparer.Ordinal);
        private readonly ConcurrentDictionary<string, List<(int Target, TaskCompletionSource Tcs)>> _waiters = new(StringComparer.Ordinal);
        private readonly Lock _sync = new();

        public void Record(string bucket, CapturedRelItem item)
        {
            lock (_sync)
            {
                List<CapturedRelItem> list = _buckets.GetOrAdd(bucket, static _ => []);
                list.Add(item);
                if (_waiters.TryGetValue(bucket, out List<(int Target, TaskCompletionSource Tcs)>? waiters))
                {
                    foreach ((int target, TaskCompletionSource tcs) in waiters)
                    {
                        if (list.Count >= target)
                        {
                            tcs.TrySetResult();
                        }
                    }
                }
            }
        }

        public IReadOnlyList<CapturedRelItem> GetItems(string bucket)
        {
            lock (_sync)
            {
                return _buckets.TryGetValue(bucket, out List<CapturedRelItem>? list) ? [.. list] : [];
            }
        }

        public async Task WaitForCountAsync(string bucket, int targetCount, TimeSpan timeout, CancellationToken ct)
        {
            TaskCompletionSource tcs;
            lock (_sync)
            {
                if (_buckets.TryGetValue(bucket, out List<CapturedRelItem>? list) && list.Count >= targetCount)
                {
                    return;
                }

                tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                _waiters.GetOrAdd(bucket, static _ => []).Add((targetCount, tcs));
            }

            await tcs.Task.WaitAsync(timeout, ct);
        }
    }

    private sealed class FailTwiceThenSucceedConsumer(RelCapture capture) : IConsumer<RelWorkItem>
    {
        public async Task ConsumeAsync(ConsumeContext<RelWorkItem> context, CancellationToken cancellationToken = default)
        {
            int attempt = context.BrokerInfo.RetryAttempt;
            capture.Record("rel1-attempts", new CapturedRelItem(context.Message.Value, attempt, context.BrokerInfo.RedeliveryAttempt));

            ISendEndpoint downstream = await context.GetSendEndpointAsync("rel1-downstream", cancellationToken);
            await downstream.SendAsync(new RelWorkItem($"{context.Message.Value}:attempt={attempt}"), cancellationToken);

            if (attempt < 2)
            {
                throw new InvalidOperationException($"Simulated transient failure on attempt {attempt}.");
            }
        }
    }

    private sealed class DownstreamCaptureConsumer(RelCapture capture) : IConsumer<RelWorkItem>
    {
        public Task ConsumeAsync(ConsumeContext<RelWorkItem> context, CancellationToken cancellationToken = default)
        {
            capture.Record("rel1-downstream", new CapturedRelItem(context.Message.Value, context.BrokerInfo.RetryAttempt, context.BrokerInfo.RedeliveryAttempt));
            return Task.CompletedTask;
        }
    }

    private sealed class DelayFirstMessageConsumer(RelCapture capture) : IConsumer<RelWorkItem>
    {
        public Task ConsumeAsync(ConsumeContext<RelWorkItem> context, CancellationToken cancellationToken = default)
        {
            if (string.Equals(context.Message.Value, "DELAY-FIRST", StringComparison.Ordinal))
            {
                if (context.BrokerInfo.RedeliveryAttempt == 0)
                {
                    throw new InvalidOperationException("Triggering Tier 2 DialogTimer delayed redelivery.");
                }

                capture.Record("delay-first-redelivered", new CapturedRelItem(context.Message.Value, context.BrokerInfo.RetryAttempt, context.BrokerInfo.RedeliveryAttempt));
                return Task.CompletedTask;
            }

            capture.Record("fast-second-done", new CapturedRelItem(context.Message.Value, context.BrokerInfo.RetryAttempt, context.BrokerInfo.RedeliveryAttempt));
            return Task.CompletedTask;
        }
    }

    private sealed class AlwaysFailDlqConsumer : IConsumer<RelWorkItem>
    {
        public Task ConsumeAsync(ConsumeContext<RelWorkItem> context, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("Permanent DLQ failure.");
    }

    private sealed class PoisonFreezeConsumer(RelCapture capture) : IConsumer<RelWorkItem>
    {
        public async Task ConsumeAsync(ConsumeContext<RelWorkItem> context, CancellationToken cancellationToken = default)
        {
            if (string.Equals(context.Message.Value, "POISON-FREEZE", StringComparison.Ordinal))
            {
                // Sleep past DeliveryLeaseTimeout without heartbeating so Service rolls back outer SQL tx & tracks PoisonMessageGuard
                await Task.Delay(TimeSpan.FromMilliseconds(1_200), cancellationToken);
                return;
            }

            capture.Record("rel4-healthy", new CapturedRelItem(context.Message.Value, context.BrokerInfo.RetryAttempt, context.BrokerInfo.RedeliveryAttempt));
        }
    }

    [TestMethod]
    public async Task EndpointQueues_SecondConnectionRefusedBeyondFiveAttempts_StayEnabledAndForwardOrDeadLetterExactlyOnce()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        var logCapture = new LogCaptureProvider();
        AutonomousRefusalTransactionFactory? faultFactory = null;

        await using BrokerServerHost server = await BrokerServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(100);
                opt.SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(250);
                opt.DeliveryLeaseTimeout = TimeSpan.FromSeconds(5);
                opt.Endpoints.Add(new EndpointTopologyDefinition("fwd-src"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("fwd-dst"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("pub-src"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("pub-dst"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("dlq-src"));
            },
            ct,
            extraLoggerProvider: logCapture,
            configureServices: services =>
            {
                ServiceDescriptor existing = services.Single(static d => d.ServiceType == typeof(IBrokerTransactionFactory));
                services.Remove(existing);
                services.AddSingleton<IBrokerTransactionFactory>(sp =>
                {
                    var inner = (IBrokerTransactionFactory)ActivatorUtilities.CreateInstance(sp, existing.ImplementationType!);
                    faultFactory = new AutonomousRefusalTransactionFactory(inner);
                    return faultFactory;
                });
            });

        var gate = new GateState();
        var capture = new RelCapture();
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-rel-cold-slot-fallback",
            capture,
            cfg =>
            {
                cfg.ReceiveEndpoint("fwd-src", ep => ep.ConfigureConsumer<GatedForwardSendConsumer>());
                cfg.ReceiveEndpoint("fwd-dst", ep => ep.ConfigureConsumer<SimpleCaptureConsumer>());
                cfg.ReceiveEndpoint("pub-src", ep => ep.ConfigureConsumer<GatedForwardPublishConsumer>());
                cfg.ReceiveEndpoint("pub-dst", ep => ep.ConfigureConsumer<ForwardedEventCaptureConsumer>());
                cfg.ReceiveEndpoint("dlq-src", ep =>
                {
                    ep.ConfigureConsumer<GatedFailDlqConsumer>();
                    ep.UseImmediateRetry(r => r.None());
                });
            },
            extraServices: services => services.AddSingleton(gate));

        await clientHost.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);

            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            await (await bus.GetSendEndpointAsync("fwd-src", ct)).SendAsync(new RelWorkItem("FWD-1"), ct);
            await (await bus.GetSendEndpointAsync("pub-src", ct)).SendAsync(new RelWorkItem("PUB-1"), ct);
            await (await bus.GetSendEndpointAsync("dlq-src", ct)).SendAsync(new RelWorkItem("DLQ-1"), ct);

            await gate.AllEntered.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);

            // Force cold subscription cache and refuse ALL 2nd connections (ExecuteAutonomousAsync).
            server.Services.GetRequiredService<ISubscriptionRegistry>().InvalidateCache();
            Assert.IsNotNull(faultFactory);
            faultFactory.FailAllAutonomous = true;
            gate.Release.TrySetResult();

            var outcomesCompleted = false;
            var sw = Stopwatch.StartNew();
            while (sw.Elapsed < TimeSpan.FromSeconds(10) && !ct.IsCancellationRequested)
            {
                if (capture.GetItems("rel5-simple").Count >= 1
                    && capture.GetItems("pub-dst").Count >= 1
                    && await CountQueueMessagesAsync(testDb.ConnectionString, "q_dlq_src_dlq", ct) >= 1)
                {
                    outcomesCompleted = true;
                    break;
                }

                await Task.Delay(TimeSpan.FromMilliseconds(150), ct);
            }

            // Hold refusal long enough for unfixed queues to hit 5 consecutive rollbacks.
            if (!outcomesCompleted)
            {
                faultFactory.FailAllAutonomous = false;
            }
            else
            {
                await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
                faultFactory.FailAllAutonomous = false;
            }

            Assert.IsTrue(await IsQueueEnabledAsync(testDb.ConnectionString, "q_fwd_src", ct), "q_fwd_src must remain enabled.");
            Assert.IsTrue(await IsQueueEnabledAsync(testDb.ConnectionString, "q_pub_src", ct), "q_pub_src must remain enabled.");
            Assert.IsTrue(await IsQueueEnabledAsync(testDb.ConnectionString, "q_dlq_src", ct), "q_dlq_src must remain enabled.");
            Assert.IsTrue(outcomesCompleted, "All three outcomes (send forward, publish forward, DLQ) must complete while 2nd connections are refused.");
            Assert.AreEqual(1, capture.GetItems("rel5-simple").Count, "fwd-dst must receive the forwarded message exactly once.");
            Assert.AreEqual(1, capture.GetItems("pub-dst").Count, "pub-dst must receive the published event exactly once.");
            Assert.AreEqual(1L, await CountQueueMessagesAsync(testDb.ConnectionString, "q_dlq_src_dlq", ct), "q_dlq_src_dlq must contain exactly 1 dead-lettered message.");
            Assert.IsGreaterThanOrEqualTo(3, faultFactory.InjectedFailureCount, "Expected ExecuteAutonomousAsync to be refused for all three cold paths.");
            int fallbackLogs = logCapture.Entries.Count(static e => e.EventId == ServiceBrokerLogEventIds.DialogPoolCallerTransactionFallback);
            Assert.IsGreaterThanOrEqualTo(3, fallbackLogs, "Expected EventId 1020 caller-tx fallback logs for all three cold dialog slots.");
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task EndpointQueue_ColdSlotConcurrentPublishUnderRealPoolShortage_NoDeadlocksAndAllEventsDeliveredOnce()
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
        var logCapture = new LogCaptureProvider();

        await using BrokerServerHost server = await BrokerServerHost.StartAsync(
            constrainedConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(100);
                opt.SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(250);
                opt.MaxTotalSqlReceiveWorkers = 16;
                opt.Endpoints.Add(new EndpointTopologyDefinition("rel-cold-a-src"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("rel-cold-a-sub1"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("rel-cold-a-sub2"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("rel-cold-a-sub3"));
            },
            ct,
            extraLoggerProvider: logCapture);

        var capture = new RelCapture();
        var fanoutGate = new FanoutGateState();
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-rel-cold-a",
            capture,
            cfg =>
            {
                cfg.ReceiveEndpoint("rel-cold-a-src", ep =>
                {
                    ep.ConcurrencyLimit = 8;
                    ep.ConfigureConsumer<GatedColdPublishAConsumer>();
                });
                cfg.ReceiveEndpoint("rel-cold-a-sub1", ep => ep.ConfigureConsumer<ColdEventSub1Consumer>());
                cfg.ReceiveEndpoint("rel-cold-a-sub2", ep => ep.ConfigureConsumer<ColdEventSub2Consumer>());
                cfg.ReceiveEndpoint("rel-cold-a-sub3", ep => ep.ConfigureConsumer<ColdEventSub3Consumer>());
            },
            extraServices: services => services.AddSingleton(fanoutGate));

        await clientHost.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);

            // Confirm zero DialogPool rows exist for the 3 subscribers before the burst.
            await using (var conn = new SqlConnection(testDb.ConnectionString))
            {
                await conn.OpenAsync(ct);
                await using var checkCmd = new SqlCommand(
                    "SELECT COUNT_BIG(*) FROM [sb].[DialogPool] WHERE [TargetService] LIKE N'%rel-cold-a-sub%';",
                    conn);
                Assert.AreEqual(0L, Convert.ToInt64(await checkCmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture));
            }

            // Seed 30 messages while consumers pause on the gate so seeding never competes with pool saturation.
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            ISendEndpoint src = await bus.GetSendEndpointAsync("rel-cold-a-src", ct);
            for (int i = 0; i < 30; i++)
            {
                await src.SendAsync(new RelWorkItem($"COLD-A-{i:D2}"), ct);
            }

            await fanoutGate.FirstEntered.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);
            // Let all 8 concurrent workers pick up messages and hold receive transactions open.
            await Task.Delay(TimeSpan.FromMilliseconds(300), ct);

            using var shortageCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
            shortageCts.CancelAfter(TimeSpan.FromSeconds(12));
            var heldConnections = new ConcurrentBag<SqlConnection>();
            var competitors = new List<Task>(6);
            try
            {
                while (!shortageCts.IsCancellationRequested)
                {
                    var conn = new SqlConnection(constrainedConnectionString);
                    try
                    {
                        await conn.OpenAsync(shortageCts.Token);
                        heldConnections.Add(conn);
                    }
                    catch (Exception ex) when (ex is InvalidOperationException or SqlException or OperationCanceledException)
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
                                await Task.Delay(TimeSpan.FromMilliseconds(150), shortageCts.Token);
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

                // Release all 8 concurrent publishers into the saturated pool, then let the pool recover midway.
                fanoutGate.Release.TrySetResult();
                try
                {
                    await Task.Delay(TimeSpan.FromSeconds(10), shortageCts.Token);
                }
                catch (OperationCanceledException)
                {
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

            await Task.WhenAll(
                capture.WaitForCountAsync("cold-a-sub1", 30, TimeSpan.FromSeconds(30), ct),
                capture.WaitForCountAsync("cold-a-sub2", 30, TimeSpan.FromSeconds(30), ct),
                capture.WaitForCountAsync("cold-a-sub3", 30, TimeSpan.FromSeconds(30), ct));

            await Task.Delay(TimeSpan.FromMilliseconds(300), ct);

            Assert.IsTrue(await IsQueueEnabledAsync(testDb.ConnectionString, "q_rel_cold_a_src", ct), "q_rel_cold_a_src must stay enabled.");
            Assert.AreEqual(0, logCapture.Entries.Count(static e => e.EventId == ServiceBrokerLogEventIds.QueueDisabledDetected), "Zero EventId 5001 alerts expected.");

            foreach (string bucket in ColdSubBuckets)
            {
                IReadOnlyList<CapturedRelItem> items = capture.GetItems(bucket);
                Assert.AreEqual(30, items.Count, $"{bucket} must receive exactly 30 events.");
                Assert.AreEqual(30, items.Select(static i => i.Value).Distinct(StringComparer.Ordinal).Count(), $"{bucket} must have zero duplicate keys.");
            }
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task EndpointQueue_ColdSlotPublishPoolRecoversMidway_DoesNotSelfBlockForCommandTimeout()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        var logCapture = new LogCaptureProvider();
        AutonomousRefusalTransactionFactory? faultFactory = null;

        await using BrokerServerHost server = await BrokerServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(100);
                opt.SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(250);
                opt.Endpoints.Add(new EndpointTopologyDefinition("rel-cold-b-src"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("rel-cold-b-sub1"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("rel-cold-b-sub2"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("rel-cold-b-sub3"));
            },
            ct,
            extraLoggerProvider: logCapture,
            configureServices: services =>
            {
                ServiceDescriptor existing = services.Single(static d => d.ServiceType == typeof(IBrokerTransactionFactory));
                services.Remove(existing);
                services.AddSingleton<IBrokerTransactionFactory>(sp =>
                {
                    var inner = (IBrokerTransactionFactory)ActivatorUtilities.CreateInstance(sp, existing.ImplementationType!);
                    faultFactory = new AutonomousRefusalTransactionFactory(inner);
                    return faultFactory;
                });
            });

        var capture = new RelCapture();
        var fanoutGate = new FanoutGateState();
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-rel-cold-b",
            capture,
            cfg =>
            {
                cfg.ReceiveEndpoint("rel-cold-b-src", ep => ep.ConfigureConsumer<GatedColdPublishAConsumer>());
                cfg.ReceiveEndpoint("rel-cold-b-sub1", ep => ep.ConfigureConsumer<ColdEventSub1Consumer>());
                cfg.ReceiveEndpoint("rel-cold-b-sub2", ep => ep.ConfigureConsumer<ColdEventSub2Consumer>());
                cfg.ReceiveEndpoint("rel-cold-b-sub3", ep => ep.ConfigureConsumer<ColdEventSub3Consumer>());
            },
            extraServices: services => services.AddSingleton(fanoutGate));

        await clientHost.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);

            // Warm SubscriptionRegistry cache so the single refused autonomous call hits DialogPoolManager (subscriber 1).
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            await bus.PublishAsync(new WarmupUnboundEvent("warm"), ct);

            ISendEndpoint src = await bus.GetSendEndpointAsync("rel-cold-b-src", ct);
            await src.SendAsync(new RelWorkItem("COLD-B-1"), ct);
            await fanoutGate.FirstEntered.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);

            Assert.IsNotNull(faultFactory);
            faultFactory.SetRemainingAutonomousFailures(1);

            var sw = Stopwatch.StartNew();
            fanoutGate.Release.TrySetResult();

            await Task.WhenAll(
                capture.WaitForCountAsync("cold-a-sub1", 1, TimeSpan.FromSeconds(15), ct),
                capture.WaitForCountAsync("cold-a-sub2", 1, TimeSpan.FromSeconds(15), ct),
                capture.WaitForCountAsync("cold-a-sub3", 1, TimeSpan.FromSeconds(15), ct));
            sw.Stop();

            Assert.IsLessThan(TimeSpan.FromSeconds(10), sw.Elapsed, $"Cold-slot publish self-blocked for {sw.Elapsed.TotalSeconds:F1}s.");
            Assert.IsTrue(await IsQueueEnabledAsync(testDb.ConnectionString, "q_rel_cold_b_src", ct), "q_rel_cold_b_src must stay enabled.");
            Assert.AreEqual(1, faultFactory.InjectedFailureCount);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task EndpointQueue_SlowBatchWithColdSlotFallback_DoesNotBlockUnrelatedEndpoints()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        var shortTimeoutBuilder = new SqlConnectionStringBuilder(testDb.ConnectionString)
        {
            CommandTimeout = 4,
            Pooling = true,
        };
        var logCapture = new LogCaptureProvider();
        AutonomousRefusalTransactionFactory? faultFactory = null;

        await using BrokerServerHost server = await BrokerServerHost.StartAsync(
            shortTimeoutBuilder.ConnectionString,
            opt =>
            {
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.DeliveryLeaseTimeout = TimeSpan.FromSeconds(15);
                opt.Endpoints.Add(new EndpointTopologyDefinition("rel-cold-c-src"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("rel-cold-c-dst1"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("rel-cold-c-other"));
                opt.Endpoints.Add(new EndpointTopologyDefinition("rel-cold-c-dst2"));
            },
            ct,
            extraLoggerProvider: logCapture,
            configureServices: services =>
            {
                ServiceDescriptor existing = services.Single(static d => d.ServiceType == typeof(IBrokerTransactionFactory));
                services.Remove(existing);
                services.AddSingleton<IBrokerTransactionFactory>(sp =>
                {
                    var inner = (IBrokerTransactionFactory)ActivatorUtilities.CreateInstance(sp, existing.ImplementationType!);
                    faultFactory = new AutonomousRefusalTransactionFactory(inner);
                    return faultFactory;
                });
            });

        var capture = new RelCapture();
        var batchState = new SlowBatchGateState();
        using IHost clientHost = BuildClientHost(
            server.GrpcAddress,
            "it-rel-cold-c",
            capture,
            cfg =>
            {
                cfg.ReceiveEndpoint("rel-cold-c-src", ep =>
                {
                    ep.ConcurrencyLimit = 2;
                    ep.ReceiveBatchSize = 2;
                    ep.ConfigureConsumer<SlowBatchFallbackConsumer>();
                });
                cfg.ReceiveEndpoint("rel-cold-c-dst1", ep => ep.ConfigureConsumer<Dst1CaptureConsumer>());
                cfg.ReceiveEndpoint("rel-cold-c-other", ep => ep.ConfigureConsumer<UnrelatedForwardConsumer>());
                cfg.ReceiveEndpoint("rel-cold-c-dst2", ep => ep.ConfigureConsumer<Dst2CaptureConsumer>());
            },
            extraServices: services => services.AddSingleton(batchState));

        await clientHost.StartAsync(ct);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);

            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            ISendEndpoint src = await bus.GetSendEndpointAsync("rel-cold-c-src", ct);
            await src.SendBatchAsync([new RelWorkItem("FAST-FALLBACK"), new RelWorkItem("SLOW-HOLD")], cancellationToken: ct);

            await batchState.FastEntered.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);

            Assert.IsNotNull(faultFactory);
            // Refuse the 1st autonomous call so FAST-FALLBACK takes the caller-tx fallback path,
            // then SLOW-HOLD runs inside the same still-open batch transaction for ~7s.
            faultFactory.SetRemainingAutonomousFailures(1);
            batchState.ReleaseFast.TrySetResult();

            await batchState.SlowEntered.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);

            // While SLOW-HOLD keeps tx1 open with the fallback slot inserted, an unrelated cold endpoint MUST proceed immediately.
            var unrelatedSw = Stopwatch.StartNew();
            ISendEndpoint other = await bus.GetSendEndpointAsync("rel-cold-c-other", ct);
            await other.SendAsync(new RelWorkItem("UNRELATED-OK"), ct);
            await capture.WaitForCountAsync("cold-c-dst2", 1, TimeSpan.FromSeconds(5), ct);
            unrelatedSw.Stop();

            Assert.IsLessThan(TimeSpan.FromSeconds(3.5), unrelatedSw.Elapsed, $"Unrelated cold endpoint blocked for {unrelatedSw.Elapsed.TotalSeconds:F2}s.");

            await Task.WhenAll(
                capture.WaitForCountAsync("cold-c-dst1", 1, TimeSpan.FromSeconds(15), ct),
                capture.WaitForCountAsync("cold-c-dst2", 1, TimeSpan.FromSeconds(5), ct));

            Assert.IsTrue(await IsQueueEnabledAsync(testDb.ConnectionString, "q_rel_cold_c_src", ct), "q_rel_cold_c_src must stay enabled.");
            Assert.IsTrue(await IsQueueEnabledAsync(testDb.ConnectionString, "q_rel_cold_c_other", ct), "q_rel_cold_c_other must stay enabled.");
            Assert.AreEqual(1, capture.GetItems("cold-c-dst1").Count);
            Assert.AreEqual(1, capture.GetItems("cold-c-dst2").Count);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task SqlBrokerTransactionContext_DialogPoolFallbackHooks_RespectSavepointAndOuterRollback()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        var topoOptions = new TopologyOptions { ProvisioningMode = ProvisioningMode.AutoCreate };
        topoOptions.Endpoints.Add(new EndpointTopologyDefinition("sp-hook-dst"));
        TopologyModel model = TopologyModel.Build(topoOptions);
        string targetUri = model.Endpoints[0].ServiceUri;

        SqlConnectionFactory sqlFactory = testDb.CreateConnectionFactory();
        var provisioner = new TopologyProvisioner(sqlFactory);
        await provisioner.ProvisionAsync(model, topoOptions, ct);

        var realTxFactory = new SqlBrokerTransactionFactory(sqlFactory);
        var refusingTxFactory = new AutonomousRefusalTransactionFactory(realTxFactory) { FailAllAutonomous = true };
        var transport = new SqlServiceBrokerTransport();
        var store = new SqlDialogPoolStore(refusingTxFactory);
        var options = Microsoft.Extensions.Options.Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = testDb.ConnectionString,
            SchemaName = "sb",
            ProvisioningMode = ProvisioningMode.AutoCreate,
            Endpoints = { new EndpointTopologyDefinition("sp-hook-dst") },
        });
        using var pool = new DialogPoolManager(store, refusingTxFactory, transport, options);

        // 1. Savepoint rollback discards slot 0 from DB AND memory cache on outer commit.
        await using (IBrokerTransactionContext tx1 = await realTxFactory.BeginTransactionAsync(ct))
        {
            await tx1.SavepointAsync("sb_msg_0", ct);
            CachedDialogSlot slot0 = await pool.AcquireSlotForTransactionAsync(model, tx1, targetUri, slotIndex: 0, cancellationToken: ct);
            Assert.IsTrue(await tx1.TryRollbackToSavepointAsync("sb_msg_0", ct));
            await tx1.CommitAsync(ct);
            Assert.AreNotEqual(Guid.Empty, slot0.ConversationHandle);
        }

        Assert.AreEqual(0L, await CountDialogPoolSlotAsync(testDb.ConnectionString, targetUri, 0, ct));
        await Assert.ThrowsExactlyAsync<InvalidOperationException>(() =>
            pool.AcquireSlotAsync(model, targetUri, slotIndex: 0, cancellationToken: ct));

        // 2. Nested savepoints: rollback inner sb_msg_1 keeps slot 1 committed & cached while discarding slot 2.
        Guid keptHandle;
        await using (IBrokerTransactionContext tx2 = await realTxFactory.BeginTransactionAsync(ct))
        {
            await tx2.SavepointAsync("sb_msg_0", ct);
            CachedDialogSlot slot1 = await pool.AcquireSlotForTransactionAsync(model, tx2, targetUri, slotIndex: 1, cancellationToken: ct);
            keptHandle = slot1.ConversationHandle;

            await tx2.SavepointAsync("sb_msg_1", ct);
            _ = await pool.AcquireSlotForTransactionAsync(model, tx2, targetUri, slotIndex: 2, cancellationToken: ct);
            Assert.IsTrue(await tx2.TryRollbackToSavepointAsync("sb_msg_1", ct));
            await tx2.CommitAsync(ct);
        }

        Assert.AreEqual(1L, await CountDialogPoolSlotAsync(testDb.ConnectionString, targetUri, 1, ct));
        Assert.AreEqual(0L, await CountDialogPoolSlotAsync(testDb.ConnectionString, targetUri, 2, ct));
        CachedDialogSlot cachedSlot1 = await pool.AcquireSlotAsync(model, targetUri, slotIndex: 1, cancellationToken: ct);
        Assert.AreEqual(keptHandle, cachedSlot1.ConversationHandle);
        await Assert.ThrowsExactlyAsync<InvalidOperationException>(() =>
            pool.AcquireSlotAsync(model, targetUri, slotIndex: 2, cancellationToken: ct));

        // 3. Outer rollback discards slot 3 from DB AND memory cache.
        await using (IBrokerTransactionContext tx3 = await realTxFactory.BeginTransactionAsync(ct))
        {
            _ = await pool.AcquireSlotForTransactionAsync(model, tx3, targetUri, slotIndex: 3, cancellationToken: ct);
            await tx3.RollbackAsync(ct);
        }

        Assert.AreEqual(0L, await CountDialogPoolSlotAsync(testDb.ConnectionString, targetUri, 3, ct));
        await Assert.ThrowsExactlyAsync<InvalidOperationException>(() =>
            pool.AcquireSlotAsync(model, targetUri, slotIndex: 3, cancellationToken: ct));
    }

    private static async Task<long> CountDialogPoolSlotAsync(string connectionString, string targetServiceUri, int slotIndex, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand(
            "SELECT COUNT_BIG(*) FROM [sb].[DialogPool] WHERE [TargetService] = @target AND [SlotIndex] = @slot;",
            conn);
        cmd.Parameters.AddWithValue("@target", targetServiceUri);
        cmd.Parameters.AddWithValue("@slot", slotIndex);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task<bool> IsQueueEnabledAsync(string connectionString, string queueName, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand("SELECT is_receive_enabled FROM sys.service_queues WHERE name = @q;", conn);
        cmd.Parameters.AddWithValue("@q", queueName);
        return await cmd.ExecuteScalarAsync(ct) is true;
    }

    private static async Task<long> CountQueueMessagesAsync(string connectionString, string queueName, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        string escaped = SqlIdentifierValidator.EscapeBracketIdentifier(queueName);
        await using var cmd = new SqlCommand($"SELECT COUNT_BIG(*) FROM [sb].{escaped};", conn);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private sealed class AutonomousRefusalTransactionFactory(IBrokerTransactionFactory inner) : IBrokerTransactionFactory
    {
        private int _injectedFailures;
        private int _failAllAutonomous;
        private int _remainingAutonomousFailures;

        public bool FailAllAutonomous
        {
            get => Volatile.Read(ref _failAllAutonomous) == 1;
            set => Volatile.Write(ref _failAllAutonomous, value ? 1 : 0);
        }

        public int InjectedFailureCount => Volatile.Read(ref _injectedFailures);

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
            ThrowIfRefusing();
            return inner.ExecuteAutonomousAsync(action, cancellationToken);
        }

        public Task<TResult> ExecuteAutonomousAsync<TResult>(Func<IBrokerTransactionContext, CancellationToken, Task<TResult>> action, CancellationToken cancellationToken = default)
        {
            ThrowIfRefusing();
            return inner.ExecuteAutonomousAsync(action, cancellationToken);
        }

        private void ThrowIfRefusing()
        {
            if (FailAllAutonomous)
            {
                Interlocked.Increment(ref _injectedFailures);
                throw new InvalidOperationException("Timeout expired. The timeout period elapsed prior to obtaining a connection from the pool.");
            }

            int remaining = Interlocked.Decrement(ref _remainingAutonomousFailures);
            if (remaining >= 0)
            {
                Interlocked.Increment(ref _injectedFailures);
                throw new InvalidOperationException("Timeout expired. The timeout period elapsed prior to obtaining a connection from the pool.");
            }

            Interlocked.CompareExchange(ref _remainingAutonomousFailures, 0, remaining);
        }
    }

    [MessageType("urn:message:it9:cold-publish-event:v1")]
    private sealed record ColdPublishEvent(string Value);

    [MessageType("urn:message:it9:warmup-unbound-event:v1")]
    private sealed record WarmupUnboundEvent(string Value);

    private sealed class FanoutGateState
    {
        public TaskCompletionSource FirstEntered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class GatedColdPublishAConsumer(FanoutGateState gate) : IConsumer<RelWorkItem>
    {
        public async Task ConsumeAsync(ConsumeContext<RelWorkItem> context, CancellationToken cancellationToken = default)
        {
            gate.FirstEntered.TrySetResult();
            await gate.Release.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            await context.PublishAsync(new ColdPublishEvent(context.Message.Value), cancellationToken);
        }
    }

    private sealed class ColdEventSub1Consumer(RelCapture capture) : IConsumer<ColdPublishEvent>
    {
        public Task ConsumeAsync(ConsumeContext<ColdPublishEvent> context, CancellationToken cancellationToken = default)
        {
            capture.Record("cold-a-sub1", new CapturedRelItem(context.Message.Value, context.BrokerInfo.RetryAttempt, context.BrokerInfo.RedeliveryAttempt));
            return Task.CompletedTask;
        }
    }

    private sealed class ColdEventSub2Consumer(RelCapture capture) : IConsumer<ColdPublishEvent>
    {
        public Task ConsumeAsync(ConsumeContext<ColdPublishEvent> context, CancellationToken cancellationToken = default)
        {
            capture.Record("cold-a-sub2", new CapturedRelItem(context.Message.Value, context.BrokerInfo.RetryAttempt, context.BrokerInfo.RedeliveryAttempt));
            return Task.CompletedTask;
        }
    }

    private sealed class ColdEventSub3Consumer(RelCapture capture) : IConsumer<ColdPublishEvent>
    {
        public Task ConsumeAsync(ConsumeContext<ColdPublishEvent> context, CancellationToken cancellationToken = default)
        {
            capture.Record("cold-a-sub3", new CapturedRelItem(context.Message.Value, context.BrokerInfo.RetryAttempt, context.BrokerInfo.RedeliveryAttempt));
            return Task.CompletedTask;
        }
    }

    private sealed class SlowBatchGateState
    {
        public TaskCompletionSource FastEntered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource SlowEntered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseFast { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class SlowBatchFallbackConsumer(SlowBatchGateState state) : IConsumer<RelWorkItem>
    {
        public async Task ConsumeAsync(ConsumeContext<RelWorkItem> context, CancellationToken cancellationToken = default)
        {
            if (string.Equals(context.Message.Value, "FAST-FALLBACK", StringComparison.Ordinal))
            {
                state.FastEntered.TrySetResult();
                await state.ReleaseFast.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
                ISendEndpoint dst1 = await context.GetSendEndpointAsync("rel-cold-c-dst1", cancellationToken);
                await dst1.SendAsync(new RelWorkItem(context.Message.Value), cancellationToken);
                return;
            }

            state.SlowEntered.TrySetResult();
            await Task.Delay(TimeSpan.FromSeconds(7), cancellationToken).ConfigureAwait(false);
        }
    }

    private sealed class UnrelatedForwardConsumer : IConsumer<RelWorkItem>
    {
        public async Task ConsumeAsync(ConsumeContext<RelWorkItem> context, CancellationToken cancellationToken = default)
        {
            ISendEndpoint dst2 = await context.GetSendEndpointAsync("rel-cold-c-dst2", cancellationToken);
            await dst2.SendAsync(new RelWorkItem(context.Message.Value), cancellationToken);
        }
    }

    private sealed class Dst1CaptureConsumer(RelCapture capture) : IConsumer<RelWorkItem>
    {
        public Task ConsumeAsync(ConsumeContext<RelWorkItem> context, CancellationToken cancellationToken = default)
        {
            capture.Record("cold-c-dst1", new CapturedRelItem(context.Message.Value, context.BrokerInfo.RetryAttempt, context.BrokerInfo.RedeliveryAttempt));
            return Task.CompletedTask;
        }
    }

    private sealed class Dst2CaptureConsumer(RelCapture capture) : IConsumer<RelWorkItem>
    {
        public Task ConsumeAsync(ConsumeContext<RelWorkItem> context, CancellationToken cancellationToken = default)
        {
            capture.Record("cold-c-dst2", new CapturedRelItem(context.Message.Value, context.BrokerInfo.RetryAttempt, context.BrokerInfo.RedeliveryAttempt));
            return Task.CompletedTask;
        }
    }

    [MessageType("urn:message:it9:forwarded-event:v1")]
    private sealed record ForwardedEvent(string Value);

    private sealed class GateState
    {
        private int _entered;
        public TaskCompletionSource AllEntered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async Task EnterAndWaitAsync(CancellationToken ct)
        {
            if (Interlocked.Increment(ref _entered) >= 3)
            {
                AllEntered.TrySetResult();
            }

            await Release.Task.WaitAsync(ct).ConfigureAwait(false);
        }
    }

    private sealed class GatedForwardSendConsumer(GateState gate) : IConsumer<RelWorkItem>
    {
        public async Task ConsumeAsync(ConsumeContext<RelWorkItem> context, CancellationToken cancellationToken = default)
        {
            await gate.EnterAndWaitAsync(cancellationToken);
            ISendEndpoint dst = await context.GetSendEndpointAsync("fwd-dst", cancellationToken);
            await dst.SendAsync(new RelWorkItem(context.Message.Value), cancellationToken);
        }
    }

    private sealed class GatedForwardPublishConsumer(GateState gate) : IConsumer<RelWorkItem>
    {
        public async Task ConsumeAsync(ConsumeContext<RelWorkItem> context, CancellationToken cancellationToken = default)
        {
            await gate.EnterAndWaitAsync(cancellationToken);
            await context.PublishAsync(new ForwardedEvent(context.Message.Value), cancellationToken);
        }
    }

    private sealed class ForwardedEventCaptureConsumer(RelCapture capture) : IConsumer<ForwardedEvent>
    {
        public Task ConsumeAsync(ConsumeContext<ForwardedEvent> context, CancellationToken cancellationToken = default)
        {
            capture.Record("pub-dst", new CapturedRelItem(context.Message.Value, context.BrokerInfo.RetryAttempt, context.BrokerInfo.RedeliveryAttempt));
            return Task.CompletedTask;
        }
    }

    private sealed class GatedFailDlqConsumer(GateState gate) : IConsumer<RelWorkItem>
    {
        public async Task ConsumeAsync(ConsumeContext<RelWorkItem> context, CancellationToken cancellationToken = default)
        {
            await gate.EnterAndWaitAsync(cancellationToken);
            throw new InvalidOperationException("Simulated terminal consumer fault.");
        }
    }

    private sealed class SimpleCaptureConsumer(RelCapture capture) : IConsumer<RelWorkItem>
    {
        public Task ConsumeAsync(ConsumeContext<RelWorkItem> context, CancellationToken cancellationToken = default)
        {
            capture.Record("rel5-simple", new CapturedRelItem(context.Message.Value, context.BrokerInfo.RetryAttempt, context.BrokerInfo.RedeliveryAttempt));
            return Task.CompletedTask;
        }
    }

    private sealed record CrashRole(bool IsVictim, string CommittedEndpoint, int VictimDelayMs);

    private sealed record CrashRecoveryState(
        TaskCompletionSource VictimActive,
        Action OnVictimProcessed);

    private sealed class CrashRecoveryConsumer(CrashRecoveryState state, CrashRole role) : IConsumer<RelWorkItem>
    {
        public async Task ConsumeAsync(ConsumeContext<RelWorkItem> context, CancellationToken cancellationToken = default)
        {
            await Task.Delay(TimeSpan.FromMilliseconds(role.IsVictim ? role.VictimDelayMs : 5), cancellationToken);

            if (role.IsVictim)
            {
                state.OnVictimProcessed();
            }

            ISendEndpoint committed = await context.GetSendEndpointAsync(role.CommittedEndpoint, cancellationToken);
            await committed.SendAsync(new RelWorkItem(context.Message.Value), cancellationToken);
        }
    }
}
