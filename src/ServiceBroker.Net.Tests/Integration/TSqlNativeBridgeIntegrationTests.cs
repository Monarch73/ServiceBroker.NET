using System.Collections.Concurrent;
using System.Data;
using System.Diagnostics;
using System.Globalization;
using System.Net;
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
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Tests.Fixtures;

namespace ServiceBroker.Net.Tests.Integration;

/// <summary>
/// Real SQL Server 2022 integration tests for Feature #22 native T-SQL enqueue bridge
/// (<c>[sb].[sp_Send]</c> and <c>[sb].[sp_Publish]</c>): canonical <c>MessageEnvelope</c> v1.0 round-trip,
/// multicast fan-out, transaction &amp; trigger atomicity, multi-byte UTF-8 fidelity on non-UTF8 collations,
/// <c>PartitionKey</c> FIFO ordering, TTL DLQ expiry, <c>THROW 51001</c>–<c>51011</c> validation,
/// least-privilege <c>sb_sql_producer</c> isolation, Schema v4-to-v5 upgrade, <c>ValidateOnly</c>,
/// <c>NEW_BROKER</c> recovery, and 1,000-call zero-leak dialog rotation.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed class TSqlNativeBridgeIntegrationTests
{
    private const string OrderCommandUrn = "urn:message:it-tsql:order-placed:v2";
    private const string OrderEventUrn = "urn:message:it-tsql:order-event:v1";
    private const string UnsubscribedEventUrn = "urn:message:it-tsql:nobody-listens:v1";
    private const string UnicodeSample = "日本語 / €99.95 / 🚀 / \"quoted\" \\ slash";
    private const string ProducerRoleName = TopologyModel.DefaultSqlProducerRoleName;

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task SpSendRoundTripDeliversCanonicalEnvelopeToGrpcConsumer()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        const string endpointName = "tsql-orders";
        await using BridgeServerHost server = await BridgeServerHost.StartAsync(
            testDb.ConnectionString,
            opt => opt.Endpoints.Add(new EndpointTopologyDefinition(endpointName)),
            ct);

        var capture = new OrderCommandCapture();
        using IHost clientHost = BuildOrderCommandClient(server.GrpcAddress, "it-tsql-send", endpointName, capture);
        await clientHost.StartAsync(ct);
        try
        {
            Guid correlationId = Guid.CreateVersion7();
            Guid causationId = Guid.CreateVersion7();
            Guid conversationId = Guid.CreateVersion7();
            DateTimeOffset beforeSend = DateTimeOffset.UtcNow.AddSeconds(-2);

            string payloadJson = JsonSerializer.Serialize(new { orderNumber = "ERP-1001", amount = 249.50m });
            string headersJson = JsonSerializer.Serialize(new Dictionary<string, string>
            {
                ["x-erp-tenant"] = "acme",
                ["x-batch"] = "b-7",
            });

            Guid returnedMessageId;
            Guid defaultMessageId;
            await using (var conn = new SqlConnection(testDb.ConnectionString))
            {
                await conn.OpenAsync(ct);
                returnedMessageId = await ExecSpSendAsync(
                    conn,
                    targetEndpoint: endpointName,
                    messageType: OrderCommandUrn,
                    payloadJson: payloadJson,
                    correlationId: correlationId,
                    causationId: causationId,
                    conversationId: conversationId,
                    partitionKey: "cust-42",
                    routingKey: "orders.eu",
                    headersJson: headersJson,
                    timeToLiveSeconds: 120,
                    sourceEndpoint: "erp-sql",
                    ct: ct);

                defaultMessageId = await ExecSpSendAsync(
                    conn,
                    targetEndpoint: endpointName,
                    messageType: OrderCommandUrn,
                    payloadJson: JsonSerializer.Serialize(new { orderNumber = "ERP-1002", amount = 10.00m }),
                    ct: ct);
            }

            DateTimeOffset afterSend = DateTimeOffset.UtcNow.AddSeconds(2);
            Assert.AreNotEqual(Guid.Empty, returnedMessageId);
            Assert.AreNotEqual(Guid.Empty, defaultMessageId);

            await WaitUntilAsync(() => capture.Deliveries.Count >= 2, TimeSpan.FromSeconds(15), "Two sp_Send deliveries", ct);

            CapturedOrderCommand first = capture.Deliveries.Single(d => d.MessageId == returnedMessageId);
            Assert.AreEqual(correlationId, first.CorrelationId);
            Assert.AreEqual(causationId, first.CausationId);
            Assert.AreEqual(conversationId, first.ConversationId);
            Assert.IsTrue(first.SentAt >= beforeSend && first.SentAt <= afterSend, $"Unexpected SentAt: {first.SentAt:O}");
            Assert.IsNotNull(first.ExpiresAt);
            double ttlDeltaSeconds = Math.Abs((first.ExpiresAt.Value - first.SentAt).TotalSeconds - 120.0);
            Assert.IsLessThanOrEqualTo(1.0, ttlDeltaSeconds, $"Expected ~120s TTL delta, got {ttlDeltaSeconds:F3}s.");
            Assert.AreEqual("erp-sql", first.SourceService);
            Assert.AreEqual(TopologyModel.FormatEndpointServiceUri("//servicebroker.net", endpointName), first.DestinationService);
            Assert.AreEqual(2, first.SchemaVersion);
            Assert.AreEqual(OrderCommandUrn, first.MessageType);
            Assert.IsTrue(first.MessageTypes.Contains(OrderCommandUrn, StringComparer.Ordinal));
            Assert.AreEqual(ServiceBrokerHeaders.Sources.TSql, first.Headers[ServiceBrokerHeaders.Source]);
            Assert.AreEqual(ServiceBrokerHeaders.MessageKinds.Command, first.Headers[ServiceBrokerHeaders.MessageKind]);
            Assert.AreEqual("cust-42", first.Headers[ServiceBrokerHeaders.PartitionKey]);
            Assert.AreEqual("orders.eu", first.Headers[ServiceBrokerHeaders.RoutingKey]);
            Assert.AreEqual("acme", first.Headers["x-erp-tenant"]);
            Assert.AreEqual("b-7", first.Headers["x-batch"]);
            Assert.AreEqual("ERP-1001", first.Message.OrderNumber);
            Assert.AreEqual(249.50m, first.Message.Amount);

            CapturedOrderCommand defaulted = capture.Deliveries.Single(d => d.MessageId == defaultMessageId);
            Assert.AreEqual(defaultMessageId, defaulted.CorrelationId);
            Assert.AreEqual(ServiceBrokerHeaders.Sources.TSql, defaulted.SourceService);
            Assert.AreEqual(ServiceBrokerHeaders.Sources.TSql, defaulted.Headers[ServiceBrokerHeaders.Source]);
            Assert.AreEqual(ServiceBrokerHeaders.MessageKinds.Command, defaulted.Headers[ServiceBrokerHeaders.MessageKind]);
            Assert.AreEqual("ERP-1002", defaulted.Message.OrderNumber);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task SpPublishFansOutToMultipleSubscribersAndHandlesZeroSubscribers()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        const string subA = "tsql-sub-a";
        const string subB = "tsql-sub-b";
        await using BridgeServerHost server = await BridgeServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.Endpoints.Add(new EndpointTopologyDefinition(subA));
                opt.Endpoints.Add(new EndpointTopologyDefinition(subB));
            },
            ct);

        // First attach client briefly so both durable subscriptions are registered via gRPC.
        var capture = new EventFanOutCapture();
        using (IHost registerHost = BuildEventFanOutClient(server.GrpcAddress, "it-tsql-pub-reg", subA, subB, capture))
        {
            await registerHost.StartAsync(ct);
            try
            {
                await WaitUntilAsync(
                    async () => await CountSubscriptionsAsync(testDb.ConnectionString, OrderEventUrn, ct) == 2,
                    TimeSpan.FromSeconds(10),
                    "Two durable subscriptions registered",
                    ct);
            }
            finally
            {
                await registerHost.StopAsync(CancellationToken.None);
            }
        }

        // Publish while consumers are offline so we can inspect the raw wire MessageEnvelope directly in SQL.
        Guid eventMessageId;
        int matchedCount;
        int zeroMatchedCount;
        await using (var conn = new SqlConnection(testDb.ConnectionString))
        {
            await conn.OpenAsync(ct);
            (eventMessageId, matchedCount) = await ExecSpPublishAsync(
                conn,
                OrderEventUrn,
                JsonSerializer.Serialize(new { orderCode = "EVT-100" }),
                ct: ct);

            (_, zeroMatchedCount) = await ExecSpPublishAsync(
                conn,
                UnsubscribedEventUrn,
                JsonSerializer.Serialize(new { orderCode = "EVT-NONE" }),
                ct: ct);
        }

        Assert.AreNotEqual(Guid.Empty, eventMessageId);
        Assert.AreEqual(2, matchedCount);
        Assert.AreEqual(0, zeroMatchedCount);

        byte[] rawBody = await PeekFirstMessageBodyAsync(testDb.ConnectionString, "sb", TopologyModel.FormatEndpointQueueName(subA), ct);
        var serializer = new SystemTextJsonMessageSerializer();
        MessageEnvelope rawEnvelope = serializer.DeserializeEnvelope(rawBody);
        Assert.AreEqual(eventMessageId, rawEnvelope.MessageId);
        Assert.IsNull(rawEnvelope.DestinationService, "sp_Publish must omit destinationService in wire MessageEnvelope.");
        Assert.AreEqual(ServiceBrokerHeaders.MessageKinds.Event, rawEnvelope.Headers[ServiceBrokerHeaders.MessageKind]);
        Assert.AreEqual(ServiceBrokerHeaders.Sources.TSql, rawEnvelope.Headers[ServiceBrokerHeaders.Source]);

        // Now attach both independent .NET 10 subscribers and confirm both receive the fanned-out event.
        using IHost consumeHost = BuildEventFanOutClient(server.GrpcAddress, "it-tsql-pub-sub", subA, subB, capture);
        await consumeHost.StartAsync(ct);
        try
        {
            await WaitUntilAsync(
                () => capture.SubA.Any(e => e.MessageId == eventMessageId)
                      && capture.SubB.Any(e => e.MessageId == eventMessageId),
                TimeSpan.FromSeconds(15),
                "Both subscriber endpoints received sp_Publish event",
                ct);

            CapturedOrderEvent evA = capture.SubA.Single(e => e.MessageId == eventMessageId);
            CapturedOrderEvent evB = capture.SubB.Single(e => e.MessageId == eventMessageId);
            Assert.AreEqual("EVT-100", evA.OrderCode);
            Assert.AreEqual("EVT-100", evB.OrderCode);
            Assert.AreEqual(ServiceBrokerHeaders.MessageKinds.Event, evA.Headers[ServiceBrokerHeaders.MessageKind]);
            Assert.AreEqual(ServiceBrokerHeaders.MessageKinds.Event, evB.Headers[ServiceBrokerHeaders.MessageKind]);
            Assert.AreEqual(ServiceBrokerHeaders.Sources.TSql, evA.Headers[ServiceBrokerHeaders.Source]);
            Assert.AreEqual(ServiceBrokerHeaders.Sources.TSql, evB.Headers[ServiceBrokerHeaders.Source]);
        }
        finally
        {
            await consumeHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task CallerTransactionCommitRollbackAndAfterInsertTriggerAtomicity()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        const string subEndpoint = "tsql-atomic-sub";
        await using BridgeServerHost server = await BridgeServerHost.StartAsync(
            testDb.ConnectionString,
            opt => opt.Endpoints.Add(new EndpointTopologyDefinition(subEndpoint)),
            ct);

        var capture = new EventFanOutCapture();
        using IHost clientHost = BuildSingleEventClient(server.GrpcAddress, "it-tsql-atomic", subEndpoint, capture);
        await clientHost.StartAsync(ct);
        try
        {
            await WaitForSubscriptionCountAsync(testDb.ConnectionString, OrderEventUrn, 1, ct);

            await using (var conn = new SqlConnection(testDb.ConnectionString))
            {
                await conn.OpenAsync(ct);
                await using (var createTable = new SqlCommand(
                    """
                    CREATE TABLE [dbo].[ErpOrders] (
                        [Id] INT IDENTITY(1, 1) NOT NULL PRIMARY KEY CLUSTERED,
                        [OrderCode] NVARCHAR(64) NOT NULL
                    );
                    """,
                    conn))
                {
                    await createTable.ExecuteNonQueryAsync(ct);
                }

                // (a) COMMIT delivers atomically with row persistence.
                await using (var commitCmd = new SqlCommand(
                    $$"""
                    BEGIN TRANSACTION;
                    INSERT INTO [dbo].[ErpOrders] ([OrderCode]) VALUES (N'COMMIT-1');
                    DECLARE @mid UNIQUEIDENTIFIER;
                    DECLARE @matched INT;
                    EXEC [sb].[sp_Publish]
                        @MessageType = N'{{OrderEventUrn}}',
                        @PayloadJson = N'{"orderCode":"COMMIT-1"}',
                        @MessageId = @mid OUTPUT,
                        @MatchedSubscribers = @matched OUTPUT;
                    COMMIT TRANSACTION;
                    """,
                    conn))
                {
                    await commitCmd.ExecuteNonQueryAsync(ct);
                }

                await WaitUntilAsync(
                    () => capture.SubA.Any(static e => e.OrderCode == "COMMIT-1"),
                    TimeSpan.FromSeconds(15),
                    "Committed sp_Publish event delivery",
                    ct);
                Assert.AreEqual(1, await CountErpOrderAsync(conn, "COMMIT-1", ct));

                // (b) ROLLBACK suppresses delivery and rolls back row atomically.
                await using (var rollbackCmd = new SqlCommand(
                    $$"""
                    BEGIN TRANSACTION;
                    INSERT INTO [dbo].[ErpOrders] ([OrderCode]) VALUES (N'ROLLBACK-1');
                    DECLARE @mid UNIQUEIDENTIFIER;
                    DECLARE @matched INT;
                    EXEC [sb].[sp_Publish]
                        @MessageType = N'{{OrderEventUrn}}',
                        @PayloadJson = N'{"orderCode":"ROLLBACK-1"}',
                        @MessageId = @mid OUTPUT,
                        @MatchedSubscribers = @matched OUTPUT;
                    ROLLBACK TRANSACTION;
                    """,
                    conn))
                {
                    await rollbackCmd.ExecuteNonQueryAsync(ct);
                }

                Assert.AreEqual(0, await CountErpOrderAsync(conn, "ROLLBACK-1", ct));
                await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
                Assert.IsFalse(capture.SubA.Any(static e => e.OrderCode == "ROLLBACK-1"), "Rolled back transaction must deliver zero messages.");

                // (c) AFTER INSERT trigger calling sp_Publish commits cleanly under trigger XACT_ABORT semantics.
                await using (var createTrigger = new SqlCommand(
                    $$"""
                    CREATE TRIGGER [dbo].[TR_ErpOrders_AfterInsert]
                    ON [dbo].[ErpOrders]
                    AFTER INSERT
                    AS
                    BEGIN
                        SET NOCOUNT ON;
                        DECLARE @orderCode NVARCHAR(64);
                        SELECT TOP (1) @orderCode = [OrderCode] FROM inserted;
                        IF @orderCode IS NULL RETURN;
                        DECLARE @payload NVARCHAR(MAX) = JSON_OBJECT('orderCode': @orderCode);
                        DECLARE @mid UNIQUEIDENTIFIER;
                        DECLARE @matched INT;
                        EXEC [sb].[sp_Publish]
                            @MessageType = N'{{OrderEventUrn}}',
                            @PayloadJson = @payload,
                            @MessageId = @mid OUTPUT,
                            @MatchedSubscribers = @matched OUTPUT;
                    END;
                    """,
                    conn))
                {
                    await createTrigger.ExecuteNonQueryAsync(ct);
                }

                await using (var insertTriggerRow = new SqlCommand(
                    "INSERT INTO [dbo].[ErpOrders] ([OrderCode]) VALUES (N'TRIGGER-1');",
                    conn))
                {
                    await insertTriggerRow.ExecuteNonQueryAsync(ct);
                }

                await WaitUntilAsync(
                    () => capture.SubA.Any(static e => e.OrderCode == "TRIGGER-1"),
                    TimeSpan.FromSeconds(15),
                    "AFTER INSERT trigger sp_Publish event delivery",
                    ct);
                Assert.AreEqual(1, await CountErpOrderAsync(conn, "TRIGGER-1", ct));
            }
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task MultiByteUnicodePayloadAndHeadersRoundTripLosslesslyOnDefaultNonUtf8Collation()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        const string endpointName = "tsql-unicode";
        await using (var conn = new SqlConnection(testDb.ConnectionString))
        {
            await conn.OpenAsync(ct);
            await using var collCmd = new SqlCommand("SELECT CAST(DATABASEPROPERTYEX(DB_NAME(), 'Collation') AS NVARCHAR(128));", conn);
            string collation = Convert.ToString(await collCmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture) ?? string.Empty;
            Assert.IsFalse(
                collation.Contains("UTF8", StringComparison.OrdinalIgnoreCase),
                $"Expected default non-UTF8 database collation for Unicode regression test, got '{collation}'.");
        }

        await using BridgeServerHost server = await BridgeServerHost.StartAsync(
            testDb.ConnectionString,
            opt => opt.Endpoints.Add(new EndpointTopologyDefinition(endpointName)),
            ct);

        var capture = new UnicodeCapture();
        HostApplicationBuilder clientBuilder = Host.CreateApplicationBuilder();
        clientBuilder.Logging.SetMinimumLevel(LogLevel.Warning);
        clientBuilder.Services.AddSingleton(capture);
        clientBuilder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = server.GrpcAddress;
                opt.ApplicationName = "it-tsql-unicode";
                opt.ShutdownTimeout = TimeSpan.FromSeconds(3);
            });
            cfg.ReceiveEndpoint(endpointName, ep => ep.ConfigureConsumer<UnicodeCaptureConsumer>());
        });

        using IHost clientHost = clientBuilder.Build();
        await clientHost.StartAsync(ct);
        try
        {
            string payloadJson = JsonSerializer.Serialize(new { text = UnicodeSample });
            string headersJson = JsonSerializer.Serialize(new Dictionary<string, string>
            {
                ["x-unicode"] = UnicodeSample,
            });
            const string unicodePartitionKey = "pk-日本語-🚀";

            await using (var conn = new SqlConnection(testDb.ConnectionString))
            {
                await conn.OpenAsync(ct);
                await ExecSpSendAsync(
                    conn,
                    targetEndpoint: endpointName,
                    messageType: "urn:message:it-tsql:unicode-payload:v1",
                    payloadJson: payloadJson,
                    partitionKey: unicodePartitionKey,
                    headersJson: headersJson,
                    ct: ct);
            }

            (string Text, IReadOnlyDictionary<string, string> Headers) result = await capture.Received.Task
                .WaitAsync(TimeSpan.FromSeconds(15), ct);

            Assert.AreEqual(UnicodeSample, result.Text);
            Assert.AreEqual(UnicodeSample, result.Headers["x-unicode"]);
            Assert.AreEqual(unicodePartitionKey, result.Headers[ServiceBrokerHeaders.PartitionKey]);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task PartitionKeyPreservesFifoOrderingAndTimeToLiveExpiresToDlq()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        const string fifoEndpoint = "tsql-fifo";
        const string ttlEndpoint = "tsql-ttl";
        await using BridgeServerHost server = await BridgeServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.Endpoints.Add(new EndpointTopologyDefinition(fifoEndpoint));
                opt.Endpoints.Add(new EndpointTopologyDefinition(ttlEndpoint));
            },
            ct);

        var fifoState = new FifoSequenceCapture();
        HostApplicationBuilder fifoClientBuilder = Host.CreateApplicationBuilder();
        fifoClientBuilder.Logging.SetMinimumLevel(LogLevel.Warning);
        fifoClientBuilder.Services.AddSingleton(fifoState);
        fifoClientBuilder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = server.GrpcAddress;
                opt.ApplicationName = "it-tsql-fifo";
                opt.ShutdownTimeout = TimeSpan.FromSeconds(3);
            });
            cfg.ReceiveEndpoint(fifoEndpoint, ep =>
            {
                ep.ConcurrencyLimit = 8;
                ep.ConfigureConsumer<FifoSequenceConsumer>();
            });
        });

        using IHost fifoClient = fifoClientBuilder.Build();
        await fifoClient.StartAsync(ct);
        try
        {
            await using (var conn = new SqlConnection(testDb.ConnectionString))
            {
                await conn.OpenAsync(ct);
                for (int seq = 1; seq <= 20; seq++)
                {
                    await ExecSpSendAsync(
                        conn,
                        targetEndpoint: fifoEndpoint,
                        messageType: "urn:message:it-tsql:fifo-seq:v1",
                        payloadJson: JsonSerializer.Serialize(new { sequence = seq }),
                        partitionKey: "fifo-order-42",
                        ct: ct);
                }

                // Send expiring message while no consumer is attached to tsql-ttl.
                await ExecSpSendAsync(
                    conn,
                    targetEndpoint: ttlEndpoint,
                    messageType: "urn:message:it-tsql:fifo-seq:v1",
                    payloadJson: JsonSerializer.Serialize(new { sequence = 999 }),
                    timeToLiveSeconds: 1,
                    ct: ct);
            }

            await WaitUntilAsync(() => fifoState.Sequences.Count == 20, TimeSpan.FromSeconds(15), "20 FIFO messages consumed", ct);
            int[] expectedOrder = Enumerable.Range(1, 20).ToArray();
            CollectionAssert.AreEqual(expectedOrder, fifoState.Sequences.ToArray());
        }
        finally
        {
            await fifoClient.StopAsync(CancellationToken.None);
        }

        // Wait past the 1-second TTL before attaching the TTL consumer.
        await Task.Delay(TimeSpan.FromMilliseconds(1800), ct);

        var ttlState = new FifoSequenceCapture();
        HostApplicationBuilder ttlClientBuilder = Host.CreateApplicationBuilder();
        ttlClientBuilder.Logging.SetMinimumLevel(LogLevel.Warning);
        ttlClientBuilder.Services.AddSingleton(ttlState);
        ttlClientBuilder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = server.GrpcAddress;
                opt.ApplicationName = "it-tsql-ttl";
                opt.ShutdownTimeout = TimeSpan.FromSeconds(3);
            });
            cfg.ReceiveEndpoint(ttlEndpoint, ep =>
            {
                ep.ExpiredMessagePolicy = ExpiredMessagePolicy.MoveToDeadLetter;
                ep.ConfigureConsumer<FifoSequenceConsumer>();
            });
        });

        using IHost ttlClient = ttlClientBuilder.Build();
        await ttlClient.StartAsync(ct);
        try
        {
            DeadLetterEnvelope? dlqEnvelope = null;
            var sw = Stopwatch.StartNew();
            while (sw.Elapsed < TimeSpan.FromSeconds(10))
            {
                await using var conn = new SqlConnection(testDb.ConnectionString);
                await conn.OpenAsync(ct);
                await using var cmd = new SqlCommand($"SELECT TOP (1) CAST(message_body AS VARBINARY(MAX)) FROM [sb].[{TopologyModel.FormatEndpointDeadLetterQueueName(ttlEndpoint)}];", conn);
                object? scalar = await cmd.ExecuteScalarAsync(ct);
                if (scalar is byte[] bytes && bytes.Length > 0)
                {
                    dlqEnvelope = DeadLetterRouter.DeserializeDeadLetterEnvelope(bytes);
                    break;
                }

                await Task.Delay(TimeSpan.FromMilliseconds(150), ct);
            }

            Assert.IsNotNull(dlqEnvelope, "Expired T-SQL message must be routed to native DLQ.");
            Assert.AreEqual(DeadLetterReason.MessageExpired, dlqEnvelope.Reason);
            Assert.AreEqual(0, ttlState.Sequences.Count, "Expired T-SQL message must never invoke consumer.");
        }
        finally
        {
            await ttlClient.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task ValidationRejectsMalformedInputsWithExplicit51xxxErrors()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        var options = new TopologyOptions { ProvisioningMode = ProvisioningMode.AutoCreate };
        options.Endpoints.Add(new EndpointTopologyDefinition("orders"));
        TopologyModel model = TopologyModel.Build(options);
        await new TopologyProvisioner(testDb.CreateConnectionFactory()).ProvisionAsync(model, options, ct);

        await using var conn = new SqlConnection(testDb.ConnectionString);
        await conn.OpenAsync(ct);

        // 51001: Invalid @TargetEndpoint format (blank, uppercase, system path, dlq path, >64 chars)
        await AssertSpSendErrorAsync(conn, 51001, target: "", ct: ct);
        await AssertSpSendErrorAsync(conn, 51001, target: "Orders_Invalid", ct: ct);
        await AssertSpSendErrorAsync(conn, 51001, target: "system/retry", ct: ct);
        await AssertSpSendErrorAsync(conn, 51001, target: "orders/dlq", ct: ct);
        await AssertSpSendErrorAsync(conn, 51001, target: new string('a', 65), ct: ct);

        // 51002: Unknown @TargetEndpoint
        await AssertSpSendErrorAsync(conn, 51002, target: "unknown-endpoint", ct: ct);

        // 51003: Invalid @MessageType (non-URN, uppercase, CLR marker, backtick, trailing colon)
        await AssertSpSendErrorAsync(conn, 51003, messageType: "not-a-urn", ct: ct);
        await AssertSpSendErrorAsync(conn, 51003, messageType: "urn:Upper:Case:v1", ct: ct);
        await AssertSpSendErrorAsync(conn, 51003, messageType: "urn:ns:type, version=1.0", ct: ct);
        await AssertSpSendErrorAsync(conn, 51003, messageType: "urn:ns:type`1:v1", ct: ct);
        await AssertSpSendErrorAsync(conn, 51003, messageType: "urn:ns:", ct: ct);

        // 51004: Malformed or scalar @PayloadJson
        await AssertSpSendErrorAsync(conn, 51004, payloadJson: "", ct: ct);
        await AssertSpSendErrorAsync(conn, 51004, payloadJson: "{broken", ct: ct);
        await AssertSpSendErrorAsync(conn, 51004, payloadJson: "123", ct: ct);
        await AssertSpSendErrorAsync(conn, 51004, payloadJson: "\"bare-scalar\"", ct: ct);

        // 51005: Non-object @HeadersJson
        await AssertSpSendErrorAsync(conn, 51005, headersJson: "[1,2,3]", ct: ct);
        await AssertSpSendErrorAsync(conn, 51005, headersJson: "{bad", ct: ct);

        // 51006: Non-string, blank-key, oversized-key, or oversized-value header
        await AssertSpSendErrorAsync(conn, 51006, headersJson: "{\"n\":42}", ct: ct);
        await AssertSpSendErrorAsync(conn, 51006, headersJson: "{\"nested\":{\"a\":\"b\"}}", ct: ct);
        await AssertSpSendErrorAsync(conn, 51006, headersJson: "{\"   \":\"blank\"}", ct: ct);
        await AssertSpSendErrorAsync(conn, 51006, headersJson: JsonSerializer.Serialize(new Dictionary<string, string> { [new string('k', 257)] = "v" }), ct: ct);
        await AssertSpSendErrorAsync(conn, 51006, headersJson: JsonSerializer.Serialize(new Dictionary<string, string> { ["k"] = new string('v', 4097) }), ct: ct);

        // 51007: Reserved sb-* header spoofing
        await AssertSpSendErrorAsync(conn, 51007, headersJson: "{\"sb-source\":\"spoofed\"}", ct: ct);
        await AssertSpSendErrorAsync(conn, 51007, headersJson: "{\"SB-Partition-Key\":\"spoofed\"}", ct: ct);

        // 51008: > 64 total headers (caller + system)
        Dictionary<string, string> tooManyHeaders = Enumerable.Range(0, 63)
            .ToDictionary(static i => $"h-{i}", static i => i.ToString(CultureInfo.InvariantCulture));
        await AssertSpSendErrorAsync(conn, 51008, headersJson: JsonSerializer.Serialize(tooManyHeaders), ct: ct);

        Dictionary<string, string> sixtyOneHeaders = Enumerable.Range(0, 61)
            .ToDictionary(static i => $"h-{i}", static i => i.ToString(CultureInfo.InvariantCulture));
        await AssertSpSendErrorAsync(
            conn,
            51008,
            headersJson: JsonSerializer.Serialize(sixtyOneHeaders),
            partitionKey: "pk",
            routingKey: "rk",
            ct: ct);

        // 51009: Non-positive TTL
        await AssertSpSendErrorAsync(conn, 51009, timeToLiveSeconds: 0, ct: ct);
        await AssertSpSendErrorAsync(conn, 51009, timeToLiveSeconds: -5, ct: ct);

        // 51010: Blank @SourceEndpoint
        await AssertSpSendErrorAsync(conn, 51010, sourceEndpoint: "", ct: ct);
        await AssertSpSendErrorAsync(conn, 51010, sourceEndpoint: "   ", ct: ct);

        // 51011: Multi-byte UTF-8 envelope exceeding default 4 MiB MaxMessageSizeBytes (1.45M '€' = ~2.9M UTF-16 chars, ~4.35M UTF-8 bytes)
        string oversizedUtf8Payload = JsonSerializer.Serialize(new { text = new string('€', 1_450_000) });
        await AssertSpSendErrorAsync(conn, 51011, payloadJson: oversizedUtf8Payload, commandTimeoutSeconds: 60, ct: ct);
    }

    [TestMethod]
    public async Task LeastPrivilegeSqlProducerRoleSucceedsWithZeroDdlReceiveOrTableGrants()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        const string endpointName = "tsql-lp-orders";
        const string userName = "u_tsql_producer";
        var options = new TopologyOptions { ProvisioningMode = ProvisioningMode.AutoCreate };
        options.Endpoints.Add(new EndpointTopologyDefinition(endpointName));
        TopologyModel model = TopologyModel.Build(options);

        string grantScript = TopologyScriptGenerator.GenerateSqlProducerGrantScript(model, ProducerRoleName);
        await new TopologyProvisioner(testDb.CreateConnectionFactory()).ProvisionAsync(model, options, ct);

        await using (var setupConn = new SqlConnection(testDb.ConnectionString))
        {
            await setupConn.OpenAsync(ct);
            await using var setupCmd = new SqlCommand(
                $"""
                CREATE ROLE [{ProducerRoleName}];
                CREATE USER [{userName}] WITHOUT LOGIN;
                ALTER ROLE [{ProducerRoleName}] ADD MEMBER [{userName}];
                {grantScript}
                """,
                setupConn);
            await setupCmd.ExecuteNonQueryAsync(ct);
        }

        await using BridgeServerHost server = await BridgeServerHost.StartAsync(
            testDb.ConnectionString,
            opt => opt.Endpoints.Add(new EndpointTopologyDefinition(endpointName)),
            ct);

        var cmdCapture = new OrderCommandCapture();
        var evtCapture = new EventFanOutCapture();
        HostApplicationBuilder clientBuilder = Host.CreateApplicationBuilder();
        clientBuilder.Logging.SetMinimumLevel(LogLevel.Warning);
        clientBuilder.Services.AddSingleton(cmdCapture);
        clientBuilder.Services.AddSingleton(evtCapture);
        clientBuilder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = server.GrpcAddress;
                opt.ApplicationName = "it-tsql-lp";
                opt.ShutdownTimeout = TimeSpan.FromSeconds(3);
            });
            cfg.ReceiveEndpoint(endpointName, ep =>
            {
                ep.ConfigureConsumer<OrderCommandCaptureConsumer>();
                ep.ConfigureConsumer<SubAEventConsumer>();
            });
        });

        using IHost clientHost = clientBuilder.Build();
        await clientHost.StartAsync(ct);
        try
        {
            await WaitForSubscriptionCountAsync(testDb.ConnectionString, OrderEventUrn, 1, ct);

            await using var conn = new SqlConnection(testDb.ConnectionString);
            await conn.OpenAsync(ct);
            await using (var imp = new SqlCommand($"EXECUTE AS USER = N'{userName}';", conn))
            {
                await imp.ExecuteNonQueryAsync(ct);
            }

            try
            {
                // Verify zero direct table read, queue receive, or DDL permissions.
                await AssertPermissionDeniedAsync(conn, "SELECT COUNT(*) FROM [sb].[Subscriptions];", ct);
                await AssertPermissionDeniedAsync(conn, "SELECT COUNT(*) FROM [sb].[TSqlDialogPool];", ct);
                await AssertPermissionDeniedAsync(
                    conn,
                    $"RECEIVE TOP (1) message_body FROM [sb].[{TopologyModel.FormatEndpointQueueName(endpointName)}];",
                    ct);
                await AssertPermissionDeniedAsync(conn, "CREATE QUEUE [sb].[q_unauth_tsql_producer];", ct);

                // Verify sp_Send and sp_Publish execute cleanly under EXECUTE AS OWNER.
                Guid sentId = await ExecSpSendAsync(
                    conn,
                    targetEndpoint: endpointName,
                    messageType: OrderCommandUrn,
                    payloadJson: JsonSerializer.Serialize(new { orderNumber = "LP-CMD-1", amount = 55.00m }),
                    ct: ct);
                (Guid pubId, int matched) = await ExecSpPublishAsync(
                    conn,
                    OrderEventUrn,
                    JsonSerializer.Serialize(new { orderCode = "LP-EVT-1" }),
                    ct: ct);

                Assert.AreNotEqual(Guid.Empty, sentId);
                Assert.AreNotEqual(Guid.Empty, pubId);
                Assert.AreEqual(1, matched);
            }
            finally
            {
                await using var revert = new SqlCommand("REVERT;", conn);
                await revert.ExecuteNonQueryAsync(CancellationToken.None);
            }

            await WaitUntilAsync(
                () => cmdCapture.Deliveries.Any(static c => c.Message.OrderNumber == "LP-CMD-1")
                      && evtCapture.SubA.Any(static e => e.OrderCode == "LP-EVT-1"),
                TimeSpan.FromSeconds(15),
                "Least-privilege sp_Send and sp_Publish deliveries",
                ct);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task SchemaV4ToCurrentUpgradeValidateOnlyAndNewBrokerRecovery()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        const string endpointName = "tsql-upg-orders";
        var autoOptions = new TopologyOptions { ProvisioningMode = ProvisioningMode.AutoCreate };
        autoOptions.Endpoints.Add(new EndpointTopologyDefinition(endpointName));
        var validateOptions = new TopologyOptions { ProvisioningMode = ProvisioningMode.ValidateOnly };
        validateOptions.Endpoints.Add(new EndpointTopologyDefinition(endpointName));
        TopologyModel model = TopologyModel.Build(autoOptions);

        // 1. Seed Schema v4 manually (skipping Schema v5 objects).
        await using (var conn = new SqlConnection(testDb.ConnectionString))
        {
            await conn.OpenAsync(ct);
            foreach (string statement in TopologyScriptGenerator.GenerateProvisioningStatements(model))
            {
                if (IsSchemaV5Statement(statement))
                {
                    continue;
                }

                await using var cmd = new SqlCommand(statement, conn);
                await cmd.ExecuteNonQueryAsync(ct);
            }

            await using var seedV4 = new SqlCommand(
                """
                INSERT INTO [sb].[SchemaVersions] ([Version], [Description], [LibraryVersion], [ServiceBrokerGuid], [AppliedAtUtc])
                SELECT 4, N'Schema v4 baseline', N'2.3.0', d.service_broker_guid, SYSUTCDATETIME()
                FROM sys.databases AS d WHERE d.database_id = DB_ID();
                """,
                conn);
            await seedV4.ExecuteNonQueryAsync(ct);
        }

        // 2. Upgrade v4 to the current schema via AutoCreate.
        var provisioner = new TopologyProvisioner(testDb.CreateConnectionFactory());
        TopologyProvisioningResult upgraded = await provisioner.ProvisionAsync(model, autoOptions, ct);
        Assert.AreEqual(6, upgraded.SchemaVersion);
        Assert.AreEqual(TopologyModel.CurrentSchemaVersion, upgraded.SchemaVersion);

        // 3. Grant EXECUTE to sb_sql_producer, re-run AutoCreate idempotently, and verify grants are preserved.
        const string grantUser = "u_v5_grant_check";
        string grantScript = TopologyScriptGenerator.GenerateSqlProducerGrantScript(model, ProducerRoleName);
        await using (var conn = new SqlConnection(testDb.ConnectionString))
        {
            await conn.OpenAsync(ct);
            await using var roleCmd = new SqlCommand(
                $"""
                CREATE ROLE [{ProducerRoleName}];
                CREATE USER [{grantUser}] WITHOUT LOGIN;
                ALTER ROLE [{ProducerRoleName}] ADD MEMBER [{grantUser}];
                {grantScript}
                """,
                conn);
            await roleCmd.ExecuteNonQueryAsync(ct);
        }

        await provisioner.ProvisionAsync(model, autoOptions, ct);

        await using (var conn = new SqlConnection(testDb.ConnectionString))
        {
            await conn.OpenAsync(ct);
            await using (var imp = new SqlCommand($"EXECUTE AS USER = N'{grantUser}';", conn))
            {
                await imp.ExecuteNonQueryAsync(ct);
            }

            try
            {
                Guid id = await ExecSpSendAsync(
                    conn,
                    endpointName,
                    OrderCommandUrn,
                    JsonSerializer.Serialize(new { orderNumber = "GRANT-PRESERVED", amount = 1.00m }),
                    ct: ct);
                Assert.AreNotEqual(Guid.Empty, id);
            }
            finally
            {
                await using var revert = new SqlCommand("REVERT;", conn);
                await revert.ExecuteNonQueryAsync(CancellationToken.None);
            }
        }

        // 4. Verify ValidateOnly detects missing v5 objects without executing DDL.
        await ExecuteSqlAsync(testDb.ConnectionString, "DROP PROCEDURE [sb].[sp_Send];", ct);
        TopologyValidationException missingSendEx = await Assert.ThrowsExactlyAsync<TopologyValidationException>(
            () => provisioner.ProvisionAsync(model, validateOptions, ct));
        Assert.IsTrue(missingSendEx.MissingObjects.Contains("PROCEDURE:[sb].[sp_Send]", StringComparer.Ordinal));
        Assert.AreEqual(0, await QueryScalarIntAsync(testDb.ConnectionString, "SELECT COUNT(*) FROM sys.procedures AS p INNER JOIN sys.schemas AS s ON p.schema_id = s.schema_id WHERE s.name = N'sb' AND p.name = N'sp_Send';", ct));

        await ExecuteSqlAsync(testDb.ConnectionString, "DROP PROCEDURE [sb].[sp_Publish];", ct);
        TopologyValidationException missingPubEx = await Assert.ThrowsExactlyAsync<TopologyValidationException>(
            () => provisioner.ProvisionAsync(model, validateOptions, ct));
        Assert.IsTrue(missingPubEx.MissingObjects.Contains("PROCEDURE:[sb].[sp_Publish]", StringComparer.Ordinal));

        await ExecuteSqlAsync(testDb.ConnectionString, "DROP TABLE [sb].[TSqlDialogPool];", ct);
        TopologyValidationException missingTableEx = await Assert.ThrowsExactlyAsync<TopologyValidationException>(
            () => provisioner.ProvisionAsync(model, validateOptions, ct));
        Assert.IsTrue(missingTableEx.MissingObjects.Contains("TABLE:[sb].[TSqlDialogPool]", StringComparer.Ordinal));

        await ExecuteSqlAsync(
            testDb.ConnectionString,
            """
            DROP SERVICE [//servicebroker.net/services/system/tsql-initiator];
            DROP QUEUE [sb].[q_tsql_initiator];
            """,
            ct);
        TopologyValidationException missingInitEx = await Assert.ThrowsExactlyAsync<TopologyValidationException>(
            () => provisioner.ProvisionAsync(model, validateOptions, ct));
        Assert.IsTrue(missingInitEx.MissingObjects.Contains("QUEUE:[sb].[q_tsql_initiator]", StringComparer.Ordinal));
        Assert.IsTrue(missingInitEx.MissingObjects.Contains("SERVICE:[//servicebroker.net/services/system/tsql-initiator]", StringComparer.Ordinal));

        // 5. Re-provision, seed pool row, simulate NEW_BROKER, confirm pool purge & seamless recovery.
        await provisioner.ProvisionAsync(model, autoOptions, ct);
        await using (var conn = new SqlConnection(testDb.ConnectionString))
        {
            await conn.OpenAsync(ct);
            await ExecSpSendAsync(
                conn,
                endpointName,
                OrderCommandUrn,
                JsonSerializer.Serialize(new { orderNumber = "PRE-NB", amount = 2.00m }),
                ct: ct);
        }

        Assert.IsGreaterThanOrEqualTo(1, await QueryScalarIntAsync(testDb.ConnectionString, "SELECT COUNT(*) FROM [sb].[TSqlDialogPool];", ct));

        await SetNewBrokerAsync(testDb.ConnectionString, testDb.DatabaseName, ct);
        TopologyProvisioningResult postNb = await provisioner.ProvisionAsync(model, autoOptions, ct);
        Assert.IsTrue(postNb.BrokerGuidChanged);
        Assert.AreEqual(0, await QueryScalarIntAsync(testDb.ConnectionString, "SELECT COUNT(*) FROM [sb].[TSqlDialogPool];", ct));

        await using BridgeServerHost recoveryServer = await BridgeServerHost.StartAsync(
            testDb.ConnectionString,
            opt => opt.Endpoints.Add(new EndpointTopologyDefinition(endpointName)),
            ct);

        var capture = new OrderCommandCapture();
        using IHost clientHost = BuildOrderCommandClient(recoveryServer.GrpcAddress, "it-tsql-nb", endpointName, capture);
        await clientHost.StartAsync(ct);
        try
        {
            await using (var conn = new SqlConnection(testDb.ConnectionString))
            {
                await conn.OpenAsync(ct);
                await ExecSpSendAsync(
                    conn,
                    endpointName,
                    OrderCommandUrn,
                    JsonSerializer.Serialize(new { orderNumber = "POST-NB", amount = 3.00m }),
                    ct: ct);
            }

            await WaitUntilAsync(
                () => capture.Deliveries.Any(static d => d.Message.OrderNumber == "POST-NB"),
                TimeSpan.FromSeconds(15),
                "Seamless sp_Send recovery after NEW_BROKER",
                ct);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task ThousandSequentialCallsAndDialogRotationLeaveZeroLeakedConversations()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        const string endpointName = "tsql-soak";
        string targetServiceUri = TopologyModel.FormatEndpointServiceUri("//servicebroker.net", endpointName);
        const int totalMessages = 1000;

        await using BridgeServerHost server = await BridgeServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.MaxDialogAge = TimeSpan.FromSeconds(4);
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                opt.Endpoints.Add(new EndpointTopologyDefinition(endpointName));
            },
            ct);

        var capture = new SoakCountCapture();
        HostApplicationBuilder clientBuilder = Host.CreateApplicationBuilder();
        clientBuilder.Logging.SetMinimumLevel(LogLevel.Warning);
        clientBuilder.Services.AddSingleton(capture);
        clientBuilder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = server.GrpcAddress;
                opt.ApplicationName = "it-tsql-soak";
                opt.ShutdownTimeout = TimeSpan.FromSeconds(3);
            });
            cfg.ReceiveEndpoint(endpointName, ep =>
            {
                ep.ConcurrencyLimit = 8;
                ep.ConfigureConsumer<SoakCountConsumer>();
            });
        });

        using IHost clientHost = clientBuilder.Build();
        await clientHost.StartAsync(ct);
        try
        {
            await using (var conn = new SqlConnection(testDb.ConnectionString))
            {
                await conn.OpenAsync(ct);
                await using var cmd = new SqlCommand("[sb].[sp_Send]", conn)
                {
                    CommandType = CommandType.StoredProcedure,
                };
                SqlParameter targetParam = cmd.Parameters.Add("@TargetEndpoint", SqlDbType.NVarChar, 128);
                SqlParameter typeParam = cmd.Parameters.Add("@MessageType", SqlDbType.NVarChar, 256);
                SqlParameter payloadParam = cmd.Parameters.Add("@PayloadJson", SqlDbType.NVarChar, -1);
                SqlParameter partitionParam = cmd.Parameters.Add("@PartitionKey", SqlDbType.NVarChar, 256);
                SqlParameter msgIdParam = cmd.Parameters.Add("@MessageId", SqlDbType.UniqueIdentifier);
                msgIdParam.Direction = ParameterDirection.Output;

                targetParam.Value = endpointName;
                typeParam.Value = "urn:message:it-tsql:soak-item:v1";

                for (int i = 1; i <= totalMessages; i++)
                {
                    payloadParam.Value = $"{{\"index\":{i}}}";
                    partitionParam.Value = $"pk-{i % 32}";
                    msgIdParam.Value = DBNull.Value;
                    await cmd.ExecuteNonQueryAsync(ct);
                }
            }

            await WaitUntilAsync(
                () => capture.Count >= totalMessages,
                TimeSpan.FromSeconds(45),
                $"All {totalMessages} sp_Send soak messages consumed",
                ct,
                async () =>
                {
                    string queue = TopologyModel.FormatEndpointQueueName(endpointName);
                    int queued = await CountAsync($"[sb].[{queue}]");
                    int deadLettered = await CountAsync($"[sb].[{queue}{TopologyModel.DeadLetterQueueSuffix}]");
                    int retrying = await CountAsync($"[sb].[{TopologyModel.DefaultRetryQueueName}]");
                    int transmitting = await CountAsync("sys.transmission_queue");
                    return $"received={capture.Count}/{totalMessages}, {queue}={queued}, dead-letter queue={deadLettered}, retry queue={retrying}, sys.transmission_queue={transmitting}";

                    Task<int> CountAsync(string source) =>
                        QueryScalarIntAsync(testDb.ConnectionString, $"SELECT COUNT(*) FROM {source} WITH (NOLOCK);", ct);
                });
            Assert.AreEqual(totalMessages, capture.Count);

            HashSet<Guid> originalHandles = await ReadTSqlPoolHandlesAsync(testDb.ConnectionString, targetServiceUri, ct);
            Assert.IsGreaterThanOrEqualTo(1, originalHandles.Count);
            Assert.IsLessThanOrEqualTo(TopologyModel.DefaultTSqlDialogPoolSize, originalHandles.Count);

            // Force every pooled dialog to expire so TSqlInitiatorCleanerWorker rotates all slots.
            await ExecuteSqlAsync(
                testDb.ConnectionString,
                "UPDATE [sb].[TSqlDialogPool] SET [ExpiresAtUtc] = DATEADD(MINUTE, -5, SYSUTCDATETIME());",
                ct);

            await WaitUntilAsync(
                async () =>
                {
                    HashSet<Guid> current = await ReadTSqlPoolHandlesAsync(testDb.ConnectionString, targetServiceUri, ct);
                    return current.Count > 0
                           && current.Count <= TopologyModel.DefaultTSqlDialogPoolSize
                           && !current.Overlaps(originalHandles);
                },
                TimeSpan.FromSeconds(20),
                "TSqlInitiatorCleanerWorker rotates all expired pool handles",
                ct);

            // Wait for EndDialog draining on [sb].[q_tsql_initiator] and zero leaked CLOSED/ERROR dialogs.
            await WaitUntilAsync(
                async () => await QueryScalarIntAsync(testDb.ConnectionString, "SELECT COUNT(*) FROM [sb].[q_tsql_initiator];", ct) == 0,
                TimeSpan.FromSeconds(15),
                "q_tsql_initiator EndDialog drain",
                ct);

            var sw = Stopwatch.StartNew();
            string lastDiagnostics = string.Empty;
            int leakedCount = -1;
            while (sw.Elapsed < TimeSpan.FromSeconds(15))
            {
                (leakedCount, lastDiagnostics) = await QueryLeakedEndpointsAsync(testDb.ConnectionString, targetServiceUri, ct);
                if (leakedCount == 0)
                {
                    break;
                }

                await Task.Delay(TimeSpan.FromMilliseconds(200), ct);
            }

            Assert.AreEqual(0, leakedCount, $"Expected 0 leaked ER/DI/DO conversation endpoints, found {leakedCount}: {lastDiagnostics}");
            int activePoolEndpoints = await QueryScalarIntAsync(
                testDb.ConnectionString,
                $"SELECT COUNT(*) FROM sys.conversation_endpoints WHERE far_service = N'{targetServiceUri}' AND state = 'CO';",
                ct);
            Assert.IsLessThanOrEqualTo(
                TopologyModel.DefaultTSqlDialogPoolSize,
                activePoolEndpoints,
                $"Expected <= {TopologyModel.DefaultTSqlDialogPoolSize} open CO initiator endpoints for {targetServiceUri}.");
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    private static bool IsSchemaV5Statement(string statement) =>
        statement.Contains(TopologyModel.TSqlDialogPoolTableName, StringComparison.OrdinalIgnoreCase)
        || statement.Contains(TopologyModel.DefaultTSqlInitiatorQueueName, StringComparison.OrdinalIgnoreCase)
        || statement.Contains(TopologyModel.TSqlInitiatorServicePath, StringComparison.OrdinalIgnoreCase)
        || statement.Contains(TopologyModel.MatchRoutingKeyFunctionName, StringComparison.OrdinalIgnoreCase)
        || statement.Contains(TopologyModel.SendStoredProcedureName, StringComparison.OrdinalIgnoreCase)
        || statement.Contains(TopologyModel.PublishStoredProcedureName, StringComparison.OrdinalIgnoreCase);

    private static async Task<Guid> ExecSpSendAsync(
        SqlConnection conn,
        string targetEndpoint,
        string messageType,
        string payloadJson,
        Guid? correlationId = null,
        Guid? causationId = null,
        Guid? conversationId = null,
        string? partitionKey = null,
        string? routingKey = null,
        string? headersJson = null,
        int? timeToLiveSeconds = null,
        string? sourceEndpoint = null,
        int commandTimeoutSeconds = 30,
        CancellationToken ct = default)
    {
        await using var cmd = new SqlCommand("[sb].[sp_Send]", conn)
        {
            CommandType = CommandType.StoredProcedure,
            CommandTimeout = commandTimeoutSeconds,
        };
        cmd.Parameters.Add(new SqlParameter("@TargetEndpoint", SqlDbType.NVarChar, 128) { Value = targetEndpoint });
        cmd.Parameters.Add(new SqlParameter("@MessageType", SqlDbType.NVarChar, 256) { Value = messageType });
        cmd.Parameters.Add(new SqlParameter("@PayloadJson", SqlDbType.NVarChar, -1) { Value = payloadJson });
        var msgIdParam = new SqlParameter("@MessageId", SqlDbType.UniqueIdentifier)
        {
            Direction = ParameterDirection.Output,
            Value = DBNull.Value,
        };
        cmd.Parameters.Add(msgIdParam);
        cmd.Parameters.Add(new SqlParameter("@CorrelationId", SqlDbType.UniqueIdentifier) { Value = (object?)correlationId ?? DBNull.Value });
        cmd.Parameters.Add(new SqlParameter("@PartitionKey", SqlDbType.NVarChar, 256) { Value = (object?)partitionKey ?? DBNull.Value });
        cmd.Parameters.Add(new SqlParameter("@HeadersJson", SqlDbType.NVarChar, -1) { Value = (object?)headersJson ?? DBNull.Value });
        cmd.Parameters.Add(new SqlParameter("@TimeToLiveSeconds", SqlDbType.Int) { Value = (object?)timeToLiveSeconds ?? DBNull.Value });
        if (sourceEndpoint is not null)
        {
            cmd.Parameters.Add(new SqlParameter("@SourceEndpoint", SqlDbType.NVarChar, 128) { Value = sourceEndpoint });
        }

        cmd.Parameters.Add(new SqlParameter("@RoutingKey", SqlDbType.NVarChar, 256) { Value = (object?)routingKey ?? DBNull.Value });
        cmd.Parameters.Add(new SqlParameter("@CausationId", SqlDbType.UniqueIdentifier) { Value = (object?)causationId ?? DBNull.Value });
        cmd.Parameters.Add(new SqlParameter("@ConversationId", SqlDbType.UniqueIdentifier) { Value = (object?)conversationId ?? DBNull.Value });

        await cmd.ExecuteNonQueryAsync(ct);
        return msgIdParam.Value is Guid id ? id : Guid.Empty;
    }

    private static async Task<(Guid MessageId, int MatchedSubscribers)> ExecSpPublishAsync(
        SqlConnection conn,
        string messageType,
        string payloadJson,
        CancellationToken ct = default)
    {
        await using var cmd = new SqlCommand("[sb].[sp_Publish]", conn)
        {
            CommandType = CommandType.StoredProcedure,
        };
        cmd.Parameters.Add(new SqlParameter("@MessageType", SqlDbType.NVarChar, 256) { Value = messageType });
        cmd.Parameters.Add(new SqlParameter("@PayloadJson", SqlDbType.NVarChar, -1) { Value = payloadJson });
        var msgIdParam = new SqlParameter("@MessageId", SqlDbType.UniqueIdentifier)
        {
            Direction = ParameterDirection.Output,
            Value = DBNull.Value,
        };
        var matchedParam = new SqlParameter("@MatchedSubscribers", SqlDbType.Int)
        {
            Direction = ParameterDirection.Output,
            Value = DBNull.Value,
        };
        cmd.Parameters.Add(msgIdParam);
        cmd.Parameters.Add(matchedParam);

        await cmd.ExecuteNonQueryAsync(ct);
        Guid messageId = msgIdParam.Value is Guid id ? id : Guid.Empty;
        int matched = matchedParam.Value is int count ? count : -1;
        return (messageId, matched);
    }

    private static async Task AssertSpSendErrorAsync(
        SqlConnection conn,
        int expectedErrorNumber,
        string target = "orders",
        string messageType = OrderCommandUrn,
        string payloadJson = "{\"ok\":true}",
        string? headersJson = null,
        string? partitionKey = null,
        string? routingKey = null,
        int? timeToLiveSeconds = null,
        string? sourceEndpoint = null,
        int commandTimeoutSeconds = 30,
        CancellationToken ct = default)
    {
        SqlException ex = await Assert.ThrowsExactlyAsync<SqlException>(() =>
            ExecSpSendAsync(
                conn,
                targetEndpoint: target,
                messageType: messageType,
                payloadJson: payloadJson,
                partitionKey: partitionKey,
                routingKey: routingKey,
                headersJson: headersJson,
                timeToLiveSeconds: timeToLiveSeconds,
                sourceEndpoint: sourceEndpoint,
                commandTimeoutSeconds: commandTimeoutSeconds,
                ct: ct));
        Assert.AreEqual(expectedErrorNumber, ex.Number, $"Expected SQL error {expectedErrorNumber}, got {ex.Number}: {ex.Message}");
    }

    private static async Task AssertPermissionDeniedAsync(SqlConnection conn, string sql, CancellationToken ct)
    {
        SqlException ex = await Assert.ThrowsExactlyAsync<SqlException>(async () =>
        {
            await using var cmd = new SqlCommand(sql, conn);
            await cmd.ExecuteNonQueryAsync(ct);
        });
        Assert.IsTrue(
            ex.Number is 229 or 230 or 262 or 1088 or 15247 or 297,
            $"Expected SQL permission denied error for '{sql}', got {ex.Number}: {ex.Message}");
    }

    private static async Task<byte[]> PeekFirstMessageBodyAsync(
        string connectionString,
        string schemaName,
        string queueName,
        CancellationToken ct)
    {
        string qualifiedQueue = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, queueName);
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand($"SELECT TOP (1) CAST(message_body AS VARBINARY(MAX)) FROM {qualifiedQueue};", conn);
        object? result = await cmd.ExecuteScalarAsync(ct);
        Assert.IsInstanceOfType<byte[]>(result, $"Expected queued message body in {qualifiedQueue}.");
        return (byte[])result;
    }

    private static async Task<int> CountSubscriptionsAsync(string connectionString, string messageType, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand("SELECT COUNT(*) FROM [sb].[Subscriptions] WHERE [MessageType] = @mt;", conn);
        cmd.Parameters.Add(new SqlParameter("@mt", SqlDbType.NVarChar, 256) { Value = messageType });
        return Convert.ToInt32(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task WaitForSubscriptionCountAsync(
        string connectionString,
        string messageType,
        int expectedCount,
        CancellationToken ct) =>
        await WaitUntilAsync(
            async () => await CountSubscriptionsAsync(connectionString, messageType, ct) == expectedCount,
            TimeSpan.FromSeconds(10),
            $"{expectedCount} subscription(s) registered for {messageType}",
            ct);

    private static async Task<int> CountErpOrderAsync(SqlConnection conn, string orderCode, CancellationToken ct)
    {
        await using var cmd = new SqlCommand("SELECT COUNT(*) FROM [dbo].[ErpOrders] WHERE [OrderCode] = @code;", conn);
        cmd.Parameters.Add(new SqlParameter("@code", SqlDbType.NVarChar, 64) { Value = orderCode });
        return Convert.ToInt32(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task<int> QueryScalarIntAsync(string connectionString, string sql, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand(sql, conn);
        return Convert.ToInt32(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task ExecuteSqlAsync(string connectionString, string sql, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand(sql, conn);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task SetNewBrokerAsync(string dbConnectionString, string dbName, CancellationToken ct)
    {
        using (var dbPool = new SqlConnection(dbConnectionString))
        {
            SqlConnection.ClearPool(dbPool);
        }

        var masterBuilder = new SqlConnectionStringBuilder(dbConnectionString) { InitialCatalog = "master" };
        await using var masterConn = new SqlConnection(masterBuilder.ConnectionString);
        await masterConn.OpenAsync(ct);
        string escapedDb = SqlIdentifierValidator.EscapeBracketIdentifier(dbName);
        await using var cmd = new SqlCommand($"ALTER DATABASE {escapedDb} SET NEW_BROKER WITH ROLLBACK IMMEDIATE;", masterConn);
        await cmd.ExecuteNonQueryAsync(ct);
    }

    private static async Task<HashSet<Guid>> ReadTSqlPoolHandlesAsync(
        string connectionString,
        string targetServiceUri,
        CancellationToken ct)
    {
        var handles = new HashSet<Guid>();
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand(
            "SELECT [ConversationHandle] FROM [sb].[TSqlDialogPool] WHERE [TargetService] = @target;",
            conn);
        cmd.Parameters.Add(new SqlParameter("@target", SqlDbType.NVarChar, 256) { Value = targetServiceUri });
        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            handles.Add(reader.GetGuid(0));
        }

        return handles;
    }

    private static async Task<(int Count, string Diagnostics)> QueryLeakedEndpointsAsync(
        string connectionString,
        string targetServiceUri,
        CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand(
            """
            SELECT far_service, state, COUNT(*)
            FROM sys.conversation_endpoints
            WHERE far_service IN (@target, N'//servicebroker.net/services/system/tsql-initiator')
              AND state IN ('ER', 'DI', 'DO')
            GROUP BY far_service, state;
            """,
            conn);
        cmd.Parameters.Add(new SqlParameter("@target", SqlDbType.NVarChar, 256) { Value = targetServiceUri });
        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct);
        int total = 0;
        var details = new List<string>();
        while (await reader.ReadAsync(ct))
        {
            string svc = reader.GetString(0);
            string state = reader.GetString(1);
            int cnt = reader.GetInt32(2);
            total += cnt;
            details.Add($"{svc}:{state}={cnt}");
        }

        return (total, string.Join(", ", details));
    }

    private static Task WaitUntilAsync(
        Func<bool> condition,
        TimeSpan timeout,
        string description,
        CancellationToken ct,
        Func<Task<string>>? describeState = null) =>
        WaitUntilAsync(() => Task.FromResult(condition()), timeout, description, ct, describeState);

    private static async Task WaitUntilAsync(
        Func<Task<bool>> condition,
        TimeSpan timeout,
        string description,
        CancellationToken ct,
        Func<Task<string>>? describeState = null)
    {
        var sw = Stopwatch.StartNew();
        while (sw.Elapsed < timeout)
        {
            if (await condition())
            {
                return;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(50), ct);
        }

        string state = describeState is null ? string.Empty : $" State: {await describeState()}.";
        Assert.Fail($"Timed out after {timeout.TotalSeconds:F1}s waiting for: {description}.{state}");
    }

    private static IHost BuildOrderCommandClient(
        Uri grpcAddress,
        string applicationName,
        string endpointName,
        OrderCommandCapture capture)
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
            cfg.ReceiveEndpoint(endpointName, ep => ep.ConfigureConsumer<OrderCommandCaptureConsumer>());
        });
        return builder.Build();
    }

    private static IHost BuildSingleEventClient(
        Uri grpcAddress,
        string applicationName,
        string endpointName,
        EventFanOutCapture capture)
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
            cfg.ReceiveEndpoint(endpointName, ep => ep.ConfigureConsumer<SubAEventConsumer>());
        });
        return builder.Build();
    }

    private static IHost BuildEventFanOutClient(
        Uri grpcAddress,
        string applicationName,
        string subA,
        string subB,
        EventFanOutCapture capture)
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
            cfg.ReceiveEndpoint(subA, ep => ep.ConfigureConsumer<SubAEventConsumer>());
            cfg.ReceiveEndpoint(subB, ep => ep.ConfigureConsumer<SubBEventConsumer>());
        });
        return builder.Build();
    }

    private sealed class BridgeServerHost : IAsyncDisposable
    {
        private readonly WebApplication _app;

        private BridgeServerHost(WebApplication app, Uri grpcAddress)
        {
            _app = app;
            GrpcAddress = grpcAddress;
        }

        public Uri GrpcAddress { get; }

        public static async Task<BridgeServerHost> StartAsync(
            string sqlConnectionString,
            Action<SqlServerTransportOptions> configure,
            CancellationToken ct)
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.SetMinimumLevel(LogLevel.Warning);
            builder.WebHost.ConfigureKestrel(kestrel =>
            {
                kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http2);
            });

            builder.Services.AddServiceBrokerService(opt =>
            {
                opt.ConnectionString = sqlConnectionString;
                opt.ProvisioningMode = ProvisioningMode.AutoCreate;
                opt.ReceiveWaitTimeout = TimeSpan.FromSeconds(1);
                configure(opt);
            });

            WebApplication app = builder.Build();
            app.MapServiceBrokerGrpc();
            await app.StartAsync(ct).ConfigureAwait(false);

            IServer server = app.Services.GetRequiredService<IServer>();
            string address = server.Features.Get<IServerAddressesFeature>()!.Addresses.First();
            return new BridgeServerHost(app, new Uri(address));
        }

        public async ValueTask DisposeAsync()
        {
            await _app.StopAsync(CancellationToken.None).ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
        }
    }

    [MessageType(OrderCommandUrn)]
    private sealed record TSqlOrderCommand(string OrderNumber, decimal Amount);

    [MessageType(OrderEventUrn)]
    private sealed record TSqlOrderEvent(string OrderCode);

    [MessageType("urn:message:it-tsql:unicode-payload:v1")]
    private sealed record UnicodePayload(string Text);

    [MessageType("urn:message:it-tsql:fifo-seq:v1")]
    private sealed record FifoSequencePayload(int Sequence);

    [MessageType("urn:message:it-tsql:soak-item:v1")]
    private sealed record SoakItemPayload(int Index);

    private sealed record CapturedOrderCommand(
        Guid MessageId,
        Guid? CorrelationId,
        Guid? CausationId,
        Guid? ConversationId,
        DateTimeOffset SentAt,
        DateTimeOffset? ExpiresAt,
        string SourceService,
        string DestinationService,
        string MessageType,
        IReadOnlyList<string> MessageTypes,
        int SchemaVersion,
        IReadOnlyDictionary<string, string> Headers,
        TSqlOrderCommand Message);

    private sealed record CapturedOrderEvent(
        Guid MessageId,
        string OrderCode,
        IReadOnlyDictionary<string, string> Headers);

    private sealed class OrderCommandCapture
    {
        public ConcurrentQueue<CapturedOrderCommand> Deliveries { get; } = new();
    }

    private sealed class EventFanOutCapture
    {
        public ConcurrentQueue<CapturedOrderEvent> SubA { get; } = new();
        public ConcurrentQueue<CapturedOrderEvent> SubB { get; } = new();
    }

    private sealed class UnicodeCapture
    {
        public TaskCompletionSource<(string Text, IReadOnlyDictionary<string, string> Headers)> Received { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class FifoSequenceCapture
    {
        public ConcurrentQueue<int> Sequences { get; } = new();
    }

    private sealed class SoakCountCapture
    {
        private int _count;
        public int Count => Volatile.Read(ref _count);
        public void Increment() => Interlocked.Increment(ref _count);
    }

    private sealed class OrderCommandCaptureConsumer(OrderCommandCapture capture) : IConsumer<TSqlOrderCommand>
    {
        public Task ConsumeAsync(ConsumeContext<TSqlOrderCommand> context, CancellationToken cancellationToken = default)
        {
            capture.Deliveries.Enqueue(new CapturedOrderCommand(
                context.MessageId,
                context.CorrelationId,
                context.CausationId,
                context.ConversationId,
                context.SentAt,
                context.ExpiresAt,
                context.SourceService,
                context.DestinationService,
                context.MessageType,
                context.MessageTypes,
                context.SchemaVersion,
                context.Headers,
                context.Message));
            return Task.CompletedTask;
        }
    }

    private sealed class SubAEventConsumer(EventFanOutCapture capture) : IConsumer<TSqlOrderEvent>
    {
        public Task ConsumeAsync(ConsumeContext<TSqlOrderEvent> context, CancellationToken cancellationToken = default)
        {
            capture.SubA.Enqueue(new CapturedOrderEvent(context.MessageId, context.Message.OrderCode, context.Headers));
            return Task.CompletedTask;
        }
    }

    private sealed class SubBEventConsumer(EventFanOutCapture capture) : IConsumer<TSqlOrderEvent>
    {
        public Task ConsumeAsync(ConsumeContext<TSqlOrderEvent> context, CancellationToken cancellationToken = default)
        {
            capture.SubB.Enqueue(new CapturedOrderEvent(context.MessageId, context.Message.OrderCode, context.Headers));
            return Task.CompletedTask;
        }
    }

    private sealed class UnicodeCaptureConsumer(UnicodeCapture capture) : IConsumer<UnicodePayload>
    {
        public Task ConsumeAsync(ConsumeContext<UnicodePayload> context, CancellationToken cancellationToken = default)
        {
            capture.Received.TrySetResult((context.Message.Text, context.Headers));
            return Task.CompletedTask;
        }
    }

    private sealed class FifoSequenceConsumer(FifoSequenceCapture capture) : IConsumer<FifoSequencePayload>
    {
        public async Task ConsumeAsync(ConsumeContext<FifoSequencePayload> context, CancellationToken cancellationToken = default)
        {
            if (context.Message.Sequence % 2 == 0)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(10), cancellationToken);
            }

            capture.Sequences.Enqueue(context.Message.Sequence);
        }
    }

    private sealed class SoakCountConsumer(SoakCountCapture capture) : IConsumer<SoakItemPayload>
    {
        public Task ConsumeAsync(ConsumeContext<SoakItemPayload> context, CancellationToken cancellationToken = default)
        {
            capture.Increment();
            return Task.CompletedTask;
        }
    }
}
