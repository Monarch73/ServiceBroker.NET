using System.Text;
using Microsoft.Data.SqlClient;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;
using ServiceBroker.Net.Tests.Fixtures;

namespace ServiceBroker.Net.Tests.Integration;

/// <summary>
/// Phase 3 real SQL Server 2022 integration tests verifying transactional <c>BEGIN DIALOG</c>, <c>SEND</c>,
/// multicast <c>SEND</c>, <c>WAITFOR (RECEIVE)</c>, transaction rollback durability (<c>FR-032</c>, <c>NFR-001</c>),
/// and native system messages (<c>EndDialog</c>, <c>Error</c>, <c>DialogTimer</c>, <c>FR-012</c>).
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed class SqlServiceBrokerTransportIntegrationTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task TransactionalSendAndWaitforReceiveRoundTripsTypedRecordWithZeroClrNames()
    {
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);

        TopologyModel model = await ProvisionEndpointsAsync(testDb, "orders");
        SqlConnectionFactory factory = testDb.CreateConnectionFactory();
        var transport = new SqlServiceBrokerTransport();
        var registry = new MessageTypeRegistry();
        var serializer = new SystemTextJsonMessageSerializer();

        var commandMessage = new PlaceOrderCommand("ORD-2026-77", 199.95m, OrderState.Confirmed);
        Guid correlationId = Guid.CreateVersion7();
        Guid causationId = Guid.CreateVersion7();

        var sendContext = new SendContext<PlaceOrderCommand>(commandMessage)
        {
            CorrelationId = correlationId,
            CausationId = causationId,
            PartitionKey = "customer-77",
        };
        sendContext.Headers["x-source"] = "phase3-it";

        MessageEnvelope outgoing = serializer.CreateEnvelope(
            commandMessage,
            registry,
            sourceService: "checkout-api",
            destinationService: model.Endpoints[0].ServiceUri,
            context: sendContext);
        ReadOnlyMemory<byte> outgoingBytes = serializer.SerializeEnvelope(outgoing);

        // 1. Send inside SQL transaction
        Guid dialogHandle;
        await using (SqlConnection sendConn = await factory.CreateOpenConnectionAsync(TestContext.CancellationToken))
        await using (var sendTx = (SqlTransaction)await sendConn.BeginTransactionAsync(TestContext.CancellationToken))
        {
            SqlBrokerTransactionContext sendCtx = SqlBrokerTransactionContext.Wrap(sendConn, sendTx);
            dialogHandle = await transport.BeginDialogAsync(
                sendCtx,
                model.BusInitiatorServiceUri,
                model.Endpoints[0].ServiceUri,
                model.MessagingContractUri,
                cancellationToken: TestContext.CancellationToken);

            await transport.SendAsync(
                sendCtx,
                dialogHandle,
                model.EnvelopeMessageTypeUri,
                outgoingBytes,
                TestContext.CancellationToken);

            await sendTx.CommitAsync(TestContext.CancellationToken);
        }

        // 2. Receive inside SQL transaction, verify rollback keeps message durably in queue (FR-032 / NFR-001)
        await using (SqlConnection recvConn = await factory.CreateOpenConnectionAsync(TestContext.CancellationToken))
        {
            await using (var rolledBackTx = (SqlTransaction)await recvConn.BeginTransactionAsync(TestContext.CancellationToken))
            {
                IReadOnlyList<ReceivedBrokerMessage> firstAttempt = await transport.ReceiveBatchAsync(
                    SqlBrokerTransactionContext.Wrap(recvConn, rolledBackTx),
                    model.SchemaName,
                    model.Endpoints[0].QueueName,
                    batchSize: 1,
                    waitTimeoutMs: 5_000,
                    TestContext.CancellationToken);

                Assert.AreEqual(1, firstAttempt.Count);
                await rolledBackTx.RollbackAsync(TestContext.CancellationToken);
            }

            // 3. Receive again, verify exact payload & headers, and commit
            await using (var commitTx = (SqlTransaction)await recvConn.BeginTransactionAsync(TestContext.CancellationToken))
            {
                IReadOnlyList<ReceivedBrokerMessage> batch = await transport.ReceiveBatchAsync(
                    SqlBrokerTransactionContext.Wrap(recvConn, commitTx),
                    model.SchemaName,
                    model.Endpoints[0].QueueName,
                    batchSize: 1,
                    waitTimeoutMs: 5_000,
                    TestContext.CancellationToken);

                Assert.AreEqual(1, batch.Count);
                ReceivedBrokerMessage raw = batch[0];
                Assert.AreEqual(model.EnvelopeMessageTypeUri, raw.MessageTypeName);
                Assert.AreEqual(model.Endpoints[0].ServiceUri, raw.ServiceName);

                string wireJson = Encoding.UTF8.GetString(raw.MessageBody.Span);
                Assert.IsFalse(wireJson.Contains("Version=", StringComparison.OrdinalIgnoreCase), "Wire body MUST NOT contain AssemblyQualifiedName.");

                MessageEnvelope receivedEnvelope = serializer.DeserializeEnvelope(raw.MessageBody);
                Assert.AreEqual(outgoing.MessageId, receivedEnvelope.MessageId);
                Assert.AreEqual(correlationId, receivedEnvelope.CorrelationId);
                Assert.AreEqual(causationId, receivedEnvelope.CausationId);
                Assert.AreEqual("phase3-it", receivedEnvelope.Headers["x-source"]);
                Assert.AreEqual("customer-77", receivedEnvelope.Headers[ServiceBrokerHeaders.PartitionKey]);

                var deserialized = (PlaceOrderCommand)serializer.DeserializePayload(receivedEnvelope.Payload, typeof(PlaceOrderCommand));
                Assert.AreEqual(commandMessage, deserialized);

                await commitTx.CommitAsync(TestContext.CancellationToken);
            }

            // 4. Empty queue WAITFOR timeout returns 0 rows cleanly (FR-011)
            await using (var emptyTx = (SqlTransaction)await recvConn.BeginTransactionAsync(TestContext.CancellationToken))
            {
                IReadOnlyList<ReceivedBrokerMessage> emptyBatch = await transport.ReceiveBatchAsync(
                    SqlBrokerTransactionContext.Wrap(recvConn, emptyTx),
                    model.SchemaName,
                    model.Endpoints[0].QueueName,
                    batchSize: 1,
                    waitTimeoutMs: 250,
                    TestContext.CancellationToken);

                Assert.AreEqual(0, emptyBatch.Count);
                await emptyTx.CommitAsync(TestContext.CancellationToken);
            }
        }
    }

    [TestMethod]
    public async Task SystemMessagesEndDialogErrorAndDialogTimerAreHandledWithoutLeakedEndpoints()
    {
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);

        TopologyModel model = await ProvisionEndpointsAsync(testDb, "orders");
        SqlConnectionFactory factory = testDb.CreateConnectionFactory();
        var transport = new SqlServiceBrokerTransport();
        var handler = new ServiceBrokerSystemMessageHandler(transport);

        // A. Clean two-way EndDialog handshake (FR-012, ADR-003)
        await using (SqlConnection conn = await factory.CreateOpenConnectionAsync(TestContext.CancellationToken))
        {
            await using (var tx = (SqlTransaction)await conn.BeginTransactionAsync(TestContext.CancellationToken))
            {
                SqlBrokerTransactionContext txCtx = SqlBrokerTransactionContext.Wrap(conn, tx);
                Guid h = await transport.BeginDialogAsync(
                    txCtx,
                    model.BusInitiatorServiceUri,
                    model.Endpoints[0].ServiceUri,
                    model.MessagingContractUri,
                    cancellationToken: TestContext.CancellationToken);

                await transport.SendAsync(txCtx, h, model.ControlMessageTypeUri, "{\"op\":\"ping\"}"u8.ToArray(), TestContext.CancellationToken);
                await transport.EndConversationAsync(txCtx, h, cancellationToken: TestContext.CancellationToken);
                await tx.CommitAsync(TestContext.CancellationToken);
            }

            bool endDialogHandled = false;
            await using (var tx = (SqlTransaction)await conn.BeginTransactionAsync(TestContext.CancellationToken))
            {
                SqlBrokerTransactionContext txCtx = SqlBrokerTransactionContext.Wrap(conn, tx);
                IReadOnlyList<ReceivedBrokerMessage> msgs = await transport.ReceiveBatchAsync(
                    txCtx, model.SchemaName, model.Endpoints[0].QueueName, batchSize: 10, waitTimeoutMs: 5_000, TestContext.CancellationToken);

                Assert.AreEqual(2, msgs.Count);
                Assert.IsFalse(await handler.TryHandleAsync(txCtx, msgs[0], cancellationToken: TestContext.CancellationToken));
                Assert.IsTrue(await handler.TryHandleAsync(
                    txCtx,
                    msgs[1],
                    onEndDialog: (_, _) => { endDialogHandled = true; return Task.CompletedTask; },
                    cancellationToken: TestContext.CancellationToken));

                await tx.CommitAsync(TestContext.CancellationToken);
            }

            Assert.IsTrue(endDialogHandled, "Expected EndDialog system message to be handled and closed cleanly.");

            // Verify zero open DI/CO endpoints remain in sys.conversation_endpoints
            await using var openCheckCmd = new SqlCommand(
                "SELECT COUNT(*) FROM sys.conversation_endpoints WHERE state IN ('SO', 'CO', 'DI', 'DO');",
                conn);
            int openCount = Convert.ToInt32(await openCheckCmd.ExecuteScalarAsync(TestContext.CancellationToken), System.Globalization.CultureInfo.InvariantCulture);
            Assert.AreEqual(0, openCount, "Expected zero leaked non-CD conversation endpoints after clean two-way EndDialog handshake.");

            // B. Error system message XML parsing & closure (FR-012)
            await using (var tx = (SqlTransaction)await conn.BeginTransactionAsync(TestContext.CancellationToken))
            {
                SqlBrokerTransactionContext txCtx = SqlBrokerTransactionContext.Wrap(conn, tx);
                Guid errHandle = await transport.BeginDialogAsync(
                    txCtx,
                    model.BusInitiatorServiceUri,
                    model.Endpoints[0].ServiceUri,
                    model.MessagingContractUri,
                    cancellationToken: TestContext.CancellationToken);

                await transport.SendAsync(txCtx, errHandle, model.ControlMessageTypeUri, "{\"op\":\"before-error\"}"u8.ToArray(), TestContext.CancellationToken);
                await transport.EndConversationAsync(
                    txCtx,
                    errHandle,
                    errorCode: 5001,
                    errorDescription: "Simulated protocol fault",
                    cancellationToken: TestContext.CancellationToken);
                await tx.CommitAsync(TestContext.CancellationToken);
            }

            ServiceBrokerErrorInfo? capturedError = null;
            await using (var tx = (SqlTransaction)await conn.BeginTransactionAsync(TestContext.CancellationToken))
            {
                SqlBrokerTransactionContext txCtx = SqlBrokerTransactionContext.Wrap(conn, tx);
                IReadOnlyList<ReceivedBrokerMessage> msgs = await transport.ReceiveBatchAsync(
                    txCtx, model.SchemaName, model.Endpoints[0].QueueName, batchSize: 10, waitTimeoutMs: 5_000, TestContext.CancellationToken);

                Assert.IsTrue(msgs.Any(static m => m.MessageTypeName == ServiceBrokerSystemMessageTypes.Error));
                foreach (ReceivedBrokerMessage msg in msgs)
                {
                    await handler.TryHandleAsync(
                        txCtx,
                        msg,
                        onDialogError: (_, err, _) => { capturedError = err; return Task.CompletedTask; },
                        cancellationToken: TestContext.CancellationToken);
                }

                await tx.CommitAsync(TestContext.CancellationToken);
            }

            Assert.IsNotNull(capturedError);
            Assert.AreEqual(5001, capturedError.Code);
            Assert.AreEqual("Simulated protocol fault", capturedError.Description);

            // C. Native BEGIN CONVERSATION TIMER -> DialogTimer wakeup (FR-012 / FR-037 primitive)
            Guid timerHandle;
            await using (var tx = (SqlTransaction)await conn.BeginTransactionAsync(TestContext.CancellationToken))
            {
                SqlBrokerTransactionContext txCtx = SqlBrokerTransactionContext.Wrap(conn, tx);
                timerHandle = await transport.BeginDialogAsync(
                    txCtx,
                    model.RetryServiceUri,
                    model.RetryServiceUri,
                    model.RetryContractUri,
                    brokerInstanceSpecifier: "CURRENT DATABASE",
                    cancellationToken: TestContext.CancellationToken);

                await transport.BeginConversationTimerAsync(txCtx, timerHandle, timeoutSeconds: 1, TestContext.CancellationToken);
                await tx.CommitAsync(TestContext.CancellationToken);
            }

            Guid? firedTimerHandle = null;
            await using (var tx = (SqlTransaction)await conn.BeginTransactionAsync(TestContext.CancellationToken))
            {
                SqlBrokerTransactionContext txCtx = SqlBrokerTransactionContext.Wrap(conn, tx);
                IReadOnlyList<ReceivedBrokerMessage> timerMsgs = await transport.ReceiveBatchAsync(
                    txCtx, model.SchemaName, model.RetryQueueName, batchSize: 1, waitTimeoutMs: 10_000, TestContext.CancellationToken);

                Assert.AreEqual(1, timerMsgs.Count);
                Assert.AreEqual(ServiceBrokerSystemMessageTypes.DialogTimer, timerMsgs[0].MessageTypeName);

                bool handled = await handler.TryHandleAsync(
                    txCtx,
                    timerMsgs[0],
                    onDialogTimer: (h, _) => { firedTimerHandle = h; return Task.CompletedTask; },
                    cancellationToken: TestContext.CancellationToken);

                Assert.IsTrue(handled);
                await transport.EndConversationAsync(txCtx, timerHandle, cancellationToken: TestContext.CancellationToken);
                await tx.CommitAsync(TestContext.CancellationToken);
            }

            Assert.AreEqual(timerHandle, firedTimerHandle);
        }
    }

    [TestMethod]
    public async Task SendMulticastDeliversPayloadAtomicallyToMultipleEndpointQueues()
    {
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(TestContext.CancellationToken);

        TopologyModel model = await ProvisionEndpointsAsync(testDb, "billing", "shipping");
        SqlConnectionFactory factory = testDb.CreateConnectionFactory();
        var transport = new SqlServiceBrokerTransport();
        byte[] payload = "{\"event\":\"order-placed\"}"u8.ToArray();

        await using SqlConnection conn = await factory.CreateOpenConnectionAsync(TestContext.CancellationToken);
        await using (var tx = (SqlTransaction)await conn.BeginTransactionAsync(TestContext.CancellationToken))
        {
            SqlBrokerTransactionContext txCtx = SqlBrokerTransactionContext.Wrap(conn, tx);
            Guid h1 = await transport.BeginDialogAsync(
                txCtx, model.BusInitiatorServiceUri, model.Endpoints[0].ServiceUri, model.MessagingContractUri, cancellationToken: TestContext.CancellationToken);
            Guid h2 = await transport.BeginDialogAsync(
                txCtx, model.BusInitiatorServiceUri, model.Endpoints[1].ServiceUri, model.MessagingContractUri, cancellationToken: TestContext.CancellationToken);

            await transport.SendMulticastAsync(txCtx, [h1, h2], model.EnvelopeMessageTypeUri, payload, TestContext.CancellationToken);
            await tx.CommitAsync(TestContext.CancellationToken);
        }

        foreach (EndpointTopologyModel endpoint in model.Endpoints)
        {
            await using var rxTx = (SqlTransaction)await conn.BeginTransactionAsync(TestContext.CancellationToken);
            IReadOnlyList<ReceivedBrokerMessage> received = await transport.ReceiveBatchAsync(
                SqlBrokerTransactionContext.Wrap(conn, rxTx), model.SchemaName, endpoint.QueueName, batchSize: 1, waitTimeoutMs: 5_000, TestContext.CancellationToken);

            Assert.AreEqual(1, received.Count);
            Assert.AreEqual("{\"event\":\"order-placed\"}", Encoding.UTF8.GetString(received[0].MessageBody.Span));
            await rxTx.CommitAsync(TestContext.CancellationToken);
        }
    }

    private static async Task<TopologyModel> ProvisionEndpointsAsync(IsolatedTestDatabase testDb, params string[] endpoints)
    {
        var options = new TopologyOptions { ProvisioningMode = ProvisioningMode.AutoCreate };
        foreach (string endpoint in endpoints)
        {
            options.Endpoints.Add(new EndpointTopologyDefinition(endpoint));
        }

        TopologyModel model = TopologyModel.Build(options);
        var provisioner = new TopologyProvisioner(testDb.CreateConnectionFactory());
        await provisioner.ProvisionAsync(model, options);
        return model;
    }

    private enum OrderState
    {
        Pending,
        Confirmed,
    }

    [MessageType("urn:message:orders:place-order:v1")]
    private sealed record PlaceOrderCommand(string OrderId, decimal TotalAmount, OrderState State);
}
