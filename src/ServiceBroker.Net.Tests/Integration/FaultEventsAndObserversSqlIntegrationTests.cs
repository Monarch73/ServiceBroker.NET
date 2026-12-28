extern alias ClientAsm;

using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using Grpc.Core;
using Grpc.Net.Client;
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
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Security;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Health;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;
using ServiceBroker.Net.Tests.Fixtures;
using ClientProto = ClientAsm::ServiceBroker.Net.Protocol.V1;

namespace ServiceBroker.Net.Tests.Integration;

/// <summary>
/// Feature #09 Wave 5 real SQL Server Testcontainers integration tests verifying atomic DLQ + <c>Fault&lt;T&gt;</c>
/// commit and rollback, <c>IncludeStackTraceInDeadLetters</c> secret scrubbing, <c>Fault&lt;Fault&lt;T&gt;&gt;</c>
/// suppression, gRPC API-key ACL enforcement (<c>ImplicitFaultPublishForConsumers</c>), and all five lifecycle
/// observers over real gRPC (HTTP/2) and SQL Server Service Broker.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed class FaultEventsAndObserversSqlIntegrationTests
{
    private const string OrdersEndpoint = "orders";
    private const string TypedFaultsEndpoint = "typed-faults";
    private const string CatchAllFaultsEndpoint = "catchall-faults";
    private const string FaultAlertsEndpoint = "fault-alerts";
    private const string FaultSubscriberEndpoint = "fault-sub";
    private const string ObserverOrdersEndpoint = "obs-orders";
    private const string ObserverNotifyEndpoint = "obs-notify";
    private const string ObserverFaultsEndpoint = "obs-faults";

    private const string SubmitOrderUrn = "urn:message:f09:submit-order:v1";
    private const string OrderNotificationUrn = "urn:message:f09:order-notification:v1";

    private const string AdminApiKey = "sb-f09-admin-key-111111111111";
    private const string ConsumeOnlyApiKey = "sb-f09-consume-only-2222222222";
    private const string ConsumeAndPublishApiKey = "sb-f09-consume-pub-33333333333";

    private static readonly string SubmitOrderFaultUrn = DefaultMessageTypeNameFormatter.FormatFaultUrn(SubmitOrderUrn);
    private static readonly string[] ExpectedBusLifecycle = ["pre-start", "post-start", "pre-stop", "post-stop"];
    private static readonly string[] ExpectedPrePostSequence = ["pre", "post"];
    private static readonly string[] ExpectedPreFaultSequence = ["pre", "fault"];
    private static readonly string[] ExpectedRetryConsumeSequence = ["pre", "fault", "pre", "post"];
    private static readonly string[] ExpectedFailConsumeSequence = ["pre", "fault", "pre", "fault"];

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task Tier1AndTier2Exhaustion_WritesAtomicDlqAndDeliversTypedFaultAndCatchAllFault()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using FaultSqlTestServerHost server = await FaultSqlTestServerHost.StartAsync(
            testDb.ConnectionString,
            static _ => { },
            configureSecurity: null,
            configureServices: null,
            ct);

        var state = new TierExhaustionState();
        HostApplicationBuilder clientBuilder = CreateBaseClientBuilder(
            server.GrpcAddress,
            "f09-orders-worker",
            cfg =>
            {
                cfg.ReceiveEndpoint(OrdersEndpoint, ep =>
                {
                    ep.PublishFaults = true;
                    ep.UseImmediateRetry(r => r.Immediate(1));
                    ep.UseDelayedRedelivery(r => r.Intervals(TimeSpan.FromSeconds(1)));
                    ep.ConfigureConsumer<ExhaustingOrderConsumer>();
                });
                cfg.ReceiveEndpoint(TypedFaultsEndpoint, ep =>
                    ep.ConfigureConsumer<TypedOrderFaultCaptureConsumer>());
                cfg.ReceiveEndpoint(CatchAllFaultsEndpoint, ep =>
                    ep.ConfigureConsumer<CatchAllFaultCaptureConsumer>());
            });
        clientBuilder.Services.AddSingleton(state);
        clientBuilder.Services.AddSingleton<IFaultCaptureStore>(state);

        using IHost clientHost = clientBuilder.Build();
        await clientHost.StartAsync(ct);
        try
        {
            using var activityListener = new ActivityListener
            {
                ShouldListenTo = static source => source.Name == ServiceBrokerDiagnostics.ActivitySourceName,
                Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            };
            ActivitySource.AddActivityListener(activityListener);

            using var rootSource = new ActivitySource("ServiceBroker.Net.Tests.F09");
            using var rootListener = new ActivityListener
            {
                ShouldListenTo = static source => source.Name == "ServiceBroker.Net.Tests.F09",
                Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            };
            ActivitySource.AddActivityListener(rootListener);

            Guid originalMessageId = Guid.CreateVersion7();
            Guid correlationId = Guid.CreateVersion7();
            Guid conversationId = Guid.CreateVersion7();
            var sentOrder = new SubmitOrder("ORD-F09-01", 149.95m);
            DateTimeOffset sentBefore = DateTimeOffset.UtcNow;

            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            ISendEndpoint ordersEndpoint = await bus.GetSendEndpointAsync(OrdersEndpoint, ct);
            string expectedTraceId;
            using (Activity? activity = rootSource.StartActivity("f09-send-order", ActivityKind.Producer))
            {
                Assert.IsNotNull(activity);
                expectedTraceId = activity.TraceId.ToHexString();
                await ordersEndpoint.SendAsync(
                    sentOrder,
                    ctx =>
                    {
                        ctx.MessageId = originalMessageId;
                        ctx.CorrelationId = correlationId;
                        ctx.ConversationId = conversationId;
                        ctx.PartitionKey = "tenant-f09";
                    },
                    ct);
            }

            ConsumeContext<Fault<SubmitOrder>> typed = await state.TypedFault.Task.WaitAsync(TimeSpan.FromSeconds(25), ct);
            ConsumeContext<Fault> catchAll = await state.CatchAllFault.Task.WaitAsync(TimeSpan.FromSeconds(25), ct);

            ITopologyModel model = server.TopologyModel;
            EndpointTopologyModel ordersTopology = FindEndpoint(model, OrdersEndpoint);
            await WaitUntilAsync(
                async () => await CountDlqRowsAsync(testDb.ConnectionString, model.SchemaName, ordersTopology.DeadLetterQueueName, model.DlqMessageTypeUri, ct) == 1,
                TimeSpan.FromSeconds(10),
                "Exactly 1 DLQ entry written for exhausted order message",
                ct);

            List<byte[]> dlqRows = await ReadDlqBodiesAsync(
                testDb.ConnectionString,
                model.SchemaName,
                ordersTopology.DeadLetterQueueName,
                model.DlqMessageTypeUri,
                ct);

            Assert.AreEqual(4, state.Attempts, "Expected 2 immediate attempts per delivery across initial + 1 delayed redelivery.");
            Assert.HasCount(1, dlqRows);

            DeadLetterEnvelope dlq = DeadLetterRouter.DeserializeDeadLetterEnvelope(dlqRows[0]);
            Assert.AreEqual(DeadLetterReason.RetryExhausted, dlq.Reason);
            Assert.AreEqual(OrdersEndpoint, dlq.OriginalEndpoint);
            Assert.AreEqual(originalMessageId, dlq.OriginalEnvelope?.MessageId);
            Assert.IsNull(dlq.Fault.StackTrace);

            Fault<SubmitOrder> fault = typed.Message;
            Assert.AreNotEqual(Guid.Empty, fault.FaultId);
            Assert.AreEqual(originalMessageId, fault.FaultedMessageId);
            Assert.IsTrue(fault.Timestamp >= sentBefore && fault.Timestamp <= DateTimeOffset.UtcNow.AddSeconds(5));
            CollectionAssert.Contains(fault.FaultedMessageTypes.ToArray(), SubmitOrderUrn);
            Assert.AreEqual(Environment.MachineName, fault.Host.MachineName);
            Assert.AreEqual("f09-orders-worker", fault.Host.ApplicationName);
            Assert.IsFalse(string.IsNullOrWhiteSpace(fault.Host.ClientInstanceId));
            Assert.AreEqual(OrdersEndpoint, fault.Host.EndpointName);
            Assert.AreEqual(sentOrder, fault.Message);
            Assert.HasCount(1, fault.Exceptions);
            Assert.AreEqual(typeof(InvalidOperationException).FullName, fault.Exceptions[0].ExceptionType);
            Assert.IsTrue(fault.Exceptions[0].Message.Contains("ORD-F09-01", StringComparison.Ordinal));
            Assert.IsNull(fault.Exceptions[0].StackTrace);

            Assert.AreEqual(correlationId, typed.CorrelationId);
            Assert.AreEqual(originalMessageId, typed.CausationId);
            Assert.AreEqual(conversationId, typed.ConversationId);
            Assert.AreEqual("tenant-f09", typed.Headers[ServiceBrokerHeaders.PartitionKey]);
            Assert.AreEqual(originalMessageId.ToString("D"), typed.Headers[ServiceBrokerHeaders.OriginalMessageId]);
            Assert.AreEqual(OrdersEndpoint, typed.Headers[ServiceBrokerHeaders.OriginalEndpoint]);
            Assert.AreEqual(ServiceBrokerHeaders.MessageKinds.Fault, typed.Headers[ServiceBrokerHeaders.MessageKind]);
            Assert.IsTrue(typed.Headers.TryGetValue(ServiceBrokerHeaders.TraceParent, out string? traceParent));
            Assert.IsFalse(string.IsNullOrWhiteSpace(traceParent));
            Assert.IsTrue(traceParent.Contains(expectedTraceId, StringComparison.OrdinalIgnoreCase), $"Expected traceparent '{traceParent}' to carry trace ID '{expectedTraceId}'.");

            Assert.AreEqual(fault.FaultId, catchAll.Message.FaultId);
            Assert.AreEqual(originalMessageId, catchAll.Message.FaultedMessageId);
            Assert.AreEqual(OrdersEndpoint, catchAll.Message.Host.EndpointName);
            Assert.HasCount(1, catchAll.Message.Exceptions);
            Assert.IsNull(catchAll.Message.Exceptions[0].StackTrace);
            Assert.AreEqual(ServiceBrokerHeaders.MessageKinds.Fault, catchAll.Headers[ServiceBrokerHeaders.MessageKind]);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task IncludeStackTraceInDeadLetters_PopulatesStackTraceAndScrubsSecretsOverRealSql()
    {
        const string sqlSecret = "SuperSecretDbPass!98765";
        const string bearerSecret = "eyJhbGciOiJIUzI1NiJ9.supersecrettokenpayload.fakesig";

        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using FaultSqlTestServerHost server = await FaultSqlTestServerHost.StartAsync(
            testDb.ConnectionString,
            static _ => { },
            configureSecurity: null,
            configureServices: null,
            ct);

        var capture = new SingleFaultCaptureStore();
        HostApplicationBuilder clientBuilder = CreateBaseClientBuilder(
            server.GrpcAddress,
            "f09-secret-scrub-client",
            cfg =>
            {
                cfg.UseBrokerService(opt =>
                {
                    opt.IncludeStackTraceInDeadLetters = true;
                    opt.PublishFaults = true;
                });
                cfg.ReceiveEndpoint(OrdersEndpoint, ep =>
                {
                    ep.UseImmediateRetry(r => r.None());
                    ep.UseDelayedRedelivery(r => r.None());
                    ep.ConfigureConsumer<SecretThrowingOrderConsumer>();
                });
                cfg.ReceiveEndpoint(TypedFaultsEndpoint, ep =>
                    ep.ConfigureConsumer<TypedOrderFaultCaptureConsumer>());
            });
        clientBuilder.Services.AddSingleton<IFaultCaptureStore>(capture);
        clientBuilder.Services.AddSingleton(new SecretFailurePayload(sqlSecret, bearerSecret));

        using IHost clientHost = clientBuilder.Build();
        await clientHost.StartAsync(ct);
        try
        {
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            ISendEndpoint orders = await bus.GetSendEndpointAsync(OrdersEndpoint, ct);
            await orders.SendAsync(new SubmitOrder("ORD-SECRET-1", 10m), ct);

            ConsumeContext<Fault<SubmitOrder>> faultCtx = await capture.TypedFault.Task.WaitAsync(TimeSpan.FromSeconds(15), ct);
            FaultExceptionInfo exInfo = faultCtx.Message.Exceptions.Single();

            Assert.AreEqual(typeof(SecretStackTraceException).FullName, exInfo.ExceptionType);
            Assert.IsFalse(string.IsNullOrWhiteSpace(exInfo.StackTrace), "StackTrace must be populated when IncludeStackTraceInDeadLetters is true.");
            Assert.IsTrue(exInfo.Message.Contains(SensitiveDataRedactor.RedactedPlaceholder, StringComparison.Ordinal));
            Assert.IsTrue(exInfo.StackTrace.Contains(SensitiveDataRedactor.RedactedPlaceholder, StringComparison.Ordinal));
            Assert.IsTrue(exInfo.StackTrace.Contains("SecretThrowingOrderConsumer", StringComparison.Ordinal));
            Assert.IsFalse(exInfo.Message.Contains(sqlSecret, StringComparison.Ordinal));
            Assert.IsFalse(exInfo.Message.Contains(bearerSecret, StringComparison.Ordinal));
            Assert.IsFalse(exInfo.StackTrace.Contains(sqlSecret, StringComparison.Ordinal));
            Assert.IsFalse(exInfo.StackTrace.Contains(bearerSecret, StringComparison.Ordinal));

            ITopologyModel model = server.TopologyModel;
            EndpointTopologyModel ordersTopology = FindEndpoint(model, OrdersEndpoint);
            await WaitUntilAsync(
                async () => await CountDlqRowsAsync(testDb.ConnectionString, model.SchemaName, ordersTopology.DeadLetterQueueName, model.DlqMessageTypeUri, ct) == 1,
                TimeSpan.FromSeconds(10),
                "DLQ row with scrubbed stack trace",
                ct);

            List<byte[]> dlqRows = await ReadDlqBodiesAsync(
                testDb.ConnectionString,
                model.SchemaName,
                ordersTopology.DeadLetterQueueName,
                model.DlqMessageTypeUri,
                ct);
            DeadLetterEnvelope dlq = DeadLetterRouter.DeserializeDeadLetterEnvelope(dlqRows[0]);
            Assert.IsFalse(string.IsNullOrWhiteSpace(dlq.Fault.StackTrace));
            Assert.IsFalse(dlq.Fault.Message.Contains(sqlSecret, StringComparison.Ordinal));
            Assert.IsFalse(dlq.Fault.Message.Contains(bearerSecret, StringComparison.Ordinal));
            Assert.IsFalse(dlq.Fault.StackTrace.Contains(sqlSecret, StringComparison.Ordinal));
            Assert.IsFalse(dlq.Fault.StackTrace.Contains(bearerSecret, StringComparison.Ordinal));
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task FaultOfFaultSuppression_DeadLettersDirectlyWithoutSecondaryFaultEvents()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using FaultSqlTestServerHost server = await FaultSqlTestServerHost.StartAsync(
            testDb.ConnectionString,
            static _ => { },
            configureSecurity: null,
            configureServices: null,
            ct);

        var catchAllEvents = new ConcurrentQueue<Fault>();
        var alertFailed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        HostApplicationBuilder clientBuilder = CreateBaseClientBuilder(
            server.GrpcAddress,
            "f09-no-fault-loop-client",
            cfg =>
            {
                cfg.ReceiveEndpoint(OrdersEndpoint, ep =>
                {
                    ep.PublishFaults = true;
                    ep.UseImmediateRetry(r => r.None());
                    ep.UseDelayedRedelivery(r => r.None());
                    ep.ConfigureConsumer<AlwaysFailOrderConsumer>();
                });
                cfg.ReceiveEndpoint(FaultAlertsEndpoint, ep =>
                {
                    ep.PublishFaults = true;
                    ep.UseImmediateRetry(r => r.None());
                    ep.UseDelayedRedelivery(r => r.None());
                    ep.ConfigureConsumer<AlwaysFailOrderFaultConsumer>();
                });
                cfg.ReceiveEndpoint(CatchAllFaultsEndpoint, ep =>
                {
                    ep.PublishFaults = false;
                    ep.ConfigureConsumer<RecordingCatchAllFaultConsumer>();
                });
            });
        clientBuilder.Services.AddSingleton(catchAllEvents);
        clientBuilder.Services.AddSingleton(alertFailed);

        using IHost clientHost = clientBuilder.Build();
        await clientHost.StartAsync(ct);
        try
        {
            Guid originalMessageId = Guid.CreateVersion7();
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            ISendEndpoint orders = await bus.GetSendEndpointAsync(OrdersEndpoint, ct);
            await orders.SendAsync(new SubmitOrder("ORD-LOOP-CHECK", 25m), ctx => ctx.MessageId = originalMessageId, ct);

            await alertFailed.Task.WaitAsync(TimeSpan.FromSeconds(15), ct);

            ITopologyModel model = server.TopologyModel;
            EndpointTopologyModel ordersTopology = FindEndpoint(model, OrdersEndpoint);
            EndpointTopologyModel alertsTopology = FindEndpoint(model, FaultAlertsEndpoint);
            EndpointTopologyModel catchAllTopology = FindEndpoint(model, CatchAllFaultsEndpoint);

            await WaitUntilAsync(
                async () =>
                    await CountDlqRowsAsync(testDb.ConnectionString, model.SchemaName, ordersTopology.DeadLetterQueueName, model.DlqMessageTypeUri, ct) == 1
                    && await CountDlqRowsAsync(testDb.ConnectionString, model.SchemaName, alertsTopology.DeadLetterQueueName, model.DlqMessageTypeUri, ct) == 1,
                TimeSpan.FromSeconds(10),
                "Both orders and fault-alerts DLQ entries committed",
                ct);

            await WaitUntilAsync(
                () => Task.FromResult(!catchAllEvents.IsEmpty),
                TimeSpan.FromSeconds(10),
                "Primary catch-all Fault received",
                ct);

            // Allow a brief grace window to verify no secondary fault event is published.
            await Task.Delay(TimeSpan.FromMilliseconds(500), ct);

            Assert.AreEqual(1, catchAllEvents.Count, "Expected exactly 1 Fault event (no Fault<Fault<T>> secondary emission).");
            Assert.IsTrue(catchAllEvents.TryPeek(out Fault? onlyFault));
            Assert.AreEqual(originalMessageId, onlyFault.FaultedMessageId);

            Assert.AreEqual(0L, await CountQueueRowsAsync(testDb.ConnectionString, model.SchemaName, alertsTopology.QueueName, ct));
            Assert.AreEqual(0L, await CountQueueRowsAsync(testDb.ConnectionString, model.SchemaName, catchAllTopology.QueueName, ct));

            List<byte[]> alertDlqRows = await ReadDlqBodiesAsync(
                testDb.ConnectionString,
                model.SchemaName,
                alertsTopology.DeadLetterQueueName,
                model.DlqMessageTypeUri,
                ct);
            DeadLetterEnvelope alertDlq = DeadLetterRouter.DeserializeDeadLetterEnvelope(alertDlqRows[0]);
            Assert.AreEqual(SubmitOrderFaultUrn, alertDlq.OriginalEnvelope?.MessageType);
            Assert.AreEqual(ServiceBrokerHeaders.MessageKinds.Fault, alertDlq.OriginalEnvelope?.Headers[ServiceBrokerHeaders.MessageKind]);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task TransactionalRollbackAtomicity_FailureDuringFaultPublishRollsBackDlqAndFaultEvent()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        var failureGate = new FaultPublishFailureGate();
        await using FaultSqlTestServerHost server = await FaultSqlTestServerHost.StartAsync(
            testDb.ConnectionString,
            static _ => { },
            configureSecurity: null,
            configureServices: services =>
            {
                services.AddSingleton(failureGate);
                services.AddSingleton<IBrokerMessageDispatcher>(sp =>
                    new FailingFaultPublishDispatcher(sp.GetRequiredService<BrokerEngine>(), failureGate));
            },
            ct);

        var rollbackState = new RollbackConsumerState();
        var capture = new SingleFaultCaptureStore();
        HostApplicationBuilder clientBuilder = CreateBaseClientBuilder(
            server.GrpcAddress,
            "f09-tx-rollback-client",
            cfg =>
            {
                cfg.ReceiveEndpoint(OrdersEndpoint, ep =>
                {
                    ep.PublishFaults = true;
                    ep.PoisonRollbackThreshold = 4;
                    ep.UseImmediateRetry(r => r.None());
                    ep.UseDelayedRedelivery(r => r.None());
                    ep.ConfigureConsumer<RollbackProbeOrderConsumer>();
                });
                cfg.ReceiveEndpoint(TypedFaultsEndpoint, ep =>
                    ep.ConfigureConsumer<TypedOrderFaultCaptureConsumer>());
                cfg.ReceiveEndpoint(CatchAllFaultsEndpoint, ep =>
                    ep.ConfigureConsumer<CatchAllFaultCaptureConsumer>());
            });
        clientBuilder.Services.AddSingleton(rollbackState);
        clientBuilder.Services.AddSingleton<IFaultCaptureStore>(capture);

        using IHost clientHost = clientBuilder.Build();
        await clientHost.StartAsync(ct);
        try
        {
            Guid originalMessageId = Guid.CreateVersion7();
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            ISendEndpoint orders = await bus.GetSendEndpointAsync(OrdersEndpoint, ct);
            await orders.SendAsync(new SubmitOrder("ORD-ROLLBACK-1", 55m), ctx => ctx.MessageId = originalMessageId, ct);

            // Attempt 1 throws inside ProcessDeadLetterAsync AFTER both DLQ SEND and Fault SEND executed on the SQL tx.
            // Wait until the exact same message is re-delivered to Attempt 2 (proving Attempt 1 rolled back cleanly).
            await rollbackState.SecondAttemptEntered.Task.WaitAsync(TimeSpan.FromSeconds(15), ct);

            ITopologyModel model = server.TopologyModel;
            EndpointTopologyModel ordersTopology = FindEndpoint(model, OrdersEndpoint);
            EndpointTopologyModel typedFaultsTopology = FindEndpoint(model, TypedFaultsEndpoint);
            EndpointTopologyModel catchAllTopology = FindEndpoint(model, CatchAllFaultsEndpoint);

            Assert.AreEqual(1, failureGate.InjectedFailureCount);
            Assert.AreEqual(0L, await CountDlqRowsAsync(testDb.ConnectionString, model.SchemaName, ordersTopology.DeadLetterQueueName, model.DlqMessageTypeUri, ct));
            Assert.AreEqual(0L, await CountQueueRowsAsync(testDb.ConnectionString, model.SchemaName, typedFaultsTopology.QueueName, ct));
            Assert.AreEqual(0L, await CountQueueRowsAsync(testDb.ConnectionString, model.SchemaName, catchAllTopology.QueueName, ct));
            Assert.IsFalse(capture.TypedFault.Task.IsCompleted);
            Assert.IsFalse(capture.CatchAllFault.Task.IsCompleted);

            // Allow Attempt 2 to fail and commit normally without fault-publish injection.
            failureGate.ShouldFail = false;
            rollbackState.AllowSecondAttemptToProceed.TrySetResult();

            ConsumeContext<Fault<SubmitOrder>> typed = await capture.TypedFault.Task.WaitAsync(TimeSpan.FromSeconds(15), ct);
            ConsumeContext<Fault> catchAll = await capture.CatchAllFault.Task.WaitAsync(TimeSpan.FromSeconds(15), ct);

            await WaitUntilAsync(
                async () => await CountDlqRowsAsync(testDb.ConnectionString, model.SchemaName, ordersTopology.DeadLetterQueueName, model.DlqMessageTypeUri, ct) == 1,
                TimeSpan.FromSeconds(10),
                "DLQ entry committed after retry following rollback",
                ct);

            Assert.AreEqual(originalMessageId, typed.Message.FaultedMessageId);
            Assert.AreEqual(typed.Message.FaultId, catchAll.Message.FaultId);
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task ApiKeyAuthAndAcl_EnforcesImplicitFaultPublishForConsumers()
    {
        CancellationToken ct = TestContext.CancellationToken;

        // Part A: ImplicitFaultPublishForConsumers = true with AllowConsume only -> SUCCEEDS.
        await using (IsolatedTestDatabase implicitDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct))
        {
            await using FaultSqlTestServerHost implicitServer = await FaultSqlTestServerHost.StartAsync(
                implicitDb.ConnectionString,
                static opt =>
                {
                    opt.Endpoints.Add(new EndpointTopologyDefinition(OrdersEndpoint));
                    opt.Endpoints.Add(new EndpointTopologyDefinition(FaultSubscriberEndpoint));
                },
                configureSecurity: security => ConfigureApiKeyAclSecurity(security, implicitFaultPublishForConsumers: true),
                configureServices: null,
                ct);

            var serializer = new SystemTextJsonMessageSerializer();
            ITopologyModel model = implicitServer.TopologyModel;
            EndpointTopologyModel ordersTopology = FindEndpoint(model, OrdersEndpoint);
            EndpointTopologyModel faultSubTopology = FindEndpoint(model, FaultSubscriberEndpoint);

            await RegisterSubscriberAsync(implicitServer.GrpcAddress, AdminApiKey, FaultSubscriberEndpoint, [SubmitOrderFaultUrn, Fault.MessageTypeUrn], ct);

            await using GrpcBrokerTransport admin = CreateApiKeyTransport(implicitServer.GrpcAddress, AdminApiKey);
            await using GrpcBrokerTransport consumeOnly = CreateApiKeyTransport(implicitServer.GrpcAddress, ConsumeOnlyApiKey);

            Guid orderId = Guid.CreateVersion7();
            MessageEnvelope orderEnvelope = CreateOrderEnvelope(orderId);
            await admin.SendAsync(new OutgoingTransportMessage(OrdersEndpoint, null, [SubmitOrderUrn], serializer.SerializeEnvelope(orderEnvelope)), ct);

            using (var streamCts = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                streamCts.CancelAfter(TimeSpan.FromSeconds(15));
                await using IBrokerConsumeStream stream = await consumeOnly.OpenConsumeStreamAsync(
                    CreateMinimalEndpointRegistration(OrdersEndpoint),
                    streamCts.Token,
                    streamCts.Token);

                ReceivedClientDelivery? delivery = await WaitForDeliveryAsync(stream, streamCts.Token);
                Assert.IsNotNull(delivery);
                MessageEnvelope deliveredEnvelope = serializer.DeserializeEnvelope(delivery.EnvelopeJsonUtf8);
                OutgoingTransportMessage faultPublish = CreateFaultPublish(serializer, deliveredEnvelope, OrdersEndpoint);

                await stream.SendSettlementAsync(
                    DeliverySettlementRequest.DeadLetter(
                        delivery.DeliveryId,
                        DeadLetterReason.NonRetryableException,
                        typeof(InvalidOperationException).FullName,
                        "acl-implicit-allowed",
                        faultPublishes: [faultPublish]),
                    streamCts.Token);

                await stream.SendDrainAsync(streamCts.Token);
                await stream.CompleteRequestsAsync(streamCts.Token);
                await foreach (ConsumeServerEvent _ in stream.ReadEventsAsync(streamCts.Token))
                {
                    // Wait for server commit + graceful stream drain.
                }
            }

            Assert.AreEqual(0L, await CountQueueRowsAsync(implicitDb.ConnectionString, model.SchemaName, ordersTopology.QueueName, ct));
            Assert.AreEqual(1L, await CountDlqRowsAsync(implicitDb.ConnectionString, model.SchemaName, ordersTopology.DeadLetterQueueName, model.DlqMessageTypeUri, ct));
            Assert.AreEqual(1L, await CountQueueRowsAsync(implicitDb.ConnectionString, model.SchemaName, faultSubTopology.QueueName, ct));
            Assert.IsTrue(await IsQueueReceiveEnabledAsync(implicitDb.ConnectionString, model.SchemaName, ordersTopology.QueueName, ct));
        }

        // Part B & C: ImplicitFaultPublishForConsumers = false.
        //   - AllowConsume only -> PermissionDenied, zero DLQ, zero fault event, zero poison strike, is_receive_enabled = 1.
        //   - Adding AllowPublish for urn:fault:* + urn:message:servicebroker.net:fault:v1 -> SUCCEEDS.
        await using (IsolatedTestDatabase explicitDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct))
        {
            await using FaultSqlTestServerHost explicitServer = await FaultSqlTestServerHost.StartAsync(
                explicitDb.ConnectionString,
                static opt =>
                {
                    opt.Endpoints.Add(new EndpointTopologyDefinition(OrdersEndpoint));
                    opt.Endpoints.Add(new EndpointTopologyDefinition(FaultSubscriberEndpoint));
                },
                configureSecurity: security => ConfigureApiKeyAclSecurity(security, implicitFaultPublishForConsumers: false),
                configureServices: null,
                ct);

            var serializer = new SystemTextJsonMessageSerializer();
            ITopologyModel model = explicitServer.TopologyModel;
            EndpointTopologyModel ordersTopology = FindEndpoint(model, OrdersEndpoint);
            EndpointTopologyModel faultSubTopology = FindEndpoint(model, FaultSubscriberEndpoint);

            await RegisterSubscriberAsync(explicitServer.GrpcAddress, AdminApiKey, FaultSubscriberEndpoint, [SubmitOrderFaultUrn, Fault.MessageTypeUrn], ct);

            await using GrpcBrokerTransport admin = CreateApiKeyTransport(explicitServer.GrpcAddress, AdminApiKey);
            await using GrpcBrokerTransport consumeOnly = CreateApiKeyTransport(explicitServer.GrpcAddress, ConsumeOnlyApiKey);
            await using GrpcBrokerTransport consumeAndPublish = CreateApiKeyTransport(explicitServer.GrpcAddress, ConsumeAndPublishApiKey);

            Guid orderId = Guid.CreateVersion7();
            MessageEnvelope orderEnvelope = CreateOrderEnvelope(orderId);
            await admin.SendAsync(new OutgoingTransportMessage(OrdersEndpoint, null, [SubmitOrderUrn], serializer.SerializeEnvelope(orderEnvelope)), ct);

            // Part B: denied with AllowConsume only.
            using (var denyCts = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                denyCts.CancelAfter(TimeSpan.FromSeconds(15));
                await using IBrokerConsumeStream denyStream = await consumeOnly.OpenConsumeStreamAsync(
                    CreateMinimalEndpointRegistration(OrdersEndpoint),
                    denyCts.Token,
                    denyCts.Token);

                ReceivedClientDelivery? delivery = await WaitForDeliveryAsync(denyStream, denyCts.Token);
                Assert.IsNotNull(delivery);
                MessageEnvelope deliveredEnvelope = serializer.DeserializeEnvelope(delivery.EnvelopeJsonUtf8);
                OutgoingTransportMessage faultPublish = CreateFaultPublish(serializer, deliveredEnvelope, OrdersEndpoint);

                await denyStream.SendSettlementAsync(
                    DeliverySettlementRequest.DeadLetter(
                        delivery.DeliveryId,
                        DeadLetterReason.NonRetryableException,
                        typeof(InvalidOperationException).FullName,
                        "acl-explicit-denied",
                        faultPublishes: [faultPublish]),
                    denyCts.Token);

                BrokerAuthorizationException authzEx = await Assert.ThrowsExactlyAsync<BrokerAuthorizationException>(async () =>
                {
                    await foreach (ConsumeServerEvent _ in denyStream.ReadEventsAsync(denyCts.Token))
                    {
                        // Drain until PermissionDenied terminates stream.
                    }
                });

                Assert.IsInstanceOfType<RpcException>(authzEx.InnerException);
                Assert.AreEqual(StatusCode.PermissionDenied, ((RpcException)authzEx.InnerException).StatusCode);
            }

            await WaitUntilAsync(
                async () => await CountQueueRowsAsync(explicitDb.ConnectionString, model.SchemaName, ordersTopology.QueueName, ct) == 1,
                TimeSpan.FromSeconds(5),
                "Original message returned to orders queue after PermissionDenied rollback",
                ct);

            Assert.AreEqual(0L, await CountDlqRowsAsync(explicitDb.ConnectionString, model.SchemaName, ordersTopology.DeadLetterQueueName, model.DlqMessageTypeUri, ct));
            Assert.AreEqual(0L, await CountQueueRowsAsync(explicitDb.ConnectionString, model.SchemaName, faultSubTopology.QueueName, ct));
            Assert.AreEqual(0, explicitServer.PoisonGuard.Count);
            Assert.IsTrue(await IsQueueReceiveEnabledAsync(explicitDb.ConnectionString, model.SchemaName, ordersTopology.QueueName, ct));

            // Part C: succeeds with AllowPublish for urn:fault:* + Fault.MessageTypeUrn.
            using (var allowCts = CancellationTokenSource.CreateLinkedTokenSource(ct))
            {
                allowCts.CancelAfter(TimeSpan.FromSeconds(15));
                await using IBrokerConsumeStream allowStream = await consumeAndPublish.OpenConsumeStreamAsync(
                    CreateMinimalEndpointRegistration(OrdersEndpoint),
                    allowCts.Token,
                    allowCts.Token);

                ReceivedClientDelivery? delivery = await WaitForDeliveryAsync(allowStream, allowCts.Token);
                Assert.IsNotNull(delivery);
                MessageEnvelope deliveredEnvelope = serializer.DeserializeEnvelope(delivery.EnvelopeJsonUtf8);
                Assert.AreEqual(orderId, deliveredEnvelope.MessageId);
                OutgoingTransportMessage faultPublish = CreateFaultPublish(serializer, deliveredEnvelope, OrdersEndpoint);

                await allowStream.SendSettlementAsync(
                    DeliverySettlementRequest.DeadLetter(
                        delivery.DeliveryId,
                        DeadLetterReason.NonRetryableException,
                        typeof(InvalidOperationException).FullName,
                        "acl-explicit-allowed",
                        faultPublishes: [faultPublish]),
                    allowCts.Token);

                await allowStream.SendDrainAsync(allowCts.Token);
                await allowStream.CompleteRequestsAsync(allowCts.Token);
                await foreach (ConsumeServerEvent _ in allowStream.ReadEventsAsync(allowCts.Token))
                {
                    // Wait for server commit + graceful stream drain.
                }
            }

            Assert.AreEqual(0L, await CountQueueRowsAsync(explicitDb.ConnectionString, model.SchemaName, ordersTopology.QueueName, ct));
            Assert.AreEqual(1L, await CountDlqRowsAsync(explicitDb.ConnectionString, model.SchemaName, ordersTopology.DeadLetterQueueName, model.DlqMessageTypeUri, ct));
            Assert.AreEqual(1L, await CountQueueRowsAsync(explicitDb.ConnectionString, model.SchemaName, faultSubTopology.QueueName, ct));
            Assert.AreEqual(0, explicitServer.PoisonGuard.Count);
            Assert.IsTrue(await IsQueueReceiveEnabledAsync(explicitDb.ConnectionString, model.SchemaName, ordersTopology.QueueName, ct));
        }
    }

    [TestMethod]
    public async Task EndToEndLifecycleObservers_VerifyOrderingRetryCountsIsolationAndShutdownOverRealSql()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using FaultSqlTestServerHost server = await FaultSqlTestServerHost.StartAsync(
            testDb.ConnectionString,
            static _ => { },
            configureSecurity: null,
            configureServices: null,
            ct);

        long observerErrorCount = 0;
        using var meterListener = new MeterListener
        {
            InstrumentPublished = static (instrument, listener) =>
            {
                if (instrument.Name == "servicebroker.observers.errors")
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            },
        };
        meterListener.SetMeasurementEventCallback<long>((_, measurement, tags, _) =>
        {
            foreach (KeyValuePair<string, object?> tag in tags)
            {
                if (tag.Key == ServiceBrokerDiagnostics.Tags.ServiceBrokerObserverKind
                    && string.Equals(tag.Value as string, ServiceBrokerDiagnostics.ObserverKinds.Consume, StringComparison.Ordinal))
                {
                    Interlocked.Add(ref observerErrorCount, measurement);
                }
            }
        });
        meterListener.Start();

        var recorder = new ObserverPipelineRecorder();
        HostApplicationBuilder clientBuilder = CreateBaseClientBuilder(
            server.GrpcAddress,
            "f09-observers-client",
            cfg =>
            {
                cfg.AddBusObserver<RecordingBusObserver>();
                cfg.AddReceiveObserver<RecordingReceiveObserver>();
                cfg.AddConsumeObserver<ThrowingConsumeObserver>();
                cfg.AddConsumeObserver<RecordingConsumeObserver>();
                cfg.AddSendObserver<RecordingSendObserver>();
                cfg.AddPublishObserver<RecordingPublishObserver>();

                cfg.ReceiveEndpoint(ObserverOrdersEndpoint, ep =>
                {
                    ep.PublishFaults = true;
                    ep.UseImmediateRetry(r => r.Immediate(1));
                    ep.UseDelayedRedelivery(r => r.None());
                    ep.ConfigureConsumer<RetryAndFailObserverOrderConsumer>();
                });
                cfg.ReceiveEndpoint(ObserverNotifyEndpoint, ep =>
                    ep.ConfigureConsumer<ObserverNotificationConsumer>());
                cfg.ReceiveEndpoint(ObserverFaultsEndpoint, ep =>
                    ep.ConfigureConsumer<ObserverFaultConsumer>());
            });
        clientBuilder.Services.AddSingleton(recorder);

        using IHost clientHost = clientBuilder.Build();
        await clientHost.StartAsync(ct);
        try
        {
            IBus bus = clientHost.Services.GetRequiredService<IBus>();
            ISendEndpoint orders = await bus.GetSendEndpointAsync(ObserverOrdersEndpoint, ct);

            Guid retryOrderId = Guid.CreateVersion7();
            Guid failOrderId = Guid.CreateVersion7();
            Guid notifyId = Guid.CreateVersion7();

            // 1. Fails once then succeeds on Tier 1 immediate retry.
            await orders.SendAsync(new SubmitOrder("RETRY-ONCE", 11m), ctx => ctx.MessageId = retryOrderId, ct);
            // 2. Published notification consumed cleanly.
            await bus.PublishAsync(new OrderNotification("NOTIFY-1"), ctx => ctx.MessageId = notifyId, ct);
            // 3. Fails all attempts -> dead-letters + publishes Fault<SubmitOrder>.
            await orders.SendAsync(new SubmitOrder("ALWAYS-FAIL", 22m), ctx => ctx.MessageId = failOrderId, ct);

            await recorder.AllWorkCompleted.Task.WaitAsync(TimeSpan.FromSeconds(20), ct);

            // Wait for all PostReceive / ReceiveFault / PostPublish callbacks to finish after consumer completion.
            await WaitUntilAsync(
                () => Task.FromResult(
                    recorder.CountReceive(retryOrderId, "post") == 1
                    && recorder.CountReceive(notifyId, "post") == 1
                    && recorder.CountReceive(failOrderId, "fault") == 1
                    && recorder.CountPublish<OrderNotification>("post") == 1
                    && recorder.CountPublish<Fault<SubmitOrder>>("post") == 1
                    && recorder.HasConsumeCompletedForFault()),
                TimeSpan.FromSeconds(10),
                "All observer post/fault callbacks recorded",
                ct);

            // ThrowingConsumeObserver threw on every consume attempt without disrupting messaging or RecordingConsumeObserver.
            Assert.IsGreaterThanOrEqualTo(6, recorder.ThrowingObserverInvocations);
            Assert.IsGreaterThanOrEqualTo(6, Interlocked.Read(ref observerErrorCount));

            // ISendObserver: both sends observed Pre -> Post with exact DestinationEndpoint.
            CollectionAssert.AreEqual(
                new[] { ("pre", ObserverOrdersEndpoint), ("post", ObserverOrdersEndpoint), ("pre", ObserverOrdersEndpoint), ("post", ObserverOrdersEndpoint) },
                recorder.SendEvents.ToArray());

            // IPublishObserver: both OrderNotification and Fault<SubmitOrder> observed Pre -> Post.
            Assert.AreEqual(1, recorder.CountPublish<OrderNotification>("pre"));
            Assert.AreEqual(1, recorder.CountPublish<OrderNotification>("post"));
            Assert.AreEqual(0, recorder.CountPublish<OrderNotification>("fault"));
            Assert.AreEqual(1, recorder.CountPublish<Fault<SubmitOrder>>("pre"));
            Assert.AreEqual(1, recorder.CountPublish<Fault<SubmitOrder>>("post"));
            Assert.AreEqual(0, recorder.CountPublish<Fault<SubmitOrder>>("fault"));

            // IReceiveObserver vs IConsumeObserver retry semantics.
            CollectionAssert.AreEqual(ExpectedPrePostSequence, recorder.GetReceiveEvents(retryOrderId));
            CollectionAssert.AreEqual(ExpectedRetryConsumeSequence, recorder.GetConsumeEvents(retryOrderId));

            CollectionAssert.AreEqual(ExpectedPrePostSequence, recorder.GetReceiveEvents(notifyId));
            CollectionAssert.AreEqual(ExpectedPrePostSequence, recorder.GetConsumeEvents(notifyId));

            CollectionAssert.AreEqual(ExpectedPreFaultSequence, recorder.GetReceiveEvents(failOrderId));
            CollectionAssert.AreEqual(ExpectedFailConsumeSequence, recorder.GetConsumeEvents(failOrderId));

            Assert.AreEqual(1, recorder.FaultReceiveCount("pre"));
            Assert.AreEqual(1, recorder.FaultReceiveCount("post"));
        }
        finally
        {
            await clientHost.StopAsync(CancellationToken.None);
        }

        CollectionAssert.AreEqual(ExpectedBusLifecycle, recorder.BusEvents.ToArray());
    }

    private static HostApplicationBuilder CreateBaseClientBuilder(
        Uri grpcAddress,
        string applicationName,
        Action<IServiceBrokerClientConfigurator> configure)
    {
        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = grpcAddress;
                opt.ApplicationName = applicationName;
                opt.ShutdownTimeout = TimeSpan.FromSeconds(5);
            });
            configure(cfg);
        });
        return builder;
    }

    private static void ConfigureApiKeyAclSecurity(BrokerSecurityOptions security, bool implicitFaultPublishForConsumers)
    {
        security.Grpc.Mode = GrpcAuthMode.ApiKey;
        security.Grpc.RequireTls = false;
        security.Grpc.ImplicitFaultPublishForConsumers = implicitFaultPublishForConsumers;
        security.Grpc.ApiKeys =
        [
            new ApiKeyCredentialOptions
            {
                Principal = "admin",
                KeySha256 = ComputeSha256Hex(AdminApiKey),
                Enabled = true,
            },
            new ApiKeyCredentialOptions
            {
                Principal = "consume-only",
                KeySha256 = ComputeSha256Hex(ConsumeOnlyApiKey),
                Enabled = true,
            },
            new ApiKeyCredentialOptions
            {
                Principal = "consume-and-publish",
                KeySha256 = ComputeSha256Hex(ConsumeAndPublishApiKey),
                Enabled = true,
            },
        ];
        security.Grpc.Policies =
        [
            new EndpointAclRule
            {
                Principal = "admin",
                AllowSend = [OrdersEndpoint],
                AllowRegisterEndpoint = [OrdersEndpoint, FaultSubscriberEndpoint],
            },
            new EndpointAclRule
            {
                Principal = "consume-only",
                AllowConsume = [OrdersEndpoint],
                AllowRegisterEndpoint = [OrdersEndpoint],
            },
            new EndpointAclRule
            {
                Principal = "consume-and-publish",
                AllowConsume = [OrdersEndpoint],
                AllowRegisterEndpoint = [OrdersEndpoint],
                AllowPublish = ["urn:fault:*", Fault.MessageTypeUrn],
            },
        ];
    }

    private static GrpcBrokerTransport CreateApiKeyTransport(Uri grpcAddress, string apiKey)
    {
        var options = new ServiceBrokerClientOptions
        {
            ServiceAddress = grpcAddress,
            AllowInsecureCredentials = true,
            ApplicationName = "f09-acl-client",
            DefaultRequestTimeout = TimeSpan.FromSeconds(10),
        };
        options.UseApiKey(apiKey);
        return new GrpcBrokerTransport(options);
    }

    private static async Task RegisterSubscriberAsync(
        Uri grpcAddress,
        string apiKey,
        string endpointName,
        IReadOnlyList<string> messageTypes,
        CancellationToken ct)
    {
        using var channel = GrpcChannel.ForAddress(grpcAddress);
        var client = new ClientProto.BrokerService.BrokerServiceClient(channel);
        var headers = new Metadata
        {
            { BrokerSecurityHeaders.ApiKeyHeaderName, apiKey },
        };

        var request = new ClientProto.RegisterEndpointRequest
        {
            EndpointName = endpointName,
            ClientInstanceId = "f09-sub-reg",
            ApplicationName = "f09-sub",
            EnableNativePoisonHandling = true,
            PoisonRollbackThreshold = 3,
        };
        request.SubscribedMessageTypes.AddRange(messageTypes);

        _ = await client.RegisterEndpointAsync(request, headers: headers, cancellationToken: ct);
    }

    private static ClientEndpointRegistration CreateMinimalEndpointRegistration(string endpointName) =>
        new(
            endpointName,
            ConcurrencyLimit: 1,
            ReceiveBatchSize: 1,
            ReceiveWaitTimeout: TimeSpan.FromSeconds(5),
            EnableNativePoisonMessageHandling: true,
            PoisonRollbackThreshold: 3,
            UnhandledMessagePolicy: UnhandledMessagePolicy.MoveToDeadLetter,
            ExpiredMessagePolicy: ExpiredMessagePolicy.Discard,
            ConsumerBindings: [],
            EndpointConsumeFilterTypes: [],
            ImmediateRetryPolicy: RetryPolicyDefinition.Disabled,
            DelayedRedeliveryPolicy: RetryPolicyDefinition.Disabled);

    private static MessageEnvelope CreateOrderEnvelope(Guid orderId)
    {
        var serializer = new SystemTextJsonMessageSerializer();
        var order = new SubmitOrder($"ORD-{orderId:N}", 42m);
        return new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = orderId,
            MessageType = SubmitOrderUrn,
            MessageTypes = [SubmitOrderUrn],
            SourceService = "f09-admin",
            DestinationService = OrdersEndpoint,
            SentAt = DateTimeOffset.UtcNow,
            ContentType = serializer.ContentType,
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
            Payload = serializer.SerializePayload(order, typeof(SubmitOrder)),
        };
    }

    private static OutgoingTransportMessage CreateFaultPublish(
        SystemTextJsonMessageSerializer serializer,
        MessageEnvelope originalEnvelope,
        string endpointName)
    {
        SubmitOrder order = (SubmitOrder)serializer.DeserializePayload(originalEnvelope.Payload, typeof(SubmitOrder));
        DateTimeOffset now = DateTimeOffset.UtcNow;
        var fault = new Fault<SubmitOrder>
        {
            FaultId = Guid.CreateVersion7(),
            FaultedMessageId = originalEnvelope.MessageId,
            Timestamp = now,
            FaultedMessageTypes = originalEnvelope.MessageTypes,
            Exceptions = [new FaultExceptionInfo(typeof(InvalidOperationException).FullName!, "ACL test failure")],
            Host = new FaultHostInfo(Environment.MachineName, "f09-acl-client", "inst-1", endpointName),
            Message = order,
        };

        var faultEnvelope = new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = fault.FaultId,
            MessageType = SubmitOrderFaultUrn,
            MessageTypes = [SubmitOrderFaultUrn, Fault.MessageTypeUrn],
            SourceService = "f09-acl-client",
            SentAt = now,
            ContentType = serializer.ContentType,
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                [ServiceBrokerHeaders.MessageKind] = ServiceBrokerHeaders.MessageKinds.Fault,
                [ServiceBrokerHeaders.OriginalMessageId] = originalEnvelope.MessageId.ToString("D"),
                [ServiceBrokerHeaders.OriginalEndpoint] = endpointName,
            },
            Payload = serializer.SerializePayload(fault, typeof(Fault<SubmitOrder>)),
        };

        return new OutgoingTransportMessage(
            string.Empty,
            null,
            [SubmitOrderFaultUrn, Fault.MessageTypeUrn],
            serializer.SerializeEnvelope(faultEnvelope));
    }

    private static async Task<ReceivedClientDelivery?> WaitForDeliveryAsync(
        IBrokerConsumeStream stream,
        CancellationToken ct)
    {
        await foreach (ConsumeServerEvent serverEvent in stream.ReadEventsAsync(ct))
        {
            if (serverEvent.Kind == ConsumeServerEventKind.Delivery && serverEvent.Delivery is not null)
            {
                return serverEvent.Delivery;
            }
        }

        return null;
    }

    private static EndpointTopologyModel FindEndpoint(ITopologyModel model, string endpointName) =>
        model.Endpoints.First(e => string.Equals(e.EndpointName, endpointName, StringComparison.OrdinalIgnoreCase));

    private static string ComputeSha256Hex(string rawKey) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(rawKey)));

    private static async Task<long> CountQueueRowsAsync(
        string connectionString,
        string schemaName,
        string queueName,
        CancellationToken ct)
    {
        string escapedSchema = SqlIdentifierValidator.EscapeBracketIdentifier(schemaName);
        string escapedQueue = SqlIdentifierValidator.EscapeBracketIdentifier(queueName);

        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand($"SELECT COUNT_BIG(*) FROM {escapedSchema}.{escapedQueue} WITH (NOLOCK);", conn);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task<long> CountDlqRowsAsync(
        string connectionString,
        string schemaName,
        string dlqQueueName,
        string dlqMessageTypeUri,
        CancellationToken ct)
    {
        string escapedSchema = SqlIdentifierValidator.EscapeBracketIdentifier(schemaName);
        string escapedQueue = SqlIdentifierValidator.EscapeBracketIdentifier(dlqQueueName);

        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand(
            $"SELECT COUNT_BIG(*) FROM {escapedSchema}.{escapedQueue} WITH (NOLOCK) WHERE message_type_name = @mt;",
            conn);
        cmd.Parameters.AddWithValue("@mt", dlqMessageTypeUri);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task<List<byte[]>> ReadDlqBodiesAsync(
        string connectionString,
        string schemaName,
        string dlqQueueName,
        string dlqMessageTypeUri,
        CancellationToken ct)
    {
        string escapedSchema = SqlIdentifierValidator.EscapeBracketIdentifier(schemaName);
        string escapedQueue = SqlIdentifierValidator.EscapeBracketIdentifier(dlqQueueName);
        var bodies = new List<byte[]>();

        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand(
            $"""
            SELECT CAST(message_body AS VARBINARY(MAX))
            FROM {escapedSchema}.{escapedQueue} WITH (NOLOCK)
            WHERE message_type_name = @mt
            ORDER BY queuing_order ASC;
            """,
            conn);
        cmd.Parameters.AddWithValue("@mt", dlqMessageTypeUri);

        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            bodies.Add((byte[])reader[0]);
        }

        return bodies;
    }

    private static async Task<bool> IsQueueReceiveEnabledAsync(
        string connectionString,
        string schemaName,
        string queueName,
        CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand(
            """
            SELECT q.is_receive_enabled
            FROM sys.service_queues AS q
            INNER JOIN sys.schemas AS s ON s.schema_id = q.schema_id
            WHERE s.name = @schema AND q.name = @queue;
            """,
            conn);
        cmd.Parameters.AddWithValue("@schema", schemaName);
        cmd.Parameters.AddWithValue("@queue", queueName);
        object? result = await cmd.ExecuteScalarAsync(ct);
        return result is bool enabled && enabled;
    }

    private static async Task WaitUntilAsync(
        Func<Task<bool>> condition,
        TimeSpan timeout,
        string description,
        CancellationToken ct)
    {
        DateTimeOffset deadline = DateTimeOffset.UtcNow + timeout;
        while (DateTimeOffset.UtcNow < deadline)
        {
            if (await condition().ConfigureAwait(false))
            {
                return;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(50), ct).ConfigureAwait(false);
        }

        Assert.Fail($"Timed out waiting for: {description}.");
    }

    [MessageType(SubmitOrderUrn)]
    private sealed record SubmitOrder(string OrderId, decimal Amount);

    [MessageType(OrderNotificationUrn)]
    private sealed record OrderNotification(string NotificationId);

    private sealed record SecretFailurePayload(string SqlSecret, string BearerSecret);

    private sealed class SecretStackTraceException(string message, string stackTrace) : Exception(message)
    {
        public override string StackTrace => stackTrace;
    }

    private interface IFaultCaptureStore
    {
        TaskCompletionSource<ConsumeContext<Fault<SubmitOrder>>> TypedFault { get; }

        TaskCompletionSource<ConsumeContext<Fault>> CatchAllFault { get; }
    }

    private sealed class SingleFaultCaptureStore : IFaultCaptureStore
    {
        public TaskCompletionSource<ConsumeContext<Fault<SubmitOrder>>> TypedFault { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource<ConsumeContext<Fault>> CatchAllFault { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class TierExhaustionState : IFaultCaptureStore
    {
        private int _attempts;

        public int Attempts => Volatile.Read(ref _attempts);

        public TaskCompletionSource<ConsumeContext<Fault<SubmitOrder>>> TypedFault { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource<ConsumeContext<Fault>> CatchAllFault { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int NextAttempt() => Interlocked.Increment(ref _attempts);
    }

    private sealed class ExhaustingOrderConsumer(TierExhaustionState state) : IConsumer<SubmitOrder>
    {
        public Task ConsumeAsync(ConsumeContext<SubmitOrder> context, CancellationToken cancellationToken = default)
        {
            int attempt = state.NextAttempt();
            throw new InvalidOperationException($"Exhausting failure on attempt {attempt} for {context.Message.OrderId}.");
        }
    }

    private sealed class AlwaysFailOrderConsumer : IConsumer<SubmitOrder>
    {
        public Task ConsumeAsync(ConsumeContext<SubmitOrder> context, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException($"Permanent failure for {context.Message.OrderId}.");
    }

    private sealed class SecretThrowingOrderConsumer(SecretFailurePayload secrets) : IConsumer<SubmitOrder>
    {
        public Task ConsumeAsync(ConsumeContext<SubmitOrder> context, CancellationToken cancellationToken = default)
        {
            string message = $"Connection failed for {context.Message.OrderId}; Password={secrets.SqlSecret}; Authorization: Bearer {secrets.BearerSecret}";
            string stackTrace =
                $"   at ServiceBroker.Net.Tests.Integration.FaultEventsAndObserversSqlIntegrationTests.SecretThrowingOrderConsumer.ConsumeAsync() " +
                $"Password={secrets.SqlSecret}; Authorization: Bearer {secrets.BearerSecret}";
            throw new SecretStackTraceException(message, stackTrace);
        }
    }

    private sealed class TypedOrderFaultCaptureConsumer(IFaultCaptureStore store) : IConsumer<Fault<SubmitOrder>>
    {
        public Task ConsumeAsync(ConsumeContext<Fault<SubmitOrder>> context, CancellationToken cancellationToken = default)
        {
            store.TypedFault.TrySetResult(context);
            return Task.CompletedTask;
        }
    }

    private sealed class CatchAllFaultCaptureConsumer(IFaultCaptureStore store) : IConsumer<Fault>
    {
        public Task ConsumeAsync(ConsumeContext<Fault> context, CancellationToken cancellationToken = default)
        {
            store.CatchAllFault.TrySetResult(context);
            return Task.CompletedTask;
        }
    }

    private sealed class AlwaysFailOrderFaultConsumer(TaskCompletionSource alertFailed) : IConsumer<Fault<SubmitOrder>>
    {
        public Task ConsumeAsync(ConsumeContext<Fault<SubmitOrder>> context, CancellationToken cancellationToken = default)
        {
            alertFailed.TrySetResult();
            throw new InvalidOperationException($"Fault alert consumer failed for {context.Message.FaultedMessageId}.");
        }
    }

    private sealed class RecordingCatchAllFaultConsumer(ConcurrentQueue<Fault> received) : IConsumer<Fault>
    {
        public Task ConsumeAsync(ConsumeContext<Fault> context, CancellationToken cancellationToken = default)
        {
            received.Enqueue(context.Message);
            return Task.CompletedTask;
        }
    }

    private sealed class RollbackConsumerState
    {
        private int _attempt;

        public TaskCompletionSource SecondAttemptEntered { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource AllowSecondAttemptToProceed { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int NextAttempt() => Interlocked.Increment(ref _attempt);
    }

    private sealed class RollbackProbeOrderConsumer(RollbackConsumerState state) : IConsumer<SubmitOrder>
    {
        public async Task ConsumeAsync(ConsumeContext<SubmitOrder> context, CancellationToken cancellationToken = default)
        {
            int attempt = state.NextAttempt();
            if (attempt >= 2)
            {
                state.SecondAttemptEntered.TrySetResult();
                await state.AllowSecondAttemptToProceed.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            }

            throw new InvalidOperationException($"Rollback probe failure #{attempt} for {context.Message.OrderId}.");
        }
    }

    private sealed class FaultPublishFailureGate
    {
        private int _injectedFailureCount;

        public bool ShouldFail { get; set; } = true;

        public int InjectedFailureCount => Volatile.Read(ref _injectedFailureCount);

        public void RecordInjectedFailure() => Interlocked.Increment(ref _injectedFailureCount);
    }

    private sealed class FailingFaultPublishDispatcher(
        BrokerEngine inner,
        FaultPublishFailureGate gate) : IBrokerMessageDispatcher
    {
        public Task SendAsync(
            string endpointName,
            ReadOnlyMemory<byte> envelopeUtf8Bytes,
            string? partitionKey = null,
            CancellationToken cancellationToken = default) =>
            inner.SendAsync(endpointName, envelopeUtf8Bytes, partitionKey, cancellationToken);

        public Task SendBatchAsync(
            IReadOnlyList<(string EndpointName, ReadOnlyMemory<byte> EnvelopeUtf8Bytes, string? PartitionKey)> messages,
            CancellationToken cancellationToken = default) =>
            inner.SendBatchAsync(messages, cancellationToken);

        public Task SendOnTransactionAsync(
            IBrokerTransactionContext transaction,
            string targetServiceUri,
            ReadOnlyMemory<byte> envelopeUtf8Bytes,
            string? partitionKey = null,
            CancellationToken cancellationToken = default) =>
            inner.SendOnTransactionAsync(transaction, targetServiceUri, envelopeUtf8Bytes, partitionKey, cancellationToken);

        public Task<PublishDispatchResult> PublishAsync(
            IReadOnlyList<string> messageTypes,
            ReadOnlyMemory<byte> envelopeUtf8Bytes,
            string? partitionKey = null,
            MessageEnvelope? parsedEnvelope = null,
            CancellationToken cancellationToken = default) =>
            inner.PublishAsync(messageTypes, envelopeUtf8Bytes, partitionKey, parsedEnvelope, cancellationToken);

        public Task PublishBatchAsync(
            IReadOnlyList<PublishBatchItem> messages,
            CancellationToken cancellationToken = default) =>
            inner.PublishBatchAsync(messages, cancellationToken);

        public async Task<PublishDispatchResult> PublishOnTransactionAsync(
            IBrokerTransactionContext transaction,
            IReadOnlyList<string> messageTypes,
            ReadOnlyMemory<byte> envelopeUtf8Bytes,
            string? partitionKey = null,
            MessageEnvelope? parsedEnvelope = null,
            CancellationToken cancellationToken = default)
        {
            // Execute the real Service Broker multicast SEND on the active SQL transaction first,
            // then throw before commit so both DLQ and Fault<T> writes are proven to roll back together.
            PublishDispatchResult result = await inner.PublishOnTransactionAsync(
                transaction,
                messageTypes,
                envelopeUtf8Bytes,
                partitionKey,
                parsedEnvelope,
                cancellationToken).ConfigureAwait(false);

            if (gate.ShouldFail && messageTypes.Contains(SubmitOrderFaultUrn, StringComparer.Ordinal))
            {
                gate.RecordInjectedFailure();
                throw new InvalidOperationException("Simulated transactional failure after DLQ and Fault<T> publish.");
            }

            return result;
        }
    }

    private sealed class ObserverPipelineRecorder
    {
        private readonly ConcurrentQueue<string> _busEvents = new();
        private readonly ConcurrentQueue<(string Stage, string? Destination)> _sendEvents = new();
        private readonly ConcurrentQueue<(Type MessageType, string Stage)> _publishEvents = new();
        private readonly ConcurrentDictionary<(Guid ConversationHandle, long SequenceNumber), ConcurrentQueue<string>> _receiveEventsByDelivery = new();
        private readonly ConcurrentDictionary<Guid, (Guid ConversationHandle, long SequenceNumber)> _messageToDeliveryKey = new();
        private readonly ConcurrentDictionary<Guid, ConcurrentQueue<string>> _consumeEvents = new();
        private readonly ConcurrentQueue<string> _faultReceiveEvents = new();
        private readonly ConcurrentQueue<string> _faultConsumeEvents = new();
        private int _retryAttempts;
        private int _retryCompleted;
        private int _notifyCompleted;
        private int _faultConsumed;
        private int _throwingObserverInvocations;

        public ConcurrentQueue<string> BusEvents => _busEvents;
        public ConcurrentQueue<(string Stage, string? Destination)> SendEvents => _sendEvents;
        public int ThrowingObserverInvocations => Volatile.Read(ref _throwingObserverInvocations);
        public TaskCompletionSource AllWorkCompleted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int NextRetryAttempt() => Interlocked.Increment(ref _retryAttempts);

        public void RecordThrowingObserverInvocation() => Interlocked.Increment(ref _throwingObserverInvocations);

        public void RecordBus(string stage) => _busEvents.Enqueue(stage);

        public void RecordSend(string stage, string? destination) => _sendEvents.Enqueue((stage, destination));

        public void RecordPublish(Type messageType, string stage) => _publishEvents.Enqueue((messageType, stage));

        public void RecordReceive(ReceiveContext context, string stage)
        {
            if (context.EndpointName == ObserverFaultsEndpoint)
            {
                _faultReceiveEvents.Enqueue(stage);
                return;
            }

            (Guid, long) deliveryKey = (context.BrokerInfo.ConversationHandle, context.BrokerInfo.MessageSequenceNumber);
            _receiveEventsByDelivery.GetOrAdd(deliveryKey, static _ => new ConcurrentQueue<string>()).Enqueue(stage);
            if (context.Envelope is { MessageId: var messageId })
            {
                _messageToDeliveryKey[messageId] = deliveryKey;
            }
        }

        public void RecordConsume(Type messageType, Guid messageId, string stage)
        {
            if (messageType == typeof(Fault<SubmitOrder>))
            {
                _faultConsumeEvents.Enqueue(stage);
                return;
            }

            _consumeEvents.GetOrAdd(messageId, static _ => new ConcurrentQueue<string>()).Enqueue(stage);
        }

        public void MarkRetryCompleted()
        {
            Volatile.Write(ref _retryCompleted, 1);
            CheckAllDone();
        }

        public void MarkNotifyCompleted()
        {
            Volatile.Write(ref _notifyCompleted, 1);
            CheckAllDone();
        }

        public void MarkFaultConsumed()
        {
            Volatile.Write(ref _faultConsumed, 1);
            CheckAllDone();
        }

        public int CountReceive(Guid messageId, string stage) =>
            _messageToDeliveryKey.TryGetValue(messageId, out (Guid, long) deliveryKey)
            && _receiveEventsByDelivery.TryGetValue(deliveryKey, out ConcurrentQueue<string>? q)
                ? q.Count(s => s == stage)
                : 0;

        public int CountPublish<TMessage>(string stage) =>
            _publishEvents.Count(e => e.MessageType == typeof(TMessage) && e.Stage == stage);

        public string[] GetReceiveEvents(Guid messageId) =>
            _messageToDeliveryKey.TryGetValue(messageId, out (Guid, long) deliveryKey)
            && _receiveEventsByDelivery.TryGetValue(deliveryKey, out ConcurrentQueue<string>? q)
                ? [.. q]
                : [];

        public string[] GetConsumeEvents(Guid messageId) =>
            _consumeEvents.TryGetValue(messageId, out ConcurrentQueue<string>? q) ? [.. q] : [];

        public int FaultReceiveCount(string stage) => _faultReceiveEvents.Count(s => s == stage);

        public bool HasConsumeCompletedForFault() => _faultConsumeEvents.Contains("post");

        private void CheckAllDone()
        {
            if (Volatile.Read(ref _retryCompleted) == 1
                && Volatile.Read(ref _notifyCompleted) == 1
                && Volatile.Read(ref _faultConsumed) == 1)
            {
                AllWorkCompleted.TrySetResult();
            }
        }
    }

    private sealed class RetryAndFailObserverOrderConsumer(ObserverPipelineRecorder recorder) : IConsumer<SubmitOrder>
    {
        public Task ConsumeAsync(ConsumeContext<SubmitOrder> context, CancellationToken cancellationToken = default)
        {
            if (context.Message.OrderId == "RETRY-ONCE")
            {
                if (recorder.NextRetryAttempt() == 1)
                {
                    throw new InvalidOperationException("Transient first attempt failure.");
                }

                recorder.MarkRetryCompleted();
                return Task.CompletedTask;
            }

            throw new InvalidOperationException($"Permanent observer test failure for {context.Message.OrderId}.");
        }
    }

    private sealed class ObserverNotificationConsumer(ObserverPipelineRecorder recorder) : IConsumer<OrderNotification>
    {
        public Task ConsumeAsync(ConsumeContext<OrderNotification> context, CancellationToken cancellationToken = default)
        {
            recorder.MarkNotifyCompleted();
            return Task.CompletedTask;
        }
    }

    private sealed class ObserverFaultConsumer(ObserverPipelineRecorder recorder) : IConsumer<Fault<SubmitOrder>>
    {
        public Task ConsumeAsync(ConsumeContext<Fault<SubmitOrder>> context, CancellationToken cancellationToken = default)
        {
            recorder.MarkFaultConsumed();
            return Task.CompletedTask;
        }
    }

    private sealed class RecordingBusObserver(ObserverPipelineRecorder recorder) : IBusObserver
    {
        public Task PreStartAsync(IBus bus, CancellationToken cancellationToken = default)
        {
            recorder.RecordBus("pre-start");
            return Task.CompletedTask;
        }

        public Task PostStartAsync(IBus bus, CancellationToken cancellationToken = default)
        {
            recorder.RecordBus("post-start");
            return Task.CompletedTask;
        }

        public Task PreStopAsync(IBus bus, CancellationToken cancellationToken = default)
        {
            recorder.RecordBus("pre-stop");
            return Task.CompletedTask;
        }

        public Task PostStopAsync(IBus bus, CancellationToken cancellationToken = default)
        {
            recorder.RecordBus("post-stop");
            return Task.CompletedTask;
        }
    }

    private sealed class RecordingReceiveObserver(ObserverPipelineRecorder recorder) : IReceiveObserver
    {
        public Task PreReceiveAsync(ReceiveContext context, CancellationToken cancellationToken = default)
        {
            recorder.RecordReceive(context, "pre");
            return Task.CompletedTask;
        }

        public Task PostReceiveAsync(ReceiveContext context, CancellationToken cancellationToken = default)
        {
            recorder.RecordReceive(context, "post");
            return Task.CompletedTask;
        }

        public Task ReceiveFaultAsync(ReceiveContext context, Exception exception, CancellationToken cancellationToken = default)
        {
            recorder.RecordReceive(context, "fault");
            return Task.CompletedTask;
        }
    }

    private sealed class ThrowingConsumeObserver(ObserverPipelineRecorder recorder) : IConsumeObserver
    {
        public Task PreConsumeAsync<TMessage>(ConsumeContext<TMessage> context, CancellationToken cancellationToken = default)
            where TMessage : class
        {
            recorder.RecordThrowingObserverInvocation();
            throw new InvalidOperationException("Observer boom in PreConsumeAsync");
        }
    }

    private sealed class RecordingConsumeObserver(ObserverPipelineRecorder recorder) : IConsumeObserver
    {
        public Task PreConsumeAsync<TMessage>(ConsumeContext<TMessage> context, CancellationToken cancellationToken = default)
            where TMessage : class
        {
            recorder.RecordConsume(typeof(TMessage), context.MessageId, "pre");
            return Task.CompletedTask;
        }

        public Task PostConsumeAsync<TMessage>(ConsumeContext<TMessage> context, CancellationToken cancellationToken = default)
            where TMessage : class
        {
            recorder.RecordConsume(typeof(TMessage), context.MessageId, "post");
            return Task.CompletedTask;
        }

        public Task ConsumeFaultAsync<TMessage>(ConsumeContext<TMessage> context, Exception exception, CancellationToken cancellationToken = default)
            where TMessage : class
        {
            recorder.RecordConsume(typeof(TMessage), context.MessageId, "fault");
            return Task.CompletedTask;
        }
    }

    private sealed class RecordingSendObserver(ObserverPipelineRecorder recorder) : ISendObserver
    {
        public Task PreSendAsync<TMessage>(SendContext<TMessage> context, CancellationToken cancellationToken = default)
            where TMessage : class
        {
            recorder.RecordSend("pre", context.DestinationEndpoint);
            return Task.CompletedTask;
        }

        public Task PostSendAsync<TMessage>(SendContext<TMessage> context, CancellationToken cancellationToken = default)
            where TMessage : class
        {
            recorder.RecordSend("post", context.DestinationEndpoint);
            return Task.CompletedTask;
        }

        public Task SendFaultAsync<TMessage>(SendContext<TMessage> context, Exception exception, CancellationToken cancellationToken = default)
            where TMessage : class
        {
            recorder.RecordSend("fault", context.DestinationEndpoint);
            return Task.CompletedTask;
        }
    }

    private sealed class RecordingPublishObserver(ObserverPipelineRecorder recorder) : IPublishObserver
    {
        public Task PrePublishAsync<TMessage>(PublishContext<TMessage> context, CancellationToken cancellationToken = default)
            where TMessage : class
        {
            recorder.RecordPublish(typeof(TMessage), "pre");
            return Task.CompletedTask;
        }

        public Task PostPublishAsync<TMessage>(PublishContext<TMessage> context, CancellationToken cancellationToken = default)
            where TMessage : class
        {
            recorder.RecordPublish(typeof(TMessage), "post");
            return Task.CompletedTask;
        }

        public Task PublishFaultAsync<TMessage>(PublishContext<TMessage> context, Exception exception, CancellationToken cancellationToken = default)
            where TMessage : class
        {
            recorder.RecordPublish(typeof(TMessage), "fault");
            return Task.CompletedTask;
        }
    }

    private sealed class FaultSqlTestServerHost : IAsyncDisposable
    {
        private readonly WebApplication _app;

        private readonly ITopologyStateProvider _topologyProvider;

        private FaultSqlTestServerHost(
            WebApplication app,
            Uri grpcAddress,
            ITopologyStateProvider topologyProvider,
            PoisonMessageGuard poisonGuard)
        {
            _app = app;
            GrpcAddress = grpcAddress;
            _topologyProvider = topologyProvider;
            PoisonGuard = poisonGuard;
        }

        public Uri GrpcAddress { get; }
        public ITopologyModel TopologyModel => _topologyProvider.CurrentModel;
        public PoisonMessageGuard PoisonGuard { get; }

        public static async Task<FaultSqlTestServerHost> StartAsync(
            string sqlConnectionString,
            Action<SqlServerTransportOptions> configureSql,
            Action<BrokerSecurityOptions>? configureSecurity,
            Action<IServiceCollection>? configureServices,
            CancellationToken ct)
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.SetMinimumLevel(LogLevel.Warning);

            builder.WebHost.ConfigureKestrel(kestrel =>
            {
                kestrel.Listen(IPAddress.Loopback, 0, static listen => listen.Protocols = HttpProtocols.Http1);
                kestrel.Listen(IPAddress.Loopback, 0, static listen => listen.Protocols = HttpProtocols.Http2);
            });

            builder.Services.AddServiceBrokerService(
                opt =>
                {
                    opt.ConnectionString = sqlConnectionString;
                    opt.ProvisioningMode = ProvisioningMode.AutoCreate;
                    opt.ReceiveWaitTimeout = TimeSpan.FromMilliseconds(250);
                    configureSql(opt);
                },
                static _ => { },
                configureSecurity);
            configureServices?.Invoke(builder.Services);
            builder.Services.AddHealthChecks().AddServiceBrokerHealthCheck();

            WebApplication app = builder.Build();
            app.MapServiceBrokerHealthChecks();
            app.MapServiceBrokerGrpc();

            await app.StartAsync(ct).ConfigureAwait(false);

            IServer server = app.Services.GetRequiredService<IServer>();
            string[] addresses = server.Features.Get<IServerAddressesFeature>()!.Addresses.ToArray();
            var grpcUri = new Uri(addresses[1]);

            ITopologyStateProvider topologyProvider = app.Services.GetRequiredService<ITopologyStateProvider>();
            await topologyProvider.InitializeAsync(ct).ConfigureAwait(false);

            PoisonMessageGuard poisonGuard = app.Services.GetRequiredService<PoisonMessageGuard>();
            return new FaultSqlTestServerHost(app, grpcUri, topologyProvider, poisonGuard);
        }

        public async ValueTask DisposeAsync()
        {
            await _app.StopAsync(CancellationToken.None).ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
        }
    }
}
