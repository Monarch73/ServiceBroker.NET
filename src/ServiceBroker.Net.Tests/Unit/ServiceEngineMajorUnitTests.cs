using System.Collections;
using System.Data;
using System.Net;
using System.Reflection;
using System.Text;
using System.Text.Json;
using Grpc.AspNetCore.Server;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;
using ServiceBroker.Net.TestBench.Configuration;
using ServiceBroker.Net.TestBench.Models;
using ServiceBroker.Net.TestBench.Services;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Regression unit tests for Service Engine, Transactions &amp; Concurrency Major items (#6–#14) in <c>docs/todo.md</c>.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ServiceEngineMajorUnitTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task BrokerEngineRegisterEndpointAsyncDoesNotMutateRegisteredEndpointsOnProvisionFailure()
    {
        var connectionFactory = new FailingConnectionFactory();
        var transport = new NoOpServiceBrokerTransport();
        IOptions<SqlServerTransportOptions> options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_test_unit;Integrated Security=true;TrustServerCertificate=true;",
            ProvisioningMode = ProvisioningMode.AutoCreate,
        });

        var txFactory = new SqlBrokerTransactionFactory(connectionFactory);
        var dialogPoolStore = new SqlDialogPoolStore(txFactory);
        var subscriptionStore = new SqlSubscriptionStore(txFactory);
        using var dialogPool = new DialogPoolManager(dialogPoolStore, txFactory, transport, options);
        using var subscriptions = new SubscriptionRegistry(subscriptionStore, options);
        var multicast = new MulticastPublishEndpoint(dialogPoolStore, transport, subscriptions, dialogPool, options, new SystemTextJsonMessageSerializer());
        var provisioner = new TopologyProvisioner(connectionFactory);
        using var engine = new BrokerEngine(
            connectionFactory,
            txFactory,
            provisioner,
            dialogPool,
            multicast,
            options);

        // Mark initialized so RegisterEndpointAsync exercises the ProvisionAsync path directly.
        FieldInfo initializedField = typeof(BrokerEngine).GetField("_initialized", BindingFlags.Instance | BindingFlags.NonPublic)!;
        initializedField.SetValue(engine, true);

        await Assert.ThrowsExactlyAsync<InvalidOperationException>(
            () => engine.RegisterEndpointAsync("orders-fail", enableNativePoisonHandling: true, TestContext.CancellationToken));

        Assert.IsFalse(
            engine.CurrentModel.Endpoints.Any(e => string.Equals(e.EndpointName, "orders-fail", StringComparison.OrdinalIgnoreCase)),
            "Failed RegisterEndpointAsync must not update CurrentModel.");

        FieldInfo registeredField = typeof(BrokerEngine).GetField("_registeredEndpoints", BindingFlags.Instance | BindingFlags.NonPublic)!;
        var registered = (IDictionary)registeredField.GetValue(engine)!;
        Assert.IsFalse(registered.Contains("orders-fail"), "Failed RegisterEndpointAsync must roll back _registeredEndpoints.");
    }

    [TestMethod]
    public async Task CreditWindowClampsExcessClientGrantsAndReclaimsExpiredOrAbandonedCredits()
    {
        using var window = new CreditWindow(initialCredits: 2);

        // Excess grants when nothing is outstanding are ignored cleanly.
        Assert.AreEqual(0, window.GrantFromClient(10));
        Assert.AreEqual(2, window.CurrentAvailable);

        // Acquire both credits and mark delivered.
        await window.WaitAsync(TestContext.CancellationToken);
        Assert.IsTrue(window.TryWaitZero());
        window.MarkDelivered();
        window.MarkDelivered();
        Assert.AreEqual(0, window.CurrentAvailable);
        Assert.AreEqual(2, window.OutstandingCount);

        // Excess client grant is clamped strictly to OutstandingCount (2, not 10).
        int granted = window.GrantFromClient(10);
        Assert.AreEqual(2, granted);
        Assert.AreEqual(2, window.CurrentAvailable);
        Assert.AreEqual(0, window.OutstandingCount);

        // Reclaim on LeaseExpired / Abandoned restores credit and ignores late client GrantCredits.
        await window.WaitAsync(TestContext.CancellationToken);
        window.MarkDelivered();
        Assert.AreEqual(1, window.CurrentAvailable);
        Assert.AreEqual(1, window.OutstandingCount);

        Assert.IsTrue(window.TryReclaimOne());
        Assert.IsFalse(window.TryReclaimOne());
        Assert.AreEqual(2, window.CurrentAvailable);
        Assert.AreEqual(0, window.OutstandingCount);
        Assert.AreEqual(0, window.GrantFromClient(1));
        Assert.AreEqual(2, window.CurrentAvailable);
    }

    [TestMethod]
    public async Task PendingDeliveryLeaseExpirationCompletesTcsAtomicallyAndRejectsLateExtensionsOrAcks()
    {
        var time = new ManualTimeProvider(new DateTimeOffset(2026, 12, 7, 8, 0, 0, TimeSpan.Zero));
        DateTimeOffset initialExpiry = time.GetUtcNow().AddSeconds(10);
        DateTimeOffset maxExpiry = time.GetUtcNow().AddSeconds(25);

        // 1. Heartbeat before expiry extends lease up to maxExpiry and keeps delivery alive past initial expiry.
        var extendedDelivery = new PendingDelivery(initialExpiry, maxExpiry);
        Task<DeliverySettlement> extendedTask = extendedDelivery.WaitForSettlementAsync(time, TestContext.CancellationToken);

        time.Advance(TimeSpan.FromSeconds(6));
        DateTimeOffset? extendedTo = extendedDelivery.TryExtendLease(time.GetUtcNow(), TimeSpan.FromSeconds(10));
        Assert.AreEqual(time.GetUtcNow().AddSeconds(10), extendedTo);

        time.Advance(TimeSpan.FromSeconds(5));
        Assert.IsFalse(extendedTask.IsCompleted, "Extended lease must keep waiting past initial 10s deadline.");

        extendedDelivery.TrySetAbandoned();
        DeliverySettlement settledAbandoned = await extendedTask;
        Assert.AreEqual(SettlementKind.Abandoned, settledAbandoned.Kind);

        // 2. Lease expiry completes _tcs so subsequent TryExtendLease and TrySetAbandoned cannot override expiry.
        var expiringDelivery = new PendingDelivery(
            time.GetUtcNow().AddSeconds(10),
            time.GetUtcNow().AddSeconds(30));
        Task<DeliverySettlement> expiringTask = expiringDelivery.WaitForSettlementAsync(time, TestContext.CancellationToken);

        time.Advance(TimeSpan.FromSeconds(10));
        DeliverySettlement expiredSettlement = await expiringTask;
        Assert.AreEqual(SettlementKind.LeaseExpired, expiredSettlement.Kind);
        Assert.IsNull(expiringDelivery.TryExtendLease(time.GetUtcNow(), TimeSpan.FromSeconds(10)));

        expiringDelivery.TrySetAbandoned();
        DeliverySettlement rechecked = await expiringDelivery.WaitForSettlementAsync(time, TestContext.CancellationToken);
        Assert.AreEqual(SettlementKind.LeaseExpired, rechecked.Kind);
    }

    [TestMethod]
    public async Task PendingDeliveryTrySetAckAndNackPropagateDomainPayloads()
    {
        var time = new ManualTimeProvider(new DateTimeOffset(2026, 12, 7, 8, 0, 0, TimeSpan.Zero));
        DateTimeOffset expiry = time.GetUtcNow().AddSeconds(10);

        var ackDelivery = new PendingDelivery(expiry, expiry.AddSeconds(20));
        var ackPayload = new DeliveryAckPayload(
            DeliveryId: "del-ack-1",
            DownstreamSends: [new DownstreamSendItem("billing", "cust-1", new byte[] { 1, 2 })],
            DownstreamPublishes: [new DownstreamPublishItem(["urn:message:orders:v1"], null, new byte[] { 3 }, Envelope: null)],
            ResponseEnvelopeJsonUtf8: new byte[] { 4, 5 });
        ackDelivery.TrySetAck(ackPayload);

        DeliverySettlement ackResult = await ackDelivery.WaitForSettlementAsync(time, TestContext.CancellationToken);
        Assert.AreEqual(SettlementKind.Ack, ackResult.Kind);
        Assert.AreSame(ackPayload, ackResult.Ack);

        var nackDelivery = new PendingDelivery(expiry, expiry.AddSeconds(20));
        var nackPayload = new DeliveryNackPayload(
            DeliveryId: "del-nack-1",
            Action: DeliveryNackAction.DelayedRedelivery,
            ExceptionType: "System.InvalidOperationException",
            FaultMessage: "transient",
            FaultErrorCode: "E_TEMP",
            DelaySeconds: 15,
            RetryAttempts: 2,
            DeadLetterReason: 0,
            StackTrace: string.Empty,
            ClientHostName: "worker-1");
        nackDelivery.TrySetNack(nackPayload);

        DeliverySettlement nackResult = await nackDelivery.WaitForSettlementAsync(time, TestContext.CancellationToken);
        Assert.AreEqual(SettlementKind.Nack, nackResult.Kind);
        Assert.AreSame(nackPayload, nackResult.Nack);
    }

    [TestMethod]
    public void ShouldClearConnectionPoolTargetsOnlyNonDeadlockTransientSqlErrors()
    {
        Assert.IsFalse(SqlTransientErrorDetector.ShouldClearConnectionPool(new InvalidOperationException("app failure")));

        SqlException deadlock = CreateSqlException(SqlTransientErrorDetector.DeadlockErrorNumber, "Deadlock victim");
        SqlException timeout = CreateSqlException(-2, "Execution Timeout Expired");
        SqlException nonTransient = CreateSqlException(547, "FOREIGN KEY constraint violation");

        Assert.IsFalse(SqlTransientErrorDetector.ShouldClearConnectionPool(deadlock), "Deadlocks do not corrupt pooled TCP connections.");
        Assert.IsTrue(SqlTransientErrorDetector.ShouldClearConnectionPool(timeout), "Transient SQL transport/timeout errors should scrub the pool.");
        Assert.IsFalse(SqlTransientErrorDetector.ShouldClearConnectionPool(nonTransient), "Application constraint errors should not scrub the pool.");
    }

    [TestMethod]
    public async Task ReplyEndpointManagerStopPreventsSubsequentLazyInitialization()
    {
        var connectionFactory = new FailingConnectionFactory();
        var transport = new NoOpServiceBrokerTransport();
        IOptions<SqlServerTransportOptions> options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_test_unit;Integrated Security=true;TrustServerCertificate=true;",
            ProvisioningMode = ProvisioningMode.AutoCreate,
        });

        var txFactory = new SqlBrokerTransactionFactory(connectionFactory);
        var dialogPoolStore = new SqlDialogPoolStore(txFactory);
        var subscriptionStore = new SqlSubscriptionStore(txFactory);
        var dynamicReplyStore = new SqlDynamicReplyTopologyStore(txFactory);
        using var dialogPool = new DialogPoolManager(dialogPoolStore, txFactory, transport, options);
        using var subscriptions = new SubscriptionRegistry(subscriptionStore, options);
        var multicast = new MulticastPublishEndpoint(dialogPoolStore, transport, subscriptions, dialogPool, options, new SystemTextJsonMessageSerializer());
        using var engine = new BrokerEngine(
            connectionFactory,
            txFactory,
            new TopologyProvisioner(connectionFactory),
            dialogPool,
            multicast,
            options);
        var serializer = new SystemTextJsonMessageSerializer();
        var systemHandler = new ServiceBrokerSystemMessageHandler(transport);
        var pendingRequests = new PendingRequestRegistry();
        var replyWorker = new ReplyReceiveWorker(
            txFactory,
            transport,
            options,
            serializer,
            systemHandler,
            pendingRequests,
            NullLogger<ReplyReceiveWorker>.Instance);
        using var replyManager = new ReplyEndpointManager(
            engine,
            dynamicReplyStore,
            options,
            replyWorker,
            pendingRequests,
            NullLogger<ReplyEndpointManager>.Instance);
        var requestCoordinator = new RequestReplyCoordinator(
            replyManager,
            engine,
            subscriptions,
            new EndpointRoutingResolver(options),
            txFactory,
            transport,
            options,
            serializer,
            pendingRequests);

        await replyManager.StopAsync(TestContext.CancellationToken);

        await Assert.ThrowsExactlyAsync<OperationCanceledException>(
            () => requestCoordinator.SendRequestAsync("orders", "{}"u8.ToArray(), TimeSpan.FromSeconds(5), TestContext.CancellationToken));
    }

    [TestMethod]
    public void AddServiceBrokerServiceDefersOptionsInvocationAndValidatesStartupConstraints()
    {
        var services = new ServiceCollection();
        int invocations = 0;

        services.AddServiceBrokerService(opt =>
        {
            invocations++;
            opt.ConnectionString = "Server=localhost;Database=sb_test_di;Integrated Security=true;TrustServerCertificate=true;";
            opt.MaxMessageSizeBytes = 2_000_000;
            opt.MaxBatchPayloadBytes = 4_000_000;
        });

        Assert.AreEqual(0, invocations, "AddServiceBrokerService must not eagerly invoke configure during DI registration.");

        using ServiceProvider provider = services.BuildServiceProvider();
        GrpcServiceOptions grpcOptions = provider.GetRequiredService<IOptions<GrpcServiceOptions>>().Value;

        Assert.AreEqual(1, invocations, "Configure callback should execute once through options pipeline.");
        int expectedMax = 4_000_000 + (256 * 1024);
        Assert.AreEqual(expectedMax, grpcOptions.MaxReceiveMessageSize);
        Assert.AreEqual(expectedMax, grpcOptions.MaxSendMessageSize);

        var validator = new SqlServerTransportOptionsValidator();
        Assert.IsTrue(validator.Validate(null, new SqlServerTransportOptions()).Failed);
        Assert.IsTrue(validator.Validate(null, new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_test_di;Integrated Security=true;",
            MaxMessageSizeBytes = 0,
        }).Failed);
        Assert.IsTrue(validator.Validate(null, new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_test_di;Integrated Security=true;",
            DialogPoolSize = 0,
        }).Failed);
        Assert.IsTrue(validator.Validate(null, new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_test_di;Integrated Security=true;",
            DeliveryLeaseTimeout = TimeSpan.Zero,
        }).Failed);
        Assert.IsTrue(validator.Validate(null, new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_test_di;Integrated Security=true;",
            DeliveryLeaseTimeout = TimeSpan.FromSeconds(-1),
        }).Failed);
        Assert.IsTrue(validator.Validate(null, new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_test_di;Integrated Security=true;",
            DeliveryLeaseTimeout = TimeSpan.FromSeconds(30),
            MaxDeliveryLeaseDuration = TimeSpan.FromSeconds(29),
        }).Failed);
        Assert.IsTrue(validator.Validate(null, new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_test_di;Integrated Security=true;",
            ShutdownTimeout = TimeSpan.FromMilliseconds(-1),
        }).Failed);
        Assert.IsTrue(validator.Validate(null, new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_test_di;Integrated Security=true;",
            DeliveryLeaseTimeout = TimeSpan.FromSeconds(30),
            MaxDeliveryLeaseDuration = TimeSpan.FromSeconds(30),
            ShutdownTimeout = TimeSpan.Zero,
        }).Succeeded);
        Assert.IsTrue(validator.Validate(null, new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_test_di;Integrated Security=true;",
        }).Succeeded);
    }

    [TestMethod]
    public async Task TestBenchOrchestratorUsesHttpClientFactoryPerRequestAndAtomicBehaviorUpdates()
    {
        var factory = new CountingHttpClientFactory(
            () => new HttpClient(new StubOverviewHandler()) { BaseAddress = new Uri("http://localhost:5099/") });
        var options = Options.Create(new TestBenchOptions
        {
            SqlConnectionString = "Server=localhost;Database=sb_test_tb;Integrated Security=true;",
            ServiceHttpUrl = "http://localhost:5099",
        });

        await using var orchestrator = new TestBenchClientOrchestrator(
            options,
            new TestBenchSqlInspector(options),
            factory);

        Assert.AreEqual(0, factory.CreateCount, "Constructor must not eagerly retain or mutate a pooled HttpClient.");

        PipelineOverviewDto first = await orchestrator.GetPipelineOverviewAsync(TestContext.CancellationToken);
        PipelineOverviewDto second = await orchestrator.GetPipelineOverviewAsync(TestContext.CancellationToken);

        Assert.AreEqual("sb", first.SchemaName);
        Assert.AreEqual("sb", second.SchemaName);
        Assert.AreEqual(2, factory.CreateCount, "Each management API call should obtain a short-lived HttpClient from IHttpClientFactory.");

        var behavior = new TestBenchClientOrchestrator.DynamicConsumerBehavior(
            "orders",
            new ConfigureConsumerRequest("orders", Behavior: "succeed", ResponsePrefix: "ok:"));

        behavior.Update(new ConfigureConsumerRequest("orders", Behavior: "FAIL-N-TIMES", FailCount: 3, DelayMs: 25, ResponsePrefix: "custom:"));
        Assert.AreEqual("fail-n-times", behavior.Mode);
        Assert.AreEqual(3, behavior.FailCount);
        Assert.AreEqual(25, behavior.DelayMs);
        Assert.AreEqual("custom:", behavior.ResponsePrefix);
    }

    private static SqlException CreateSqlException(int errorNumber, string message)
    {
        ConstructorInfo? errorCtor = typeof(SqlError)
            .GetConstructors(BindingFlags.Instance | BindingFlags.NonPublic)
            .FirstOrDefault(c => c.GetParameters().Length >= 7 && c.GetParameters()[0].ParameterType == typeof(int));
        Assert.IsNotNull(errorCtor, "Expected internal SqlError constructor.");

        ParameterInfo[] parameters = errorCtor.GetParameters();
        var args = new object?[parameters.Length];
        args[0] = errorNumber;
        args[1] = (byte)0;
        args[2] = (byte)16;
        args[3] = "localhost";
        args[4] = message;
        args[5] = "proc";
        args[6] = 1;
        for (int i = 7; i < parameters.Length; i++)
        {
            args[i] = parameters[i].ParameterType.IsValueType
                ? Activator.CreateInstance(parameters[i].ParameterType)
                : null;
        }

        var sqlError = (SqlError)errorCtor.Invoke(args);

        ConstructorInfo collectionCtor = typeof(SqlErrorCollection)
            .GetConstructor(BindingFlags.Instance | BindingFlags.NonPublic, null, Type.EmptyTypes, null)!;
        var collection = (SqlErrorCollection)collectionCtor.Invoke(null);
        MethodInfo addMethod = typeof(SqlErrorCollection).GetMethod("Add", BindingFlags.Instance | BindingFlags.NonPublic)!;
        addMethod.Invoke(collection, [sqlError]);

        MethodInfo createException = typeof(SqlException).GetMethod(
            "CreateException",
            BindingFlags.Static | BindingFlags.NonPublic,
            null,
            [typeof(SqlErrorCollection), typeof(string)],
            null)!;
        return (SqlException)createException.Invoke(null, [collection, "16.0.0"])!;
    }

    private sealed class FailingConnectionFactory : ISqlConnectionFactory
    {
        public ValueTask<SqlConnection> CreateOpenConnectionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromException<SqlConnection>(new InvalidOperationException("Simulated SQL outage."));

        public string DescribeTarget() => "localhost/sb_test_unit";
    }

    private sealed class NoOpServiceBrokerTransport : IServiceBrokerTransport
    {
        public Task<Guid> BeginDialogAsync(
            IBrokerTransactionContext transaction,
            string fromServiceUri,
            string toServiceUri,
            string contractUri,
            bool enableEncryption = false,
            int? lifetimeSeconds = null,
            string? brokerInstanceSpecifier = null,
            Guid? relatedConversationGroupId = null,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(Guid.NewGuid());

        public Task SendAsync(
            IBrokerTransactionContext transaction,
            Guid conversationHandle,
            string messageTypeUri,
            ReadOnlyMemory<byte> messageBody,
            CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task SendMulticastAsync(
            IBrokerTransactionContext transaction,
            IReadOnlyList<Guid> conversationHandles,
            string messageTypeUri,
            ReadOnlyMemory<byte> messageBody,
            CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(
            IBrokerTransactionContext transaction,
            string schemaName,
            string queueName,
            int batchSize,
            int waitTimeoutMs,
            CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<ReceivedBrokerMessage>>([]);

        public Task EndConversationAsync(
            IBrokerTransactionContext transaction,
            Guid conversationHandle,
            int? errorCode = null,
            string? errorDescription = null,
            CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task BeginConversationTimerAsync(
            IBrokerTransactionContext transaction,
            Guid conversationHandle,
            int timeoutSeconds,
            CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class CountingHttpClientFactory(Func<HttpClient> factory) : IHttpClientFactory
    {
        private int _createCount;

        public int CreateCount => Volatile.Read(ref _createCount);

        public HttpClient CreateClient(string name)
        {
            Interlocked.Increment(ref _createCount);
            return factory();
        }
    }

    private sealed class StubOverviewHandler : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            string json = JsonSerializer.Serialize(new PipelineOverviewDto(
                ServiceInstanceId: "unit-test",
                SqlTarget: "localhost/sb_test_tb",
                SchemaName: "sb",
                GeneratedAtUtc: DateTimeOffset.UtcNow,
                HealthStatus: "Healthy",
                ReadOnlyMode: false,
                PayloadInspectionEnabled: false,
                AllowAdministrativeDialogCleanup: false,
                ActiveGrpcStreams: 0,
                ActiveSqlWorkers: 0,
                RetryQueueDepth: 0,
                BusQueueDepth: 0,
                SchedulerQueueDepth: 0,
                PendingScheduledMessageCount: 0,
                Endpoints: [],
                Subscriptions: [],
                ConnectedClients: [],
                ConversationStates: [],
                TransmissionQueueErrors: []));

            return Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StringContent(json, Encoding.UTF8, "application/json"),
            });
        }
    }

    private sealed class ManualTimeProvider(DateTimeOffset startUtc) : TimeProvider
    {
        private readonly Lock _lock = new();
        private readonly List<ManualTimer> _timers = [];
        private DateTimeOffset _utcNow = startUtc;

        public override DateTimeOffset GetUtcNow()
        {
            lock (_lock)
            {
                return _utcNow;
            }
        }

        public void Advance(TimeSpan delta)
        {
            List<ManualTimer> toFire;
            lock (_lock)
            {
                _utcNow = _utcNow.Add(delta);
                toFire = _timers.Where(t => t.DueAt.HasValue && t.DueAt.Value <= _utcNow).ToList();
                foreach (ManualTimer timer in toFire)
                {
                    timer.ClearSchedule();
                }
            }

            foreach (ManualTimer timer in toFire)
            {
                timer.Invoke();
            }
        }

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = new ManualTimer(this, callback, state);
            timer.Change(dueTime, period);
            lock (_lock)
            {
                _timers.Add(timer);
            }

            return timer;
        }

        private void RemoveTimer(ManualTimer timer)
        {
            lock (_lock)
            {
                _timers.Remove(timer);
            }
        }

        private sealed class ManualTimer(ManualTimeProvider owner, TimerCallback callback, object? state) : ITimer
        {
            private bool _disposed;

            public DateTimeOffset? DueAt { get; private set; }

            public bool Change(TimeSpan dueTime, TimeSpan period)
            {
                lock (owner._lock)
                {
                    if (_disposed)
                    {
                        return false;
                    }

                    DueAt = dueTime == Timeout.InfiniteTimeSpan ? null : owner._utcNow.Add(dueTime);
                    return true;
                }
            }

            public void ClearSchedule() => DueAt = null;

            public void Invoke() => callback(state);

            public void Dispose()
            {
                lock (owner._lock)
                {
                    _disposed = true;
                    DueAt = null;
                }

                owner.RemoveTimer(this);
            }

            public ValueTask DisposeAsync()
            {
                Dispose();
                return ValueTask.CompletedTask;
            }
        }
    }
}
