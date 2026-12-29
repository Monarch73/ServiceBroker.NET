using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Health;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Health;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Phase 10 unit tests (<c>UT-09</c>) verifying OpenTelemetry W3C <c>traceparent</c>/<c>tracestate</c> propagation,
/// Messaging Semantic Convention tags, <c>Meter("ServiceBroker.Net")</c> instruments, sensitive data redaction,
/// <c>LogMessagePayloads</c> default-false warning, and Client/Service health checks
/// (<c>FR-040</c>, <c>FR-041</c>, <c>FR-042</c>, <c>NFR-011</c>, <c>NFR-014</c>).
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class Phase10ObservabilityUnitTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task W3cTraceContextPropagatesFromProducerToConsumerWithOtelTagsAndZeroPayloadLeakage()
    {
        // UT-09: FR-040, NFR-011, NFR-014
        const string sensitivePayload = "SUPER-SECRET-PII-CARD-4111-9999";

        var capturedActivities = new ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = static source => string.Equals(source.Name, ServiceBrokerDiagnostics.ActivitySourceName, StringComparison.Ordinal),
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = capturedActivities.Enqueue,
        };
        ActivitySource.AddActivityListener(listener);

        var transport = new CapturingBrokerGrpcTransport();
        var logCapture = new CaptureLoggerProvider();

        var services = new ServiceCollection();
        services.AddLogging(logging =>
        {
            logging.SetMinimumLevel(LogLevel.Trace);
            logging.AddProvider(logCapture);
        });
        services.AddSingleton<IBrokerGrpcTransport>(transport);
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = new Uri("http://localhost:5001");
                opt.ApplicationName = "ut-obs-app";
            });
            cfg.ReceiveEndpoint("obs-orders", ep => ep.ConfigureConsumer<ObsTestConsumer>());
        });

        await using ServiceProvider sp = services.BuildServiceProvider();
        IBus bus = sp.GetRequiredService<IBus>();
        ISendEndpoint endpoint = await bus.GetSendEndpointAsync("obs-orders", TestContext.CancellationToken);

        await endpoint.SendAsync(new ObsTestCommand(sensitivePayload), TestContext.CancellationToken);

        Assert.HasCount(1, transport.SentMessages);
        OutgoingTransportMessage sent = transport.SentMessages[0];

        // Deserialize envelope and verify W3C traceparent was injected
        IMessageSerializer serializer = sp.GetRequiredService<IMessageSerializer>();
        MessageEnvelope envelope = serializer.DeserializeEnvelope(sent.EnvelopeJsonUtf8);
        Assert.IsTrue(envelope.Headers.TryGetValue(ServiceBrokerHeaders.TraceParent, out string? traceParent));
        Assert.IsFalse(string.IsNullOrWhiteSpace(traceParent));

        // Dispatch message to consumer and verify linked Consumer Activity
        ClientConfigurationSnapshot snapshot = sp.GetRequiredService<ClientConfigurationSnapshot>();
        MessageDispatcher dispatcher = sp.GetRequiredService<MessageDispatcher>();
        var delivery = new ReceivedClientDelivery(
            "del-obs-1",
            sent.EnvelopeJsonUtf8,
            new ServiceBrokerReceiveInfo(
                "del-obs-1",
                Guid.NewGuid(),
                Guid.NewGuid(),
                1,
                "//servicebroker.net/services/obs-orders",
                "//servicebroker.net/v1/contracts/messaging",
                0,
                0,
                DateTimeOffset.UtcNow.AddSeconds(30)),
            ExpectsResponse: false);

        DeliverySettlementRequest settlement = await dispatcher.DispatchAsync(snapshot.Endpoints[0], delivery, TestContext.CancellationToken);
        Assert.IsTrue(settlement.IsAck);

        List<Activity> activities = [.. capturedActivities];
        Activity producer = activities.First(static a => a.Kind == ActivityKind.Producer && a.OperationName == "send obs-orders");
        Activity consumer = activities.First(static a => a.Kind == ActivityKind.Consumer && a.OperationName == "process obs-orders");

        Assert.AreEqual(producer.Id, traceParent);
        Assert.AreEqual(producer.TraceId, consumer.TraceId, "Consumer Activity must share Producer TraceId (NFR-014).");
        Assert.AreEqual(producer.Id, consumer.ParentId, "Consumer Activity.ParentId must link directly to Producer Activity.Id (NFR-014).");

        // Verify OTel Messaging Semantic Convention tags
        Assert.AreEqual(ServiceBrokerDiagnostics.MessagingSystem, producer.GetTagItem(ServiceBrokerDiagnostics.Tags.MessagingSystem));
        Assert.AreEqual("send", producer.GetTagItem(ServiceBrokerDiagnostics.Tags.MessagingOperationType));
        Assert.AreEqual("obs-orders", producer.GetTagItem(ServiceBrokerDiagnostics.Tags.MessagingDestinationName));
        Assert.AreEqual(envelope.MessageId.ToString("D"), producer.GetTagItem(ServiceBrokerDiagnostics.Tags.MessagingMessageId));

        Assert.AreEqual(ServiceBrokerDiagnostics.MessagingSystem, consumer.GetTagItem(ServiceBrokerDiagnostics.Tags.MessagingSystem));
        Assert.AreEqual("process", consumer.GetTagItem(ServiceBrokerDiagnostics.Tags.MessagingOperationType));
        Assert.AreEqual("obs-orders", consumer.GetTagItem(ServiceBrokerDiagnostics.Tags.MessagingDestinationName));
        Assert.AreEqual(envelope.MessageId.ToString("D"), consumer.GetTagItem(ServiceBrokerDiagnostics.Tags.MessagingMessageId));
        Assert.IsNotNull(consumer.GetTagItem(ServiceBrokerDiagnostics.Tags.MessagingConversationId));

        // Verify ZERO payload leakage in any Activity tag, event, or log entry (NFR-011)
        foreach (Activity act in activities)
        {
            foreach (KeyValuePair<string, object?> tag in act.TagObjects)
            {
                Assert.IsFalse(
                    tag.Value?.ToString()?.Contains(sensitivePayload, StringComparison.Ordinal) == true,
                    $"Sensitive payload leaked into Activity tag '{tag.Key}' (NFR-011).");
            }
        }

        foreach ((_, _, string logMessage) in logCapture.Entries)
        {
            Assert.IsFalse(
                logMessage.Contains(sensitivePayload, StringComparison.Ordinal),
                "Sensitive payload leaked into framework log message by default (NFR-011).");
        }
    }

    [TestMethod]
    public void ServiceBrokerMetricsEmitsAllCountersUpDownCountersAndHistograms()
    {
        // UT-09: FR-040
        var recordedInstruments = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);

        using var meterListener = new MeterListener();
        meterListener.InstrumentPublished = static (instrument, listener) =>
        {
            if (string.Equals(instrument.Meter.Name, ServiceBrokerMetrics.MeterName, StringComparison.Ordinal))
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        meterListener.SetMeasurementEventCallback<long>((instrument, _, _, _) =>
            recordedInstruments.AddOrUpdate(instrument.Name, 1, static (_, c) => c + 1));
        meterListener.SetMeasurementEventCallback<double>((instrument, _, _, _) =>
            recordedInstruments.AddOrUpdate(instrument.Name, 1, static (_, c) => c + 1));
        meterListener.SetMeasurementEventCallback<int>((instrument, _, _, _) =>
            recordedInstruments.AddOrUpdate(instrument.Name, 1, static (_, c) => c + 1));
        meterListener.Start();

        ServiceBrokerMetrics.RecordMessageSent("orders", "client");
        ServiceBrokerMetrics.RecordMessagePublished("urn:message:ut:evt:v1", "client");
        ServiceBrokerMetrics.RecordPublishUnsubscribed("urn:message:ut:evt:v1");
        ServiceBrokerMetrics.RecordMessageReceived("orders", "service");
        ServiceBrokerMetrics.RecordMessageConsumed("orders", "ack", 4.5);
        ServiceBrokerMetrics.RecordMessageRetried("orders", "immediate");
        ServiceBrokerMetrics.RecordMessageDeadLettered("orders", DeadLetterReason.RetryExhausted);
        ServiceBrokerMetrics.RecordQueueDisabled("orders");
        ServiceBrokerMetrics.RecordDialogError("//servicebroker.net/services/orders");
        ServiceBrokerMetrics.RecordPoisonQuarantined("orders");
        ServiceBrokerMetrics.RecordLeaseExpired("orders");
        ServiceBrokerMetrics.AdjustActiveGrpcStreams("orders", "service", +1);
        ServiceBrokerMetrics.AdjustActiveGrpcStreams("orders", "service", -1);
        ServiceBrokerMetrics.AdjustActiveSqlWorkers("orders", +1);
        ServiceBrokerMetrics.AdjustActiveSqlWorkers("orders", -1);
        ServiceBrokerMetrics.RecordSqlReceiveBatchSize("orders", 5);

        Assert.IsTrue(recordedInstruments.ContainsKey("servicebroker.messages.sent"));
        Assert.IsTrue(recordedInstruments.ContainsKey("servicebroker.messages.published"));
        Assert.IsTrue(recordedInstruments.ContainsKey("servicebroker.publish.unsubscribed"));
        Assert.IsTrue(recordedInstruments.ContainsKey("servicebroker.messages.received"));
        Assert.IsTrue(recordedInstruments.ContainsKey("servicebroker.messages.consumed"));
        Assert.IsTrue(recordedInstruments.ContainsKey("servicebroker.message.process.duration"));
        Assert.IsTrue(recordedInstruments.ContainsKey("servicebroker.messages.retried"));
        Assert.IsTrue(recordedInstruments.ContainsKey("servicebroker.messages.dead_lettered"));
        Assert.IsTrue(recordedInstruments.ContainsKey("servicebroker.queue.disabled"));
        Assert.IsTrue(recordedInstruments.ContainsKey("servicebroker.dialog.errors"));
        Assert.IsTrue(recordedInstruments.ContainsKey("servicebroker.poison.quarantined"));
        Assert.IsTrue(recordedInstruments.ContainsKey("servicebroker.leases.expired"));
        Assert.IsTrue(recordedInstruments.ContainsKey("servicebroker.grpc.streams.active"));
        Assert.IsTrue(recordedInstruments.ContainsKey("servicebroker.sql.workers.active"));
        Assert.IsTrue(recordedInstruments.ContainsKey("servicebroker.sql.receive.batch_size"));
    }

    [TestMethod]
    public void SensitiveDataRedactorScrubsPasswordsTokensAndUriCredentials()
    {
        // UT-09: NFR-011
        string scrubbedSql = SensitiveDataRedactor.ScrubSecrets(
            "Server=sql.internal;Database=Orders;User Id=sa;Password=SuperSecret!123;Encrypt=True");
        Assert.IsFalse(scrubbedSql.Contains("SuperSecret!123", StringComparison.Ordinal));
        Assert.Contains("Password=[REDACTED]", scrubbedSql, StringComparison.Ordinal);

        string scrubbedBearer = SensitiveDataRedactor.ScrubSecrets("Authorization: Bearer eyJhbGciOiJIUzI1NiJ9.secretpayload");
        Assert.IsFalse(scrubbedBearer.Contains("eyJhbGciOiJIUzI1NiJ9", StringComparison.Ordinal));
        Assert.Contains("Bearer [REDACTED]", scrubbedBearer, StringComparison.Ordinal);

        string scrubbedUri = SensitiveDataRedactor.SanitizeUri(new Uri("https://admin:MySecretPass@broker.internal:5001/grpc?apikey=xyz"));
        Assert.IsFalse(scrubbedUri.Contains("MySecretPass", StringComparison.Ordinal));
        Assert.IsFalse(scrubbedUri.Contains("apikey=xyz", StringComparison.Ordinal));
        Assert.AreEqual("https://broker.internal:5001/grpc", scrubbedUri);

        string redactedConn = SqlConnectionFactory.RedactConnectionString(
            "Server=tcp:db.prod.local,1433;Initial Catalog=BrokerDb;User ID=svc;Password=UltraSecret99;Encrypt=True");
        Assert.IsFalse(redactedConn.Contains("UltraSecret99", StringComparison.Ordinal));
        Assert.AreEqual("tcp:db.prod.local,1433/BrokerDb", redactedConn);
    }

    [TestMethod]
    public async Task PayloadLoggingDefaultsFalseAndEmitsStartupWarningWhenOptedIn()
    {
        // UT-09: NFR-011, FR-041
        Assert.IsFalse(new ServiceBrokerClientOptions().LogMessagePayloads, "Client LogMessagePayloads must default to false.");
        Assert.IsFalse(new SqlServerTransportOptions().LogMessagePayloads, "Service LogMessagePayloads must default to false.");

        var logCapture = new CaptureLoggerProvider();
        var transport = new CapturingBrokerGrpcTransport();

        var services = new ServiceCollection();
        services.AddLogging(logging =>
        {
            logging.SetMinimumLevel(LogLevel.Information);
            logging.AddProvider(logCapture);
        });
        services.AddSingleton<IBrokerGrpcTransport>(transport);
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = new Uri("http://localhost:5001");
                opt.ApplicationName = "ut-payload-warn";
                opt.LogMessagePayloads = true;
            });
        });

        await using ServiceProvider sp = services.BuildServiceProvider();
        ServiceBrokerClientHostedService hosted = sp.GetServices<IHostedService>().OfType<ServiceBrokerClientHostedService>().Single();
        await hosted.StartAsync(TestContext.CancellationToken);
        await hosted.StopAsync(TestContext.CancellationToken);

        Assert.IsTrue(
            logCapture.Entries.Any(static e => e.Level == LogLevel.Warning && e.EventId == 1011),
            "Enabling LogMessagePayloads must emit a startup Warning (EventId 1011, NFR-011).");
        Assert.IsTrue(
            logCapture.Entries.Any(static e => e.Level == LogLevel.Information && e.EventId == 1001),
            "Starting client must emit EventId 1001 (BusStarted).");
    }

    [TestMethod]
    public async Task ClientHealthCheckReportsHealthyWhenConnectedAndUnhealthyWhenStoppedOrDisconnected()
    {
        // UT-09: FR-042, NFR-011
        var transport = new CapturingBrokerGrpcTransport();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IBrokerGrpcTransport>(transport);
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = new Uri("http://user:SecretToken@broker.local:5001");
                opt.ApplicationName = "ut-client-hc";
            });
            cfg.ReceiveEndpoint("hc-orders", ep => ep.ConfigureConsumer<ObsTestConsumer>());
        });
        services.AddHealthChecks().AddServiceBrokerClientHealthCheck();

        await using ServiceProvider sp = services.BuildServiceProvider();
        HealthCheckService healthCheckService = sp.GetRequiredService<HealthCheckService>();
        ServiceBrokerClientHostedService hosted = sp.GetServices<IHostedService>().OfType<ServiceBrokerClientHostedService>().Single();

        // Before StartAsync -> streams are Stopped -> Unhealthy
        HealthReport beforeStart = await healthCheckService.CheckHealthAsync(TestContext.CancellationToken);
        Assert.AreEqual(HealthStatus.Unhealthy, beforeStart.Status);
        HealthReportEntry beforeEntry = beforeStart.Entries["servicebroker-client"];
        Assert.IsFalse(beforeEntry.Description?.Contains("SecretToken", StringComparison.Ordinal) == true);
        Assert.IsFalse(beforeEntry.Data["serviceAddress"]?.ToString()?.Contains("SecretToken", StringComparison.Ordinal) == true);

        // After StartAsync -> connected -> Healthy
        await hosted.StartAsync(TestContext.CancellationToken);
        try
        {
            HealthReport connected = await healthCheckService.CheckHealthAsync(TestContext.CancellationToken);
            Assert.AreEqual(HealthStatus.Healthy, connected.Status);
        }
        finally
        {
            await hosted.StopAsync(TestContext.CancellationToken);
        }

        // After StopAsync -> Stopped -> Unhealthy
        HealthReport afterStop = await healthCheckService.CheckHealthAsync(TestContext.CancellationToken);
        Assert.AreEqual(HealthStatus.Unhealthy, afterStop.Status);
    }

    [TestMethod]
    public async Task ServiceHealthCheckReturnsUnhealthyWithoutLeakingPasswordAndWhenStopping()
    {
        // UT-09: FR-042, NFR-011
        const string secretPassword = "MyUltraSecretSqlPassword99!";
        var failingFactory = new FailingSecretSqlConnectionFactory(secretPassword);
        var opts = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = $"Server=unreachable.local;Database=BrokerDb;User Id=sa;Password={secretPassword};",
            SchemaName = "sb",
        });
        var transport = new NoOpSqlTransport();
        var txFactory = new SqlBrokerTransactionFactory(failingFactory);
        var dialogPoolStore = new SqlDialogPoolStore(txFactory);
        var subscriptionStore = new SqlSubscriptionStore(txFactory);
        var delayedRetryStore = new SqlDelayedRetryStore();
        var provisioner = new TopologyProvisioner(failingFactory);
        using var dialogPool = new DialogPoolManager(dialogPoolStore, txFactory, transport, opts);
        using var subscriptions = new SubscriptionRegistry(subscriptionStore, opts);
        var multicast = new MulticastPublishEndpoint(dialogPoolStore, transport, subscriptions, dialogPool, opts, new SystemTextJsonMessageSerializer());
        using var engine = new BrokerEngine(failingFactory, txFactory, provisioner, dialogPool, multicast, opts);
        var lifetime = new FakeHostApplicationLifetime();
        using var pipelineState = new ReceivePipelineState(opts);

        var catalogStore = new SqlBrokerCatalogStore(failingFactory);
        var healthCheck = new ServiceBrokerHealthCheck(engine, catalogStore, pipelineState, lifetime);

        // 1. Failing SQL connection -> Unhealthy with zero password leakage
        HealthCheckResult failed = await healthCheck.CheckHealthAsync(new HealthCheckContext(), TestContext.CancellationToken);
        Assert.AreEqual(HealthStatus.Unhealthy, failed.Status);
        Assert.IsFalse(failed.Description?.Contains(secretPassword, StringComparison.Ordinal) == true, "SQL password leaked in HealthCheckResult.Description (NFR-011).");
        foreach (KeyValuePair<string, object> kvp in failed.Data)
        {
            Assert.IsFalse(kvp.Value?.ToString()?.Contains(secretPassword, StringComparison.Ordinal) == true, $"SQL password leaked in HealthCheckResult.Data['{kvp.Key}'] (NFR-011).");
        }

        // 2. Host ApplicationStopping -> Unhealthy immediately without opening SQL
        lifetime.TriggerStopping();
        HealthCheckResult stopping = await healthCheck.CheckHealthAsync(new HealthCheckContext(), TestContext.CancellationToken);
        Assert.AreEqual(HealthStatus.Unhealthy, stopping.Status);
        Assert.Contains("shutting down", stopping.Description ?? string.Empty, StringComparison.OrdinalIgnoreCase);
    }

    [MessageType("urn:message:ut10:obs-test-command:v1")]
    private sealed record ObsTestCommand(string SecretValue);

    private sealed class ObsTestConsumer : IConsumer<ObsTestCommand>
    {
        public Task ConsumeAsync(ConsumeContext<ObsTestCommand> context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class CaptureLoggerProvider : ILoggerProvider
    {
        public ConcurrentQueue<(LogLevel Level, int EventId, string Message)> Entries { get; } = new();
        public ILogger CreateLogger(string categoryName) => new CaptureLogger(Entries);
        public void Dispose() { }

        private sealed class CaptureLogger(ConcurrentQueue<(LogLevel, int, string)> entries) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => true;
            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
                entries.Enqueue((logLevel, eventId.Id, formatter(state, exception)));
        }
    }

    private sealed class CapturingBrokerGrpcTransport : IBrokerGrpcTransport
    {
        public List<OutgoingTransportMessage> SentMessages { get; } = [];

        public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.FromResult(false);
        public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendAsync(OutgoingTransportMessage message, CancellationToken cancellationToken)
        {
            SentMessages.Add(message);
            return Task.CompletedTask;
        }
        public Task SendBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken)
        {
            SentMessages.AddRange(messages);
            return Task.CompletedTask;
        }
        public Task<int> PublishAsync(OutgoingTransportMessage message, CancellationToken cancellationToken)
        {
            SentMessages.Add(message);
            return Task.FromResult(1);
        }
        public Task PublishBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken)
        {
            SentMessages.AddRange(messages);
            return Task.CompletedTask;
        }
        public Task<ScheduledTransportResult> ScheduleMessageAsync(ScheduledTransportMessage message, CancellationToken cancellationToken) =>
            throw new NotSupportedException();
        public Task<bool> CancelScheduledMessageAsync(Guid tokenId, CancellationToken cancellationToken) =>
            throw new NotSupportedException();
        public Task<RecurringScheduleTransportHandle> UpsertRecurringScheduleAsync(RecurringScheduleTransportRequest request, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportActionResult> PauseRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportActionResult> ResumeRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportTriggerResult> TriggerRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<bool> DeleteRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<BrokerRequestTransportResponse> RequestAsync(string? destinationEndpoint, Guid requestMessageId, ReadOnlyMemory<byte> requestEnvelopeJsonUtf8, TimeSpan timeout, CancellationToken cancellationToken) =>
            throw new NotSupportedException();
        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default) =>
            Task.FromResult<IBrokerConsumeStream>(new IdleFakeConsumeStream());
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class IdleFakeConsumeStream : IBrokerConsumeStream
    {
        public async IAsyncEnumerable<ConsumeServerEvent> ReadEventsAsync([System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
        {
            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            }
            catch (OperationCanceledException)
            {
            }

            yield break;
        }

        public Task SendSettlementAsync(DeliverySettlementRequest settlement, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task GrantCreditsAsync(int additionalCredits, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendHeartbeatAsync(string deliveryId, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendDrainAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        public Task CompleteRequestsAsync(CancellationToken cancellationToken) => Task.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class FailingSecretSqlConnectionFactory(string secretPassword) : ISqlConnectionFactory
    {
        public ValueTask<Microsoft.Data.SqlClient.SqlConnection> CreateOpenConnectionAsync(CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException($"Simulated login failure for connection Password={secretPassword};Server=unreachable.local");

        public string DescribeTarget() => "unreachable.local/BrokerDb";
    }

    private sealed class NoOpSqlTransport : IServiceBrokerTransport
    {
        public Task<Guid> BeginDialogAsync(IBrokerTransactionContext transaction, string initiatorServiceUri, string targetServiceUri, string contractUri, bool encryption = false, int? lifetimeSeconds = null, string? targetBrokerInstance = null, Guid? relatedConversationGroupId = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(Guid.NewGuid());
        public Task SendAsync(IBrokerTransactionContext transaction, Guid conversationHandle, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task SendMulticastAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(IBrokerTransactionContext transaction, string schemaName, string queueName, int batchSize = 1, int waitTimeoutMs = 5_000, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<ReceivedBrokerMessage>>([]);
        public Task EndConversationAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int? errorCode = null, string? errorDescription = null, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task BeginConversationTimerAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int timeoutSeconds, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class FakeHostApplicationLifetime : IHostApplicationLifetime, IDisposable
    {
        private readonly CancellationTokenSource _stopping = new();
        public CancellationToken ApplicationStarted => CancellationToken.None;
        public CancellationToken ApplicationStopping => _stopping.Token;
        public CancellationToken ApplicationStopped => CancellationToken.None;
        public void StopApplication() => _stopping.Cancel();
        public void TriggerStopping() => _stopping.Cancel();
        public void Dispose() => _stopping.Dispose();
    }
}
