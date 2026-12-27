using System.Text;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Management;
using ServiceBroker.Net.TestBench.Configuration;
using ServiceBroker.Net.TestBench.Services;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Regression unit tests for Security &amp; Redaction Major items #1–#5 in <c>docs/todo.md</c>:
/// - Major #1: DLQ fault metadata scrubbing/truncation &amp; DLQ summary header redaction
/// - Major #2: Quoted/JSON/Basic secret redaction &amp; deserialization fault scrubbing
/// - Major #3: Reserved <c>sb-*</c> header protection &amp; envelope header key validation
/// - Major #5: TestBench invalid connection string redaction.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class SecurityAndRedactionMajorUnitTests
{
    private static readonly JsonSerializerOptions DlqJsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        Converters = { new System.Text.Json.Serialization.JsonStringEnumConverter(JsonNamingPolicy.CamelCase) },
    };

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public void DeadLetterRouterSanitizesTruncatesAndScrubsFaultMetadataAndHeaders()
    {
        string longSecretMessage = "SQL failed Password=\"My;Secret123\" " + new string('X', 2_500);
        var rawFault = new FaultMetadata(
            ExceptionType: "System.InvalidOperationException",
            Message: longSecretMessage,
            StackTrace: "at Repo(Bearer eyJhbGciOiJIUzI1NiJ9.secret)\n   at Handler()",
            RetryAttempts: 2,
            RedeliveryAttempts: 1,
            HostName: "worker-1");

        FaultMetadata sanitized = DeadLetterRouter.SanitizeFaultMetadata(rawFault);
        Assert.IsLessThanOrEqualTo(2_048, sanitized.Message.Length, "Fault message must be truncated to <= 2,048 characters.");
        Assert.DoesNotContain("My;Secret123", sanitized.Message, StringComparison.Ordinal);
        Assert.Contains("Password=[REDACTED]", sanitized.Message, StringComparison.Ordinal);
        Assert.IsNotNull(sanitized.StackTrace);
        Assert.DoesNotContain("eyJhbGciOiJIUzI1NiJ9", sanitized.StackTrace, StringComparison.Ordinal);
        Assert.Contains("Bearer [REDACTED]", sanitized.StackTrace, StringComparison.Ordinal);

        using JsonDocument doc = JsonDocument.Parse("""{"id":1}""");
        var envelope = new MessageEnvelope
        {
            MessageId = Guid.CreateVersion7(),
            MessageType = "urn:message:sec:order:v1",
            MessageTypes = ["urn:message:sec:order:v1"],
            SentAt = DateTimeOffset.UtcNow,
            SourceService = "api",
            Payload = doc.RootElement.Clone(),
        };

        MessageEnvelope enriched = DeadLetterRouter.EnrichEnvelopeWithFaultHeaders(
            envelope,
            "orders",
            sanitized,
            DateTimeOffset.UtcNow);

        Assert.IsLessThanOrEqualTo(2_048, enriched.Headers[ServiceBrokerHeaders.FaultMessage].Length);
        Assert.DoesNotContain("My;Secret123", enriched.Headers[ServiceBrokerHeaders.FaultMessage], StringComparison.Ordinal);
        Assert.DoesNotContain("eyJhbGciOiJIUzI1NiJ9", enriched.Headers[ServiceBrokerHeaders.FaultStackTrace], StringComparison.Ordinal);
    }

    [TestMethod]
    public void MapDeadLetterToSummaryDtoScrubsAndRedactsSensitiveHeaders()
    {
        using JsonDocument doc = JsonDocument.Parse("""{"card":"4111"}""");
        var envelope = new MessageEnvelope
        {
            MessageId = Guid.CreateVersion7(),
            MessageType = "urn:message:sec:payment:v1",
            MessageTypes = ["urn:message:sec:payment:v1"],
            SentAt = DateTimeOffset.UtcNow,
            SourceService = "checkout",
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                ["Authorization"] = "Basic dXNlcjpzZWNyZXQ=",
                ["X-Api-Key"] = "super-api-key-123",
                ["Cookie"] = "session=secret-cookie",
                [ServiceBrokerHeaders.FaultMessage] = "Connection failed: Pwd='Sql;Secret!'",
                [ServiceBrokerHeaders.FaultStackTrace] = "at Foo(Password=\"TopSecret\")",
                ["x-tenant"] = "tenant-42",
            },
            Payload = doc.RootElement.Clone(),
        };

        var dlq = new DeadLetterEnvelope(
            DlqVersion: "1.0",
            DeadLetteredAt: DateTimeOffset.UtcNow,
            Reason: DeadLetterReason.RetryExhausted,
            OriginalEndpoint: "payments",
            OriginalService: "//servicebroker.net/services/payments",
            OriginalConversationHandle: Guid.NewGuid(),
            OriginalMessageSequenceNumber: 5,
            Fault: new FaultMetadata("InvalidOperationException", "Failed Password='abc;def'", null, 1, 0, "node-1"),
            OriginalEnvelope: envelope,
            RawBodyBase64: null);

        byte[] dlqBytes = JsonSerializer.SerializeToUtf8Bytes(dlq, DlqJsonOptions);

        // includePayload = false: sensitive header keys redacted, values scrubbed
        DeadLetterSummaryDto redacted = DeadLetterManagementService.MapDeadLetterToSummaryDto(
            Guid.NewGuid(),
            1,
            dlqBytes,
            includePayload: false,
            fallbackEndpoint: "payments");

        Assert.IsNotNull(redacted.Headers);
        Assert.AreEqual("[REDACTED]", redacted.Headers["Authorization"]);
        Assert.AreEqual("[REDACTED]", redacted.Headers["X-Api-Key"]);
        Assert.AreEqual("[REDACTED]", redacted.Headers["Cookie"]);
        Assert.AreEqual("[REDACTED]", redacted.Headers[ServiceBrokerHeaders.FaultStackTrace]);
        Assert.DoesNotContain("Sql;Secret!", redacted.Headers[ServiceBrokerHeaders.FaultMessage], StringComparison.Ordinal);
        Assert.Contains("Pwd=[REDACTED]", redacted.Headers[ServiceBrokerHeaders.FaultMessage], StringComparison.Ordinal);
        Assert.AreEqual("tenant-42", redacted.Headers["x-tenant"]);

        // includePayload = true: header values still scrubbed of inline secrets
        DeadLetterSummaryDto inspected = DeadLetterManagementService.MapDeadLetterToSummaryDto(
            Guid.NewGuid(),
            1,
            dlqBytes,
            includePayload: true,
            fallbackEndpoint: "payments");

        Assert.IsNotNull(inspected.Headers);
        Assert.DoesNotContain("dXNlcjpzZWNyZXQ=", inspected.Headers["Authorization"], StringComparison.Ordinal);
        Assert.Contains("Basic [REDACTED]", inspected.Headers["Authorization"], StringComparison.Ordinal);
        Assert.DoesNotContain("TopSecret", inspected.Headers[ServiceBrokerHeaders.FaultStackTrace], StringComparison.Ordinal);
    }

    [TestMethod]
    public void SensitiveDataRedactorScrubsQuotedJsonAndBasicSecrets()
    {
        string doubleQuoted = SensitiveDataRedactor.ScrubSecrets("Server=db;Password=\"My Secret;Pass\";Encrypt=True");
        Assert.DoesNotContain("My Secret;Pass", doubleQuoted, StringComparison.Ordinal);
        Assert.Contains("Password=[REDACTED]", doubleQuoted, StringComparison.Ordinal);

        string singleQuoted = SensitiveDataRedactor.ScrubSecrets("Server=db;Pwd='a;b c';TrustServerCertificate=True");
        Assert.DoesNotContain("a;b c", singleQuoted, StringComparison.Ordinal);
        Assert.Contains("Pwd=[REDACTED]", singleQuoted, StringComparison.Ordinal);

        string basicAuth = SensitiveDataRedactor.ScrubSecrets("Authorization: Basic QWxhZGRpbjpvcGVuIHNlc2FtZQ==");
        Assert.DoesNotContain("QWxhZGRpbjpvcGVuIHNlc2FtZQ==", basicAuth, StringComparison.Ordinal);
        Assert.Contains("Basic [REDACTED]", basicAuth, StringComparison.Ordinal);

        string jsonSecret = SensitiveDataRedactor.ScrubSecrets("""{"password":"s3cr3t\"val","apiKey":"k-12345","user":"alice"}""");
        Assert.DoesNotContain("s3cr3t", jsonSecret, StringComparison.Ordinal);
        Assert.DoesNotContain("k-12345", jsonSecret, StringComparison.Ordinal);
        Assert.Contains("\"password\":\"[REDACTED]\"", jsonSecret, StringComparison.Ordinal);
        Assert.Contains("\"apiKey\":\"[REDACTED]\"", jsonSecret, StringComparison.Ordinal);
        Assert.Contains("\"user\":\"alice\"", jsonSecret, StringComparison.Ordinal);
    }

    [TestMethod]
    public async Task MessageDispatcherScrubsDeserializationFaultAndOptedInStackTrace()
    {
        var transport = new RecordingTransport();
        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<IBrokerGrpcTransport>(transport);

        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ApplicationName = "sec-dispatcher";
                opt.IncludeStackTraceInDeadLetters = true;
            });
            cfg.ReceiveEndpoint("orders", ep => ep.ConfigureConsumer<SecretThrowingConsumer>());
        });

        await using ServiceProvider sp = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        MessageDispatcher dispatcher = sp.GetRequiredService<MessageDispatcher>();
        ClientConfigurationSnapshot config = sp.GetRequiredService<ClientConfigurationSnapshot>();
        IMessageSerializer serializer = sp.GetRequiredService<IMessageSerializer>();
        MessageTypeRegistry registry = sp.GetRequiredService<MessageTypeRegistry>();

        // 1. Corrupt envelope exceeding size limit / malformed JSON with secret-looking content triggers scrubbed deserialization fault
        var customSerializer = new SecretThrowingSerializer();
        var customDispatcher = new MessageDispatcher(
            sp.GetRequiredService<IServiceScopeFactory>(),
            config,
            registry,
            customSerializer,
            sp.GetRequiredService<MessageUpcasterPipeline>(),
            NullLogger<MessageDispatcher>.Instance);

        var corruptDelivery = new ReceivedClientDelivery(
            "del-corrupt",
            Encoding.UTF8.GetBytes("{}"),
            new ServiceBrokerReceiveInfo("del-corrupt", Guid.NewGuid(), Guid.NewGuid(), 1, "svc", "c", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30)),
            ExpectsResponse: false);

        DeliverySettlementRequest deserSettlement = await customDispatcher.DispatchAsync(
            config.Endpoints[0],
            corruptDelivery,
            TestContext.CancellationToken);

        Assert.IsFalse(deserSettlement.IsAck);
        Assert.AreEqual(DeadLetterReason.DeserializationFailed, deserSettlement.DeadLetterReason);
        Assert.IsNotNull(deserSettlement.FaultMessage);
        Assert.DoesNotContain("RawJsonSecret99", deserSettlement.FaultMessage, StringComparison.Ordinal);
        Assert.Contains("Password=[REDACTED]", deserSettlement.FaultMessage, StringComparison.Ordinal);

        // 2. Consumer exception stack trace is scrubbed when IncludeStackTraceInDeadLetters = true
        ReadOnlyMemory<byte> validBytes = serializer.SerializeEnvelope(
            ((SystemTextJsonMessageSerializer)serializer).CreateEnvelope(new SecCommand("OK"), registry, "caller"));
        var validDelivery = new ReceivedClientDelivery(
            "del-consumer-fail",
            validBytes,
            new ServiceBrokerReceiveInfo("del-consumer-fail", Guid.NewGuid(), Guid.NewGuid(), 2, "svc", "c", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30)),
            ExpectsResponse: false);

        DeliverySettlementRequest consumerSettlement = await dispatcher.DispatchAsync(
            config.Endpoints[0],
            validDelivery,
            TestContext.CancellationToken);

        Assert.IsFalse(consumerSettlement.IsAck);
        Assert.IsNotNull(consumerSettlement.FaultMessage);
        Assert.DoesNotContain("ConsumerSecret77", consumerSettlement.FaultMessage, StringComparison.Ordinal);
    }

    [TestMethod]
    public async Task ReservedSbHeadersAreRejectedFromUserCodeAndHeaderKeysValidated()
    {
        var transport = new RecordingTransport();
        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<IBrokerGrpcTransport>(transport);

        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt => opt.ApplicationName = "sec-headers");
        });

        await using ServiceProvider sp = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        IBus bus = sp.GetRequiredService<IBus>();
        MessageTypeRegistry registry = sp.GetRequiredService<MessageTypeRegistry>();
        var serializer = (SystemTextJsonMessageSerializer)sp.GetRequiredService<IMessageSerializer>();

        // 1. Direct CreateEnvelope rejects sb-* user header and empty key
        var ctxReserved = new SendContext();
        ctxReserved.Headers[ServiceBrokerHeaders.MessageKind] = "fault";
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            serializer.CreateEnvelope(new SecCommand("1"), registry, "app", context: ctxReserved));

        var ctxEmptyKey = new SendContext();
        ctxEmptyKey.Headers["   "] = "val";
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            serializer.CreateEnvelope(new SecCommand("1"), registry, "app", context: ctxEmptyKey));

        // 2. ClientBus SendAsync and PublishAsync reject sb-* user headers
        ISendEndpoint sendEndpoint = await bus.GetSendEndpointAsync("orders", TestContext.CancellationToken);
        await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(() =>
            sendEndpoint.SendAsync(
                new SecCommand("2"),
                ctx => ctx.Headers[ServiceBrokerHeaders.RedeliveryCount] = "99",
                TestContext.CancellationToken));

        await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(() =>
            bus.PublishAsync(
                new SecCommand("3"),
                ctx => ctx.Headers["SB-Fault-Message"] = "spoof",
                TestContext.CancellationToken));

        // 3. ClientRequestClient rejects sb-message-kind overwrite in user callback
        IRequestClient<SecCommand> reqClient = bus.CreateRequestClient<SecCommand>("orders");
        await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(() =>
            reqClient.GetResponseAsync<SecReply>(
                new SecCommand("4"),
                ctx => ctx.Headers[ServiceBrokerHeaders.MessageKind] = "fault",
                cancellationToken: TestContext.CancellationToken));

        // 4. ValidateEnvelope rejects empty and >256-char header keys on wire deserialization
        using JsonDocument doc = JsonDocument.Parse("""{"value":"x"}""");
        var emptyHeaderEnv = new MessageEnvelope
        {
            MessageId = Guid.CreateVersion7(),
            MessageType = "urn:message:sec:cmd:v1",
            SentAt = DateTimeOffset.UtcNow,
            SourceService = "app",
            Headers = new Dictionary<string, string> { [" "] = "bad" },
            Payload = doc.RootElement.Clone(),
        };
        Assert.ThrowsExactly<MessageSerializationException>(() => serializer.SerializeEnvelope(emptyHeaderEnv));

        var longKeyEnv = emptyHeaderEnv with
        {
            Headers = new Dictionary<string, string> { [new string('k', 257)] = "bad" },
        };
        Assert.ThrowsExactly<MessageSerializationException>(() => serializer.SerializeEnvelope(longKeyEnv));
    }

    [TestMethod]
    public void TestBenchSafetyGuardRedactsMalformedConnectionStringSecrets()
    {
        const string secret = "SuperMalformedSecret!99";
        string malformedConn = $"Server=sql.local;Database=sb_test_one;Password={secret};UnknownKeyword=Broken";

        TestBenchSafetyException ex = Assert.ThrowsExactly<TestBenchSafetyException>(() =>
            TestBenchSafetyGuard.EnsureDestructiveAllowed("reset-test-db", malformedConn, new TestBenchOptions()));

        Assert.DoesNotContain(secret, ex.Message, StringComparison.Ordinal);
        Assert.Contains("redacted", ex.Message, StringComparison.OrdinalIgnoreCase);
    }

    [TestMethod]
    public void SensitiveDataRedactorScrubsSqlUnquotedSpacesBareSecretAndAtInUriPassword()
    {
        string sqlWithSpaces = SensitiveDataRedactor.ScrubSecrets(
            "Server=sql.local;Database=app;Password=my secret pass;Encrypt=True");
        Assert.DoesNotContain("my secret pass", sqlWithSpaces, StringComparison.Ordinal);
        Assert.AreEqual("Server=sql.local;Database=app;Password=[REDACTED];Encrypt=True", sqlWithSpaces);

        string pwdWithSpaces = SensitiveDataRedactor.ScrubSecrets(
            "Server=sql.local; Pwd=my secret pwd;TrustServerCertificate=True");
        Assert.DoesNotContain("my secret pwd", pwdWithSpaces, StringComparison.Ordinal);
        Assert.AreEqual("Server=sql.local; Pwd=[REDACTED];TrustServerCertificate=True", pwdWithSpaces);

        string proseNotEaten = SensitiveDataRedactor.ScrubSecrets(
            "Authentication failed near Password=secret123 while connecting to server");
        Assert.AreEqual("Authentication failed near Password=[REDACTED] while connecting to server", proseNotEaten);

        string bareSecretKv = SensitiveDataRedactor.ScrubSecrets("Secret=top-secret-value;Region=east");
        Assert.AreEqual("Secret=[REDACTED];Region=east", bareSecretKv);

        string bareSecretJson = SensitiveDataRedactor.ScrubSecrets("""{"secret":"json-secret-1","user":"bob"}""");
        Assert.AreEqual("""{"secret":"[REDACTED]","user":"bob"}""", bareSecretJson);

        string uriWithAtInPassword = SensitiveDataRedactor.ScrubSecrets(
            "Failed connecting to https://svcuser:p@ss@w0rd@broker.internal:5001/v1");
        Assert.DoesNotContain("svcuser", uriWithAtInPassword, StringComparison.Ordinal);
        Assert.DoesNotContain("p@ss@w0rd", uriWithAtInPassword, StringComparison.Ordinal);
        Assert.AreEqual("Failed connecting to https://[REDACTED]@broker.internal:5001/v1", uriWithAtInPassword);
    }

    [MessageType("urn:message:sec:cmd:v1")]
    private sealed record SecCommand(string Value);

    [MessageType("urn:message:sec:reply:v1")]
    private sealed record SecReply(string Value);

    private sealed class SecretThrowingConsumer : IConsumer<SecCommand>
    {
        public Task ConsumeAsync(ConsumeContext<SecCommand> context, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException("Consumer error Password=\"ConsumerSecret77\"");
    }

    private sealed class SecretThrowingSerializer : IMessageSerializer
    {
        public string ContentType => SystemTextJsonMessageSerializer.DefaultContentType;

        public ReadOnlyMemory<byte> SerializeEnvelope(MessageEnvelope envelope) => ReadOnlyMemory<byte>.Empty;

        public MessageEnvelope DeserializeEnvelope(ReadOnlyMemory<byte> body) =>
            throw new MessageSerializationException("Invalid payload near Password=\"RawJsonSecret99\"");

        public JsonElement SerializePayload(object message, Type messageType) => default;

        public object DeserializePayload(JsonElement payload, Type targetType) => new SecCommand("x");
    }

    private sealed class RecordingTransport : IBrokerGrpcTransport
    {
        public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.FromResult(false);
        public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task<int> PublishAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) => Task.FromResult(0);
        public Task PublishBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task<ScheduledTransportResult> ScheduleMessageAsync(ScheduledTransportMessage message, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<bool> CancelScheduledMessageAsync(Guid tokenId, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportHandle> UpsertRecurringScheduleAsync(RecurringScheduleTransportRequest request, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportActionResult> PauseRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportActionResult> ResumeRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportTriggerResult> TriggerRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<bool> DeleteRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException(); public Task<BrokerRequestTransportResponse> RequestAsync(string? destinationEndpoint, Guid requestMessageId, ReadOnlyMemory<byte> requestEnvelopeJsonUtf8, TimeSpan timeout, CancellationToken cancellationToken) =>
            throw new InvalidOperationException("Should not be called.");
        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default) =>
            throw new InvalidOperationException("Should not be called.");
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
