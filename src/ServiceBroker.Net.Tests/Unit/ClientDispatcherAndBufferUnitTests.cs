using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests for <see cref="AtomicOutgoingBuffer"/>, <see cref="DeliverySettlementFactory"/>,
/// and <see cref="MessageDispatcher"/> <see cref="ConsumeContextAccessor"/> restoration.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ClientDispatcherAndBufferUnitTests
{
    [TestMethod]
    [DataRow(0)]
    [DataRow(-1)]
    [DataRow(int.MinValue)]
    public void AtomicOutgoingBuffer_Constructor_NonPositiveMaxBatchPayloadBytesThrowsArgumentOutOfRange(int invalidLimit)
    {
        Assert.ThrowsExactly<ArgumentOutOfRangeException>(() => new AtomicOutgoingBuffer(invalidLimit));
    }

    [TestMethod]
    public void AtomicOutgoingBuffer_ExactLimitBoundary_SucceedsAtLimitAndRejectsPlusOneWithoutMutation()
    {
        const int maxBatchBytes = 100;
        var buffer = new AtomicOutgoingBuffer(maxBatchBytes);

        OutgoingTransportMessage send = CreateOutgoingMessage("ep-a", 40);
        OutgoingTransportMessage publish = CreateOutgoingMessage(string.Empty, 35);
        byte[] responseBytes = new byte[25];

        buffer.AddSend(send);
        buffer.AddPublish(publish);
        buffer.SetResponse(responseBytes);

        Assert.AreEqual(100L, buffer.TotalBufferedBytes);
        Assert.HasCount(1, buffer.SnapshotSends());
        Assert.HasCount(1, buffer.SnapshotPublishes());
        Assert.IsTrue(buffer.ResponseEnvelopeBytes.HasValue);

        // +1 byte on send, publish, or response (on a fresh buffer for response) must throw without mutating state.
        MessageTooLargeException sendEx = Assert.ThrowsExactly<MessageTooLargeException>(
            () => buffer.AddSend(CreateOutgoingMessage("ep-b", 1)));
        Assert.AreEqual(101, sendEx.ActualSizeBytes);
        Assert.AreEqual(maxBatchBytes, sendEx.MaxAllowedBytes);

        MessageTooLargeException publishEx = Assert.ThrowsExactly<MessageTooLargeException>(
            () => buffer.AddPublish(CreateOutgoingMessage(string.Empty, 1)));
        Assert.AreEqual(101, publishEx.ActualSizeBytes);
        Assert.AreEqual(maxBatchBytes, publishEx.MaxAllowedBytes);

        Assert.AreEqual(100L, buffer.TotalBufferedBytes);
        Assert.HasCount(1, buffer.SnapshotSends());
        Assert.HasCount(1, buffer.SnapshotPublishes());
        Assert.IsTrue(buffer.ResponseEnvelopeBytes.HasValue);

        // Response exceeding limit on a buffer with room remaining must throw without mutating ResponseEnvelopeBytes or TotalBufferedBytes.
        var bufferForOversizedReply = new AtomicOutgoingBuffer(maxBatchBytes);
        bufferForOversizedReply.AddSend(CreateOutgoingMessage("ep-a", 90));
        MessageTooLargeException replyEx = Assert.ThrowsExactly<MessageTooLargeException>(
            () => bufferForOversizedReply.SetResponse(new byte[11]));
        Assert.AreEqual(101, replyEx.ActualSizeBytes);
        Assert.AreEqual(maxBatchBytes, replyEx.MaxAllowedBytes);
        Assert.AreEqual(90L, bufferForOversizedReply.TotalBufferedBytes);
        Assert.IsFalse(bufferForOversizedReply.ResponseEnvelopeBytes.HasValue);
    }

    [TestMethod]
    public void AtomicOutgoingBuffer_Clear_ResetsSendsPublishesResponseAndTotalBufferedBytes()
    {
        var buffer = new AtomicOutgoingBuffer(256);
        buffer.AddSend(CreateOutgoingMessage("ep-a", 32));
        buffer.AddPublish(CreateOutgoingMessage(string.Empty, 48));
        buffer.SetResponse(new byte[16]);

        Assert.AreEqual(96L, buffer.TotalBufferedBytes);

        buffer.Clear();

        Assert.AreEqual(0L, buffer.TotalBufferedBytes);
        Assert.IsEmpty(buffer.SnapshotSends());
        Assert.IsEmpty(buffer.SnapshotPublishes());
        Assert.IsFalse(buffer.ResponseEnvelopeBytes.HasValue);

        // Buffer can be reused up to full limit again after Clear().
        buffer.EnsureCanRespond();
        buffer.SetResponse(new byte[256]);
        Assert.AreEqual(256L, buffer.TotalBufferedBytes);
    }

    [TestMethod]
    public void AtomicOutgoingBuffer_DoubleSetResponse_ThrowsInvalidOperationEvenWhenCombinedBytesExceedLimit()
    {
        var buffer = new AtomicOutgoingBuffer(100);
        buffer.EnsureCanRespond();
        buffer.SetResponse(new byte[80]);

        Assert.ThrowsExactly<InvalidOperationException>(() => buffer.EnsureCanRespond());

        // Even though 80 + 80 = 160 > 100, duplicate response must be checked BEFORE batch size limit.
        Assert.ThrowsExactly<InvalidOperationException>(() => buffer.SetResponse(new byte[80]));
        Assert.AreEqual(80L, buffer.TotalBufferedBytes);
        Assert.AreEqual(80, buffer.ResponseEnvelopeBytes!.Value.Length);
    }

    [TestMethod]
    public void AtomicOutgoingBuffer_CreateAckSettlement_ReturnsNonNullImmutableSnapshotsIsolatedFromSubsequentMutations()
    {
        var emptyBuffer = new AtomicOutgoingBuffer(256);
        DeliverySettlementRequest emptySettlement = emptyBuffer.CreateAckSettlement("del-empty");
        Assert.IsTrue(emptySettlement.IsAck);
        Assert.AreEqual("del-empty", emptySettlement.DeliveryId);
        Assert.IsNotNull(emptySettlement.DownstreamSends);
        Assert.IsNotNull(emptySettlement.DownstreamPublishes);
        Assert.IsEmpty(emptySettlement.DownstreamSends);
        Assert.IsEmpty(emptySettlement.DownstreamPublishes);
        Assert.IsNull(emptySettlement.ResponseEnvelopeBytes);

        var populatedBuffer = new AtomicOutgoingBuffer(512);
        OutgoingTransportMessage firstSend = CreateOutgoingMessage("ep-1", 20);
        OutgoingTransportMessage firstPublish = CreateOutgoingMessage(string.Empty, 30);
        byte[] reply = [1, 2, 3, 4];
        populatedBuffer.AddSend(firstSend);
        populatedBuffer.AddPublish(firstPublish);
        populatedBuffer.SetResponse(reply);

        DeliverySettlementRequest settlement = populatedBuffer.CreateAckSettlement("del-pop");

        // Subsequent mutations & Clear() must not affect the returned settlement snapshots.
        populatedBuffer.Clear();
        populatedBuffer.AddSend(CreateOutgoingMessage("ep-2", 15));
        populatedBuffer.AddPublish(CreateOutgoingMessage(string.Empty, 25));
        populatedBuffer.SetResponse(new byte[10]);

        Assert.HasCount(1, settlement.DownstreamSends!);
        Assert.AreSame(firstSend, settlement.DownstreamSends![0]);
        Assert.HasCount(1, settlement.DownstreamPublishes!);
        Assert.AreSame(firstPublish, settlement.DownstreamPublishes![0]);
        Assert.IsTrue(settlement.ResponseEnvelopeBytes.HasValue);
        CollectionAssert.AreEqual(reply, settlement.ResponseEnvelopeBytes.Value.ToArray());

        Assert.IsNotInstanceOfType<List<OutgoingTransportMessage>>(settlement.DownstreamSends);
        Assert.IsNotInstanceOfType<List<OutgoingTransportMessage>>(settlement.DownstreamPublishes);
        Assert.ThrowsExactly<NotSupportedException>(() => ((IList<OutgoingTransportMessage>)settlement.DownstreamSends)[0] = firstSend);
        Assert.ThrowsExactly<NotSupportedException>(() => ((IList<OutgoingTransportMessage>)settlement.DownstreamPublishes)[0] = firstPublish);
    }

    [TestMethod]
    public async Task AtomicOutgoingBuffer_ConcurrentOperations_RemainConsistentAndThreadSafe()
    {
        const int sendCount = 25;
        const int publishCount = 25;
        const int itemBytes = 64;
        var buffer = new AtomicOutgoingBuffer((sendCount + publishCount + 1) * itemBytes);

        var responseExceptions = new ConcurrentQueue<Exception>();

        IEnumerable<Task> sendTasks = Enumerable.Range(0, sendCount)
            .Select(i => Task.Run(() => buffer.AddSend(CreateOutgoingMessage($"ep-{i}", itemBytes))));
        IEnumerable<Task> publishTasks = Enumerable.Range(0, publishCount)
            .Select(_ => Task.Run(() => buffer.AddPublish(CreateOutgoingMessage(string.Empty, itemBytes))));
        IEnumerable<Task> responseTasks = Enumerable.Range(0, 8)
            .Select(_ => Task.Run(() =>
            {
                try
                {
                    buffer.SetResponse(new byte[itemBytes]);
                }
                catch (InvalidOperationException ex)
                {
                    responseExceptions.Enqueue(ex);
                }
            }));

        await Task.WhenAll(sendTasks.Concat(publishTasks).Concat(responseTasks));

        Assert.HasCount(sendCount, buffer.SnapshotSends());
        Assert.HasCount(publishCount, buffer.SnapshotPublishes());
        Assert.IsTrue(buffer.ResponseEnvelopeBytes.HasValue);
        Assert.AreEqual(itemBytes, buffer.ResponseEnvelopeBytes.Value.Length);
        Assert.AreEqual(7, responseExceptions.Count);
        Assert.AreEqual((long)(sendCount + publishCount + 1) * itemBytes, buffer.TotalBufferedBytes);
    }

    [TestMethod]
    public void DeliverySettlementFactory_CreateEnvelopeDeserializationFailure_MapsDeserializationDeadLetterAndScrubsTruncates()
    {
        string longSecretMessage = $"Password=SuperSecretValue123; {new string('x', FaultMetadata.MaxFaultMessageLength + 128)}";
        var ex = new InvalidOperationException(longSecretMessage);

        DeliverySettlementRequest settlement = DeliverySettlementFactory.CreateEnvelopeDeserializationFailure("del-deser", ex);

        Assert.IsFalse(settlement.IsAck);
        Assert.AreEqual("del-deser", settlement.DeliveryId);
        Assert.AreEqual(ClientNackAction.DeadLetter, settlement.NackAction);
        Assert.AreEqual(DeadLetterReason.DeserializationFailed, settlement.DeadLetterReason);
        Assert.AreEqual(typeof(InvalidOperationException).FullName, settlement.ExceptionType);
        Assert.IsNotNull(settlement.FaultMessage);
        Assert.DoesNotContain("SuperSecretValue123", settlement.FaultMessage, StringComparison.Ordinal);
        Assert.StartsWith("Password=[REDACTED]; ", settlement.FaultMessage, StringComparison.Ordinal);
        Assert.AreEqual(FaultMetadata.MaxFaultMessageLength, settlement.FaultMessage.Length);
        Assert.IsNull(settlement.StackTrace);
    }

    [TestMethod]
    public void DeliverySettlementFactory_CreateTerminalFailure_ExpectsResponseTriggersRequestFaultEvenWithoutResponseService()
    {
        Exception thrown = CaptureThrownException(new InvalidOperationException("Boom with Bearer secret-token-99"));
        var immediate = RetryPolicyDefinition.Disabled;
        var delayed = new RetryPolicyDefinition(
            RetryPolicyKind.Intervals,
            retryLimit: 2,
            fixedInterval: TimeSpan.Zero,
            intervals: [TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(10)],
            minInterval: TimeSpan.Zero,
            maxInterval: TimeSpan.Zero,
            delta: TimeSpan.Zero,
            useJitter: false,
            handleRules: [],
            ignoreRules: []);

        var defaultOptions = new ServiceBrokerClientOptions { IncludeExceptionDetailsInFaults = false };
        (DeliverySettlementRequest faultNoStack, string outcomeNoStack) = DeliverySettlementFactory.CreateTerminalFailure(
            "del-req-1",
            expectsResponse: true,
            thrown,
            immediate,
            delayed,
            retryAttempt: 2,
            currentRedeliveryAttempt: 0,
            defaultOptions);

        Assert.AreEqual(ServiceBrokerDiagnostics.Outcomes.Fault, outcomeNoStack);
        Assert.IsFalse(faultNoStack.IsAck);
        Assert.AreEqual(ClientNackAction.RequestFault, faultNoStack.NackAction);
        Assert.AreEqual(typeof(InvalidOperationException).FullName, faultNoStack.ExceptionType);
        Assert.AreEqual(2, faultNoStack.RetryAttempts);
        Assert.IsNotNull(faultNoStack.FaultMessage);
        Assert.DoesNotContain("secret-token-99", faultNoStack.FaultMessage, StringComparison.Ordinal);
        Assert.Contains("Bearer [REDACTED]", faultNoStack.FaultMessage, StringComparison.Ordinal);
        Assert.IsNull(faultNoStack.StackTrace);

        var detailedOptions = new ServiceBrokerClientOptions { IncludeExceptionDetailsInFaults = true };
        (DeliverySettlementRequest faultWithStack, string outcomeWithStack) = DeliverySettlementFactory.CreateTerminalFailure(
            "del-req-2",
            expectsResponse: true,
            thrown,
            immediate,
            delayed,
            retryAttempt: 1,
            currentRedeliveryAttempt: 0,
            detailedOptions);

        Assert.AreEqual(ServiceBrokerDiagnostics.Outcomes.Fault, outcomeWithStack);
        Assert.AreEqual(ClientNackAction.RequestFault, faultWithStack.NackAction);
        Assert.IsFalse(string.IsNullOrWhiteSpace(faultWithStack.StackTrace));

        // Same retryable exception with expectsResponse=false routes to DelayedRedelivery instead of RequestFault.
        (DeliverySettlementRequest nonReqSettlement, string nonReqOutcome) = DeliverySettlementFactory.CreateTerminalFailure(
            "del-nonreq",
            expectsResponse: false,
            thrown,
            immediate,
            delayed,
            retryAttempt: 0,
            currentRedeliveryAttempt: 0,
            detailedOptions);

        Assert.AreEqual(ServiceBrokerDiagnostics.Outcomes.DelayedRedelivery, nonReqOutcome);
        Assert.AreEqual(ClientNackAction.DelayedRedelivery, nonReqSettlement.NackAction);
        Assert.AreEqual(5, nonReqSettlement.DelaySeconds);
    }

    [TestMethod]
    public void DeliverySettlementFactory_CreateTerminalFailure_DelayedRedeliveryEnforcesFloorAndBypassesSerializationFailure()
    {
        var immediate = new RetryPolicyDefinition(
            RetryPolicyKind.Immediate,
            retryLimit: 3,
            fixedInterval: TimeSpan.Zero,
            intervals: [],
            minInterval: TimeSpan.Zero,
            maxInterval: TimeSpan.Zero,
            delta: TimeSpan.Zero,
            useJitter: false,
            handleRules: [],
            ignoreRules: []);
        var delayed = new RetryPolicyDefinition(
            RetryPolicyKind.Intervals,
            retryLimit: 2,
            fixedInterval: TimeSpan.Zero,
            intervals: [TimeSpan.FromMilliseconds(15), TimeSpan.FromMilliseconds(1_500)],
            minInterval: TimeSpan.Zero,
            maxInterval: TimeSpan.Zero,
            delta: TimeSpan.Zero,
            useJitter: false,
            handleRules: [],
            ignoreRules: []);
        var options = new ServiceBrokerClientOptions();

        // Sub-second delayed interval must be clamped up to MinDelayedRedeliverySeconds (1 second).
        (DeliverySettlementRequest floorSettlement, string floorOutcome) = DeliverySettlementFactory.CreateTerminalFailure(
            "del-floor",
            expectsResponse: false,
            new TimeoutException("Transient timeout"),
            immediate,
            delayed,
            retryAttempt: 3,
            currentRedeliveryAttempt: 0,
            options);

        Assert.AreEqual(ServiceBrokerDiagnostics.Outcomes.DelayedRedelivery, floorOutcome);
        Assert.AreEqual(ClientNackAction.DelayedRedelivery, floorSettlement.NackAction);
        Assert.AreEqual(ServiceBrokerClientDefaults.MinDelayedRedeliverySeconds, floorSettlement.DelaySeconds);
        Assert.AreEqual(3, floorSettlement.RetryAttempts);

        // Fractional seconds > 1 round up via Math.Ceiling.
        (DeliverySettlementRequest ceilSettlement, _) = DeliverySettlementFactory.CreateTerminalFailure(
            "del-ceil",
            expectsResponse: false,
            new TimeoutException("Transient timeout"),
            immediate,
            delayed,
            retryAttempt: 3,
            currentRedeliveryAttempt: 1,
            options);

        Assert.AreEqual(ClientNackAction.DelayedRedelivery, ceilSettlement.NackAction);
        Assert.AreEqual(2, ceilSettlement.DelaySeconds);

        // MessageSerializationException bypasses all retry policies straight to DeadLetter(DeserializationFailed).
        (DeliverySettlementRequest deserSettlement, string deserOutcome) = DeliverySettlementFactory.CreateTerminalFailure(
            "del-ser",
            expectsResponse: false,
            new MessageSerializationException("Bad payload Password=HiddenPass"),
            immediate,
            delayed,
            retryAttempt: 0,
            currentRedeliveryAttempt: 0,
            options);

        Assert.AreEqual(ServiceBrokerDiagnostics.Outcomes.DeadLetter, deserOutcome);
        Assert.AreEqual(ClientNackAction.DeadLetter, deserSettlement.NackAction);
        Assert.AreEqual(DeadLetterReason.DeserializationFailed, deserSettlement.DeadLetterReason);
        Assert.AreEqual("Bad payload Password=[REDACTED]", deserSettlement.FaultMessage);
    }

    [TestMethod]
    public void DeliverySettlementFactory_CreateTerminalFailure_DeadLetterReasonMatrixAndStackTraceToggle()
    {
        var immediateRetryable = new RetryPolicyDefinition(
            RetryPolicyKind.Immediate,
            retryLimit: 2,
            fixedInterval: TimeSpan.Zero,
            intervals: [],
            minInterval: TimeSpan.Zero,
            maxInterval: TimeSpan.Zero,
            delta: TimeSpan.Zero,
            useJitter: false,
            handleRules: [],
            ignoreRules: [new ExceptionFilterRule(typeof(ArgumentException), Predicate: null)]);
        var delayedDisabled = RetryPolicyDefinition.Disabled;

        Exception retryableEx = CaptureThrownException(new InvalidOperationException("Retryable failure Password=Leak1"));
        Exception nonRetryableEx = CaptureThrownException(new ArgumentException("Ignored permanent failure"));

        // 1. Retryable exception with retryAttempt > 0 -> RetryExhausted
        (DeliverySettlementRequest exhaustedByImmediate, string outcome1) = DeliverySettlementFactory.CreateTerminalFailure(
            "del-dlq-1",
            expectsResponse: false,
            retryableEx,
            immediateRetryable,
            delayedDisabled,
            retryAttempt: 2,
            currentRedeliveryAttempt: 0,
            new ServiceBrokerClientOptions { IncludeStackTraceInDeadLetters = false });

        Assert.AreEqual(ServiceBrokerDiagnostics.Outcomes.DeadLetter, outcome1);
        Assert.AreEqual(ClientNackAction.DeadLetter, exhaustedByImmediate.NackAction);
        Assert.AreEqual(DeadLetterReason.RetryExhausted, exhaustedByImmediate.DeadLetterReason);
        Assert.IsNull(exhaustedByImmediate.StackTrace);

        // 2. Retryable exception with retryAttempt == 0 and currentRedeliveryAttempt > 0 -> RetryExhausted + scrubbed stack trace
        (DeliverySettlementRequest exhaustedByRedelivery, string outcome2) = DeliverySettlementFactory.CreateTerminalFailure(
            "del-dlq-2",
            expectsResponse: false,
            retryableEx,
            immediateRetryable,
            delayedDisabled,
            retryAttempt: 0,
            currentRedeliveryAttempt: 1,
            new ServiceBrokerClientOptions { IncludeStackTraceInDeadLetters = true });

        Assert.AreEqual(ServiceBrokerDiagnostics.Outcomes.DeadLetter, outcome2);
        Assert.AreEqual(DeadLetterReason.RetryExhausted, exhaustedByRedelivery.DeadLetterReason);
        Assert.IsFalse(string.IsNullOrWhiteSpace(exhaustedByRedelivery.StackTrace));

        // 3. Retryable exception with retryAttempt == 0 and currentRedeliveryAttempt == 0 -> NonRetryableException
        (DeliverySettlementRequest zeroAttempts, _) = DeliverySettlementFactory.CreateTerminalFailure(
            "del-dlq-3",
            expectsResponse: false,
            retryableEx,
            immediateRetryable,
            delayedDisabled,
            retryAttempt: 0,
            currentRedeliveryAttempt: 0,
            new ServiceBrokerClientOptions());

        Assert.AreEqual(DeadLetterReason.NonRetryableException, zeroAttempts.DeadLetterReason);

        // 4. Ignored/non-retryable exception even when attempts > 0 -> NonRetryableException
        (DeliverySettlementRequest ignoredEx, _) = DeliverySettlementFactory.CreateTerminalFailure(
            "del-dlq-4",
            expectsResponse: false,
            nonRetryableEx,
            immediateRetryable,
            delayedDisabled,
            retryAttempt: 2,
            currentRedeliveryAttempt: 1,
            new ServiceBrokerClientOptions());

        Assert.AreEqual(DeadLetterReason.NonRetryableException, ignoredEx.DeadLetterReason);
    }

    [TestMethod]
    public void DeliverySettlementFactory_FormatFaultMessage_ScrubsSecretsAndTruncatesToMaxLength()
    {
        Assert.AreEqual(string.Empty, DeliverySettlementFactory.FormatFaultMessage(string.Empty));

        string overlong = $"ApiKey=SecretApiKey123 {new string('a', FaultMetadata.MaxFaultMessageLength + 50)}";
        string formatted = DeliverySettlementFactory.FormatFaultMessage(overlong);

        Assert.DoesNotContain("SecretApiKey123", formatted, StringComparison.Ordinal);
        Assert.StartsWith("ApiKey=[REDACTED] ", formatted, StringComparison.Ordinal);
        Assert.AreEqual(FaultMetadata.MaxFaultMessageLength, formatted.Length);
    }

    [TestMethod]
    public async Task MessageDispatcher_ConsumeContextAccessor_RestoresPreviousContextOnCompletionAcrossPolymorphicConsumers()
    {
        var tracker = new PolymorphicAccessorTracker();
        var sentinelContext = new SentinelConsumeContext();
        var postScopeContexts = new List<ConsumeContext?>();

        await using ServiceProvider provider = BuildDispatcherProvider(
            tracker,
            sentinelContext,
            postScopeContexts,
            ep =>
            {
                ep.ConfigureConsumer<PolymorphicInterfaceConsumer>();
                ep.ConfigureConsumer<ConcreteEventSuccessConsumer>();
            });

        MessageDispatcher dispatcher = provider.GetRequiredService<MessageDispatcher>();
        ClientConfigurationSnapshot config = provider.GetRequiredService<ClientConfigurationSnapshot>();
        IMessageSerializer serializer = provider.GetRequiredService<IMessageSerializer>();
        MessageTypeRegistry registry = provider.GetRequiredService<MessageTypeRegistry>();

        ReceivedClientDelivery delivery = CreateDelivery(serializer, registry, new ConcreteWave3Event("ord-1"));

        DeliverySettlementRequest settlement = await dispatcher.DispatchAsync(
            config.Endpoints[0],
            delivery,
            TestContext.CancellationToken);

        Assert.IsTrue(settlement.IsAck);
        Assert.HasCount(2, tracker.ObservedTypes);
        Assert.HasCount(1, postScopeContexts);
        Assert.AreSame(sentinelContext, postScopeContexts[0]);
    }

    [TestMethod]
    public async Task MessageDispatcher_ConsumeContextAccessor_RestoresPreviousContextOnConsumerException()
    {
        var tracker = new PolymorphicAccessorTracker();
        var sentinelContext = new SentinelConsumeContext();
        var postScopeContexts = new List<ConsumeContext?>();

        await using ServiceProvider provider = BuildDispatcherProvider(
            tracker,
            sentinelContext,
            postScopeContexts,
            ep =>
            {
                ep.ConfigureConsumer<PolymorphicInterfaceConsumer>();
                ep.ConfigureConsumer<ConcreteEventThrowingConsumer>();
            });

        MessageDispatcher dispatcher = provider.GetRequiredService<MessageDispatcher>();
        ClientConfigurationSnapshot config = provider.GetRequiredService<ClientConfigurationSnapshot>();
        IMessageSerializer serializer = provider.GetRequiredService<IMessageSerializer>();
        MessageTypeRegistry registry = provider.GetRequiredService<MessageTypeRegistry>();

        ReceivedClientDelivery delivery = CreateDelivery(serializer, registry, new ConcreteWave3Event("ord-boom"));

        DeliverySettlementRequest settlement = await dispatcher.DispatchAsync(
            config.Endpoints[0],
            delivery,
            TestContext.CancellationToken);

        Assert.IsFalse(settlement.IsAck);
        Assert.AreEqual(ClientNackAction.DeadLetter, settlement.NackAction);
        Assert.HasCount(2, tracker.ObservedTypes);
        Assert.HasCount(1, postScopeContexts);
        Assert.AreSame(sentinelContext, postScopeContexts[0]);
    }

    [TestMethod]
    public async Task MessageDispatcher_ConsumeContextAccessor_RestoresPreviousContextOnCancellation()
    {
        var tracker = new PolymorphicAccessorTracker();
        var sentinelContext = new SentinelConsumeContext();
        var postScopeContexts = new List<ConsumeContext?>();

        await using ServiceProvider provider = BuildDispatcherProvider(
            tracker,
            sentinelContext,
            postScopeContexts,
            ep => ep.ConfigureConsumer<ConcreteEventCancellingConsumer>());

        MessageDispatcher dispatcher = provider.GetRequiredService<MessageDispatcher>();
        ClientConfigurationSnapshot config = provider.GetRequiredService<ClientConfigurationSnapshot>();
        IMessageSerializer serializer = provider.GetRequiredService<IMessageSerializer>();
        MessageTypeRegistry registry = provider.GetRequiredService<MessageTypeRegistry>();

        ReceivedClientDelivery delivery = CreateDelivery(serializer, registry, new ConcreteWave3Event("ord-cancel"));
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();

        await Assert.ThrowsExactlyAsync<OperationCanceledException>(
            () => dispatcher.DispatchAsync(config.Endpoints[0], delivery, cts.Token));

        Assert.HasCount(1, postScopeContexts);
        Assert.AreSame(sentinelContext, postScopeContexts[0]);
    }

    public TestContext TestContext { get; set; } = null!;

    private static Exception CaptureThrownException(Exception exception)
    {
        try
        {
            throw exception;
        }
        catch (Exception captured)
        {
            return captured;
        }
    }

    private static ServiceProvider BuildDispatcherProvider(
        PolymorphicAccessorTracker tracker,
        ConsumeContext initialContext,
        List<ConsumeContext?> postScopeContexts,
        Action<IReceiveEndpointConfigurator> configureEndpoint)
    {
        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<IBrokerGrpcTransport>(new NoOpTransport());
        services.AddSingleton(tracker);

        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt => opt.ApplicationName = "wave3-dispatcher-tests");
            cfg.ReceiveEndpoint("wave3-ep", configureEndpoint);
        });

        // Wrap MessageDispatcher with a spy IServiceScopeFactory so each attempt scope starts with a sentinel
        // ConsumeContext and records the final ConsumeContextAccessor.Current value when the scope disposes.
        services.AddSingleton(sp =>
        {
            var spyFactory = new SpyServiceScopeFactory(
                sp.GetRequiredService<IServiceScopeFactory>(),
                initialContext,
                postScopeContexts);

            return new MessageDispatcher(
                spyFactory,
                sp.GetRequiredService<ClientConfigurationSnapshot>(),
                sp.GetRequiredService<MessageTypeRegistry>(),
                sp.GetRequiredService<IMessageSerializer>(),
                sp.GetRequiredService<MessageUpcasterPipeline>(),
                NullLogger<MessageDispatcher>.Instance);
        });

        return services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });
    }

    private static ReceivedClientDelivery CreateDelivery(
        IMessageSerializer serializer,
        MessageTypeRegistry registry,
        ConcreteWave3Event evt)
    {
        MessageEnvelope envelope = ((SystemTextJsonMessageSerializer)serializer).CreateEnvelope(evt, registry, "caller");
        ReadOnlyMemory<byte> bytes = serializer.SerializeEnvelope(envelope);
        return new ReceivedClientDelivery(
            "del-wave3",
            bytes,
            new ServiceBrokerReceiveInfo(
                "del-wave3",
                Guid.NewGuid(),
                Guid.NewGuid(),
                1,
                "//servicebroker.net/services/wave3-ep",
                "//servicebroker.net/v1/contracts/messaging",
                0,
                0,
                DateTimeOffset.UtcNow.AddSeconds(30)),
            ExpectsResponse: false);
    }

    private static OutgoingTransportMessage CreateOutgoingMessage(string endpointName, int byteCount) =>
        new(endpointName, null, ["urn:message:test:item:v1"], new byte[byteCount]);

    [MessageType("urn:message:cdbuf:poly-event:v1")]
    private interface IPolymorphicWave3Event
    {
        string OrderId { get; }
    }

    [MessageType("urn:message:cdbuf:concrete-event:v1")]
    private sealed record ConcreteWave3Event(string OrderId) : IPolymorphicWave3Event;

    private sealed class PolymorphicAccessorTracker
    {
        public List<Type> ObservedTypes { get; } = [];
    }

    private sealed class PolymorphicInterfaceConsumer(
        ConsumeContextAccessor accessor,
        PolymorphicAccessorTracker tracker) : IConsumer<IPolymorphicWave3Event>
    {
        public Task ConsumeAsync(ConsumeContext<IPolymorphicWave3Event> context, CancellationToken cancellationToken = default)
        {
            Assert.AreSame(context, accessor.Current);
            tracker.ObservedTypes.Add(typeof(IPolymorphicWave3Event));
            return Task.CompletedTask;
        }
    }

    private sealed class ConcreteEventSuccessConsumer(
        ConsumeContextAccessor accessor,
        PolymorphicAccessorTracker tracker) : IConsumer<ConcreteWave3Event>
    {
        public Task ConsumeAsync(ConsumeContext<ConcreteWave3Event> context, CancellationToken cancellationToken = default)
        {
            Assert.AreSame(context, accessor.Current);
            tracker.ObservedTypes.Add(typeof(ConcreteWave3Event));
            return Task.CompletedTask;
        }
    }

    private sealed class ConcreteEventThrowingConsumer(
        ConsumeContextAccessor accessor,
        PolymorphicAccessorTracker tracker) : IConsumer<ConcreteWave3Event>
    {
        public Task ConsumeAsync(ConsumeContext<ConcreteWave3Event> context, CancellationToken cancellationToken = default)
        {
            Assert.AreSame(context, accessor.Current);
            tracker.ObservedTypes.Add(typeof(ConcreteWave3Event));
            throw new InvalidOperationException("Simulated consumer failure.");
        }
    }

    private sealed class ConcreteEventCancellingConsumer(
        ConsumeContextAccessor accessor) : IConsumer<ConcreteWave3Event>
    {
        public Task ConsumeAsync(ConsumeContext<ConcreteWave3Event> context, CancellationToken cancellationToken = default)
        {
            Assert.AreSame(context, accessor.Current);
            cancellationToken.ThrowIfCancellationRequested();
            return Task.CompletedTask;
        }
    }

    private sealed class SpyServiceScopeFactory(
        IServiceScopeFactory inner,
        ConsumeContext initialContext,
        List<ConsumeContext?> postScopeContexts) : IServiceScopeFactory
    {
        public IServiceScope CreateScope()
        {
            IServiceScope innerScope = inner.CreateScope();
            ConsumeContextAccessor accessor = innerScope.ServiceProvider.GetRequiredService<ConsumeContextAccessor>();
            accessor.Current = initialContext;
            return new SpyServiceScope(innerScope, accessor, postScopeContexts);
        }

        private sealed class SpyServiceScope(
            IServiceScope innerScope,
            ConsumeContextAccessor accessor,
            List<ConsumeContext?> postScopeContexts) : IServiceScope, IAsyncDisposable
        {
            public IServiceProvider ServiceProvider => innerScope.ServiceProvider;

            public void Dispose()
            {
                postScopeContexts.Add(accessor.Current);
                innerScope.Dispose();
            }

            public ValueTask DisposeAsync()
            {
                postScopeContexts.Add(accessor.Current);
                if (innerScope is IAsyncDisposable asyncDisposable)
                {
                    return asyncDisposable.DisposeAsync();
                }

                innerScope.Dispose();
                return ValueTask.CompletedTask;
            }
        }
    }

    private sealed class SentinelConsumeContext : ConsumeContext
    {
        public Guid MessageId { get; } = Guid.CreateVersion7();
        public string MessageType => "urn:message:sentinel:v1";
        public IReadOnlyList<string> MessageTypes { get; } = ["urn:message:sentinel:v1"];
        public int SchemaVersion => 1;
        public Guid? CorrelationId => null;
        public Guid? CausationId => null;
        public Guid? ConversationId => null;
        public DateTimeOffset SentAt { get; } = DateTimeOffset.UtcNow;
        public DateTimeOffset? ExpiresAt => null;
        public string SourceService => "sentinel";
        public string DestinationService => "sentinel";
        public string? ResponseService => null;
        public IReadOnlyDictionary<string, string> Headers { get; } = new Dictionary<string, string>();
        public CancellationToken CancellationToken => CancellationToken.None;
        public ServiceBrokerReceiveInfo BrokerInfo { get; } = new(
            "sentinel",
            Guid.Empty,
            Guid.Empty,
            1,
            "svc",
            "contract",
            0,
            0,
            DateTimeOffset.UtcNow);

        public ValueTask<ISendEndpoint> GetSendEndpointAsync(string endpointName, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task PublishAsync<TMessage>(TMessage message, CancellationToken cancellationToken = default) where TMessage : class =>
            Task.CompletedTask;

        public Task PublishAsync<TMessage>(TMessage message, Action<PublishContext<TMessage>> configure, CancellationToken cancellationToken = default) where TMessage : class =>
            Task.CompletedTask;

        public Task PublishBatchAsync<TMessage>(IEnumerable<TMessage> messages, Action<PublishContext<TMessage>>? configureEach = null, CancellationToken cancellationToken = default) where TMessage : class =>
            Task.CompletedTask;

        public Task RespondAsync<TResponse>(TResponse response, CancellationToken cancellationToken = default) where TResponse : class =>
            Task.CompletedTask;

        public Task RespondAsync<TResponse>(TResponse response, Action<SendContext<TResponse>> configure, CancellationToken cancellationToken = default) where TResponse : class =>
            Task.CompletedTask;

        public Task<ScheduledMessageHandle> ScheduleSendAsync<TMessage>(string endpointName, DateTimeOffset scheduledEnqueueTime, TMessage message, Action<SendContext<TMessage>>? configure = null, CancellationToken cancellationToken = default) where TMessage : class =>
            throw new NotSupportedException();

        public Task<ScheduledMessageHandle> ScheduleSendAsync<TMessage>(string endpointName, TimeSpan delay, TMessage message, Action<SendContext<TMessage>>? configure = null, CancellationToken cancellationToken = default) where TMessage : class =>
            throw new NotSupportedException();

        public Task<ScheduledMessageHandle> SchedulePublishAsync<TMessage>(DateTimeOffset scheduledEnqueueTime, TMessage message, Action<PublishContext<TMessage>>? configure = null, CancellationToken cancellationToken = default) where TMessage : class =>
            throw new NotSupportedException();

        public Task<ScheduledMessageHandle> SchedulePublishAsync<TMessage>(TimeSpan delay, TMessage message, Action<PublishContext<TMessage>>? configure = null, CancellationToken cancellationToken = default) where TMessage : class =>
            throw new NotSupportedException();

        public Task<bool> CancelScheduledAsync(Guid tokenId, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
    }

    private sealed class NoOpTransport : IBrokerGrpcTransport
    {
        public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.FromResult(false);
        public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task<int> PublishAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) => Task.FromResult(0);
        public Task PublishBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task<ScheduledTransportResult> ScheduleMessageAsync(ScheduledTransportMessage message, CancellationToken cancellationToken) =>
            throw new NotImplementedException();
        public Task<bool> CancelScheduledMessageAsync(Guid tokenId, CancellationToken cancellationToken) =>
            throw new NotImplementedException();
        public Task<RecurringScheduleTransportHandle> UpsertRecurringScheduleAsync(RecurringScheduleTransportRequest request, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportActionResult> PauseRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportActionResult> ResumeRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportTriggerResult> TriggerRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<bool> DeleteRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<BrokerRequestTransportResponse> RequestAsync(string? destinationEndpoint, Guid requestMessageId, ReadOnlyMemory<byte> requestEnvelopeJsonUtf8, TimeSpan timeout, CancellationToken cancellationToken) =>
            throw new NotImplementedException();
        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default) =>
            throw new NotImplementedException();
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
