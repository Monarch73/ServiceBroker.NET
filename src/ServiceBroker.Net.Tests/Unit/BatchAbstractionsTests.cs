using System.Collections;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Text.Json;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Verifies Wave 1 Feature #12 contracts in <c>ServiceBroker.Net.Abstractions</c>:
/// <see cref="BatchCompletionMode"/>, <see cref="BatchOptions"/>, concrete <see cref="Batch{TMessage}"/>,
/// formatter/registry guards rejecting <c>Batch&lt;T&gt;</c> and nested <c>Batch&lt;Batch&lt;T&gt;&gt;</c>,
/// OpenTelemetry batch span links (capped at 128), and bounded batch histograms.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class BatchAbstractionsTests
{
    [TestMethod]
    public void BatchOptions_DefaultsAndClone_AreIndependent()
    {
        var defaults = new BatchOptions();
        Assert.AreEqual(100, defaults.MessageLimit);
        Assert.AreEqual(TimeSpan.FromSeconds(1), defaults.TimeLimit);
        Assert.AreEqual(1, defaults.ConcurrencyLimit);

        defaults.MessageLimit = 25;
        defaults.TimeLimit = TimeSpan.FromMilliseconds(250);
        defaults.ConcurrencyLimit = 4;

        BatchOptions copy = defaults.Clone();
        Assert.AreNotSame(defaults, copy);
        Assert.AreEqual(25, copy.MessageLimit);
        Assert.AreEqual(TimeSpan.FromMilliseconds(250), copy.TimeLimit);
        Assert.AreEqual(4, copy.ConcurrencyLimit);

        copy.MessageLimit = 75;
        copy.TimeLimit = TimeSpan.FromSeconds(5);
        copy.ConcurrencyLimit = 8;

        Assert.AreEqual(25, defaults.MessageLimit);
        Assert.AreEqual(TimeSpan.FromMilliseconds(250), defaults.TimeLimit);
        Assert.AreEqual(4, defaults.ConcurrencyLimit);
    }

    [TestMethod]
    public void Batch_ValidItems_CopiesDefensivelyAndPreservesOrderAndMetadata()
    {
        var firstReceived = new DateTimeOffset(2026, 12, 26, 1, 0, 0, TimeSpan.Zero);
        var lastReceived = firstReceived.AddMilliseconds(150);
        var item1 = new StubConsumeContext<SampleOrderEvent>(new SampleOrderEvent(1));
        var item2 = new StubConsumeContext<SampleOrderEvent>(new SampleOrderEvent(2));
        var item3 = new StubConsumeContext<SampleOrderEvent>(new SampleOrderEvent(3));
        var source = new List<ConsumeContext<SampleOrderEvent>> { item1, item2, item3 };

        var batch = new Batch<SampleOrderEvent>(source, firstReceived, lastReceived, BatchCompletionMode.MessageLimit);

        // Mutating caller list after construction must not affect the batch.
        source.Clear();

        Assert.HasCount(3, batch);
        Assert.AreEqual(firstReceived, batch.FirstMessageReceived);
        Assert.AreEqual(lastReceived, batch.LastMessageReceived);
        Assert.AreEqual(BatchCompletionMode.MessageLimit, batch.Mode);
        Assert.AreSame(item1, batch[0]);
        Assert.AreSame(item2, batch[1]);
        Assert.AreSame(item3, batch[2]);

        var enumerated = new List<ConsumeContext<SampleOrderEvent>>();
        foreach (ConsumeContext<SampleOrderEvent> item in batch)
        {
            enumerated.Add(item);
        }

        Assert.HasCount(3, enumerated);
        Assert.AreEqual(1, enumerated[0].Message.Sequence);
        Assert.AreEqual(2, enumerated[1].Message.Sequence);
        Assert.AreEqual(3, enumerated[2].Message.Sequence);

        var nonGenericItems = new List<object?>();
        IEnumerator nonGenericEnumerator = ((IEnumerable)batch).GetEnumerator();
        while (nonGenericEnumerator.MoveNext())
        {
            nonGenericItems.Add(nonGenericEnumerator.Current);
        }

        Assert.HasCount(3, nonGenericItems);
        Assert.AreSame(item1, nonGenericItems[0]);
        Assert.AreSame(item3, nonGenericItems[2]);
    }

    [TestMethod]
    public void Batch_Constructor_RejectsNullEmptyAndNullElements()
    {
        var now = DateTimeOffset.UtcNow;

        Assert.ThrowsExactly<ArgumentNullException>(() =>
            new Batch<SampleOrderEvent>(null!, now, now, BatchCompletionMode.TimeLimit));

        Assert.ThrowsExactly<ArgumentException>(() =>
            new Batch<SampleOrderEvent>([], now, now, BatchCompletionMode.Shutdown));

        var validItem = new StubConsumeContext<SampleOrderEvent>(new SampleOrderEvent(1));
        Assert.ThrowsExactly<ArgumentException>(() =>
            new Batch<SampleOrderEvent>([validItem, null!], now, now, BatchCompletionMode.MessageLimit));
    }

    [TestMethod]
    public void IsClosedGenericBatchType_ClassifiesTypesAccurately()
    {
        Assert.ThrowsExactly<ArgumentNullException>(() =>
            DefaultMessageTypeNameFormatter.IsClosedGenericBatchType(null!));

        Assert.IsTrue(DefaultMessageTypeNameFormatter.IsClosedGenericBatchType(typeof(Batch<SampleOrderEvent>)));
        Assert.IsTrue(DefaultMessageTypeNameFormatter.IsClosedGenericBatchType(typeof(Batch<Fault<SampleOrderEvent>>)));
        Assert.IsTrue(DefaultMessageTypeNameFormatter.IsClosedGenericBatchType(typeof(Batch<ISamplePolymorphicEvent>)));
        Assert.IsFalse(DefaultMessageTypeNameFormatter.IsClosedGenericBatchType(typeof(Batch<>)));
        Assert.IsFalse(DefaultMessageTypeNameFormatter.IsClosedGenericBatchType(typeof(SampleOrderEvent)));
        Assert.IsFalse(DefaultMessageTypeNameFormatter.IsClosedGenericBatchType(typeof(Fault<SampleOrderEvent>)));
    }

    [TestMethod]
    public void FormatMessageType_RejectsBatchAndNestedBatch()
    {
        var formatter = new DefaultMessageTypeNameFormatter();

        ServiceBrokerConfigurationException batchEx = Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            formatter.FormatMessageType(typeof(Batch<SampleOrderEvent>)));
        Assert.Contains("collection wrapper", batchEx.Message, StringComparison.OrdinalIgnoreCase);

        ServiceBrokerConfigurationException nestedEx = Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            formatter.FormatMessageType(typeof(Batch<Batch<SampleOrderEvent>>)));
        Assert.Contains("nested batch", nestedEx.Message, StringComparison.OrdinalIgnoreCase);

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            formatter.FormatMessageType(typeof(Batch<>)));

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            formatter.FormatMessageType(typeof(Fault<Batch<SampleOrderEvent>>)));
    }

    [TestMethod]
    public void Register_RejectsBatchAndNestedBatch_AllowsFaultAndPolymorphicInnerTypes()
    {
        var registry = new MessageTypeRegistry();

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            registry.Register<Batch<SampleOrderEvent>>);

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            registry.Register<Batch<Batch<SampleOrderEvent>>>);

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            registry.Register<Fault<Batch<SampleOrderEvent>>>);

        RegisteredMessageType faultRegistration = registry.Register<Fault<SampleOrderEvent>>();
        Assert.StartsWith(DefaultMessageTypeNameFormatter.FaultUrnPrefix, faultRegistration.PrimaryUrn, StringComparison.Ordinal);

        RegisteredMessageType polyRegistration = registry.Register<ISamplePolymorphicEvent>();
        Assert.AreEqual("urn:test:sample-polymorphic-event:v1", polyRegistration.PrimaryUrn);
    }

    [TestMethod]
    public void StartClientBatchConsumeActivity_SetsBatchTagsAndCapsLinksAt128()
    {
        var captured = new ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = static source => string.Equals(source.Name, ServiceBrokerDiagnostics.ActivitySourceName, StringComparison.Ordinal),
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = captured.Enqueue,
        };
        ActivitySource.AddActivityListener(listener);

        var envelopes = new List<MessageEnvelope>(136);
        var expectedFirstLinkedIds = new List<Guid>(128);

        // Include invalid/missing traceparent envelopes early to verify we still collect 128 valid links.
        envelopes.Add(CreateEnvelope(Guid.CreateVersion7(), traceParent: null));
        envelopes.Add(CreateEnvelope(Guid.CreateVersion7(), traceParent: "not-a-valid-traceparent"));

        for (int i = 0; i < 134; i++)
        {
            Guid messageId = i == 0 ? Guid.Empty : Guid.CreateVersion7();
            string traceParent = $"00-{i + 1:x32}-{i + 1:x16}-01";
            envelopes.Add(CreateEnvelope(messageId, traceParent, traceState: $"vendor=v{i}"));
            if (expectedFirstLinkedIds.Count < 128)
            {
                expectedFirstLinkedIds.Add(messageId);
            }
        }

        const string endpointName = "batch-orders-unit";
        const string messageTypeUrn = "urn:message:test:sample-order-event:v1";
        const long totalBytes = 12_345L;

        using (Activity? activity = ServiceBrokerDiagnostics.StartClientBatchConsumeActivity(
            endpointName,
            messageTypeUrn,
            ServiceBrokerDiagnostics.BatchCompletionModes.TimeLimit,
            envelopes,
            totalBytes))
        {
            Assert.IsNotNull(activity);
            Assert.AreEqual($"process {endpointName}", activity.DisplayName);
            Assert.AreEqual(ActivityKind.Consumer, activity.Kind);
        }

        Assert.IsTrue(captured.TryDequeue(out Activity? stopped));
        Assert.AreEqual(ServiceBrokerDiagnostics.MessagingSystem, stopped.GetTagItem(ServiceBrokerDiagnostics.Tags.MessagingSystem));
        Assert.AreEqual(ServiceBrokerDiagnostics.Operations.Process, stopped.GetTagItem(ServiceBrokerDiagnostics.Tags.MessagingOperationType));
        Assert.AreEqual(ServiceBrokerDiagnostics.Operations.Process, stopped.GetTagItem(ServiceBrokerDiagnostics.Tags.MessagingOperationName));
        Assert.AreEqual(endpointName, stopped.GetTagItem(ServiceBrokerDiagnostics.Tags.MessagingDestinationName));
        Assert.AreEqual(ServiceBrokerDiagnostics.Components.Client, stopped.GetTagItem(ServiceBrokerDiagnostics.Tags.ServiceBrokerComponent));
        Assert.AreEqual(messageTypeUrn, stopped.GetTagItem(ServiceBrokerDiagnostics.Tags.ServiceBrokerMessageType));
        Assert.AreEqual(envelopes.Count, stopped.GetTagItem(ServiceBrokerDiagnostics.Tags.MessagingBatchMessageCount));
        Assert.AreEqual(ServiceBrokerDiagnostics.BatchCompletionModes.TimeLimit, stopped.GetTagItem(ServiceBrokerDiagnostics.Tags.ServiceBrokerBatchCompletionMode));
        Assert.AreEqual(totalBytes, stopped.GetTagItem(ServiceBrokerDiagnostics.Tags.MessagingMessageBodySize));

        ActivityLink[] links = [.. stopped.Links];
        Assert.HasCount(128, links);

        // First linked envelope has Guid.Empty -> no messaging.message.id tag.
        Assert.IsFalse(links[0].Tags?.Any(static tag => string.Equals(tag.Key, ServiceBrokerDiagnostics.Tags.MessagingMessageId, StringComparison.Ordinal)) ?? false);
        Assert.AreEqual("vendor=v0", links[0].Context.TraceState);

        // Remaining links carry their respective messaging.message.id tag.
        for (int i = 1; i < links.Length; i++)
        {
            string? taggedMessageId = links[i].Tags?
                .FirstOrDefault(static tag => string.Equals(tag.Key, ServiceBrokerDiagnostics.Tags.MessagingMessageId, StringComparison.Ordinal))
                .Value as string;
            Assert.AreEqual(expectedFirstLinkedIds[i].ToString("D"), taggedMessageId);
        }
    }

    [TestMethod]
    public void RecordBatchConsumed_EmitsBothHistogramsWithBoundedTags()
    {
        var recordedSizes = new ConcurrentQueue<(int Value, Dictionary<string, object?> Tags)>();
        var recordedDurations = new ConcurrentQueue<(double Value, Dictionary<string, object?> Tags)>();

        using var meterListener = new MeterListener();
        meterListener.InstrumentPublished = (instrument, listener) =>
        {
            if (string.Equals(instrument.Meter.Name, ServiceBrokerMetrics.MeterName, StringComparison.Ordinal)
                && (string.Equals(instrument.Name, "servicebroker.batch.size", StringComparison.Ordinal)
                    || string.Equals(instrument.Name, "servicebroker.batch.process.duration", StringComparison.Ordinal)))
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        meterListener.SetMeasurementEventCallback<int>((instrument, measurement, tags, _) =>
        {
            if (string.Equals(instrument.Name, "servicebroker.batch.size", StringComparison.Ordinal))
            {
                recordedSizes.Enqueue((measurement, ToDictionary(tags)));
            }
        });
        meterListener.SetMeasurementEventCallback<double>((instrument, measurement, tags, _) =>
        {
            if (string.Equals(instrument.Name, "servicebroker.batch.process.duration", StringComparison.Ordinal))
            {
                recordedDurations.Enqueue((measurement, ToDictionary(tags)));
            }
        });
        meterListener.Start();

        string metricDestination = ServiceBrokerDiagnostics.GetMetricDestinationName("tmp-batch-123", isTemporary: true);
        ServiceBrokerMetrics.RecordBatchConsumed(
            metricDestination,
            ServiceBrokerDiagnostics.BatchCompletionModes.Shutdown,
            ServiceBrokerDiagnostics.Outcomes.Ack,
            batchSize: 42,
            durationMs: 18.75);

        Assert.IsTrue(recordedSizes.TryDequeue(out var sizeRecord));
        Assert.AreEqual(42, sizeRecord.Value);
        AssertBoundedBatchTags(sizeRecord.Tags, ServiceBrokerDiagnostics.TemporaryEndpointMetricLabel);

        Assert.IsTrue(recordedDurations.TryDequeue(out var durationRecord));
        Assert.AreEqual(18.75, durationRecord.Value);
        AssertBoundedBatchTags(durationRecord.Tags, ServiceBrokerDiagnostics.TemporaryEndpointMetricLabel);
    }

    private static void AssertBoundedBatchTags(Dictionary<string, object?> tags, string expectedDestination)
    {
        Assert.HasCount(4, tags);
        Assert.AreEqual(expectedDestination, tags[ServiceBrokerDiagnostics.Tags.MessagingDestinationName]);
        Assert.AreEqual(ServiceBrokerDiagnostics.BatchCompletionModes.Shutdown, tags[ServiceBrokerDiagnostics.Tags.ServiceBrokerBatchCompletionMode]);
        Assert.AreEqual(ServiceBrokerDiagnostics.Outcomes.Ack, tags[ServiceBrokerDiagnostics.Tags.ServiceBrokerOutcome]);
        Assert.AreEqual(ServiceBrokerDiagnostics.Components.Client, tags[ServiceBrokerDiagnostics.Tags.ServiceBrokerComponent]);
    }

    private static Dictionary<string, object?> ToDictionary(ReadOnlySpan<KeyValuePair<string, object?>> tags)
    {
        var result = new Dictionary<string, object?>(tags.Length, StringComparer.Ordinal);
        foreach (KeyValuePair<string, object?> tag in tags)
        {
            result[tag.Key] = tag.Value;
        }

        return result;
    }

    private static MessageEnvelope CreateEnvelope(Guid messageId, string? traceParent, string? traceState = null)
    {
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (traceParent is not null)
        {
            headers[ServiceBrokerHeaders.TraceParent] = traceParent;
        }

        if (traceState is not null)
        {
            headers[ServiceBrokerHeaders.TraceState] = traceState;
        }

        return new MessageEnvelope
        {
            MessageId = messageId,
            MessageType = "urn:message:test:sample-order-event:v1",
            SentAt = DateTimeOffset.UtcNow,
            SourceService = "unit-test",
            Headers = headers,
            Payload = JsonSerializer.SerializeToElement(new { sequence = 1 }),
        };
    }

    [MessageType("urn:test:sample-polymorphic-event:v1")]
    private interface ISamplePolymorphicEvent;

    private sealed record SampleOrderEvent(int Sequence) : ISamplePolymorphicEvent;

    private sealed class StubConsumeContext<TMessage>(TMessage message) : ConsumeContext<TMessage>
        where TMessage : class
    {
        public TMessage Message { get; } = message;

        public Guid MessageId { get; } = Guid.CreateVersion7();

        public string MessageType => "urn:message:test:sample-order-event:v1";

        public IReadOnlyList<string> MessageTypes { get; } = ["urn:message:test:sample-order-event:v1"];

        public int SchemaVersion => 1;

        public Guid? CorrelationId => null;

        public Guid? CausationId => null;

        public Guid? ConversationId => null;

        public DateTimeOffset SentAt { get; } = DateTimeOffset.UtcNow;

        public DateTimeOffset? ExpiresAt => null;

        public string SourceService => "unit-test";

        public string DestinationService => "//servicebroker.net/services/batch-orders-unit";

        public string? ResponseService => null;

        public IReadOnlyDictionary<string, string> Headers { get; } = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

        public CancellationToken CancellationToken => CancellationToken.None;

        public ServiceBrokerReceiveInfo BrokerInfo { get; } = new(
            DeliveryId: "del-1",
            ConversationGroupId: Guid.CreateVersion7(),
            ConversationHandle: Guid.CreateVersion7(),
            MessageSequenceNumber: 1,
            ServiceName: "//servicebroker.net/services/batch-orders-unit",
            ContractName: "contract",
            RetryAttempt: 0,
            RedeliveryAttempt: 0,
            LeaseExpiresAt: DateTimeOffset.UtcNow.AddSeconds(30));

        public Task RespondAsync<TResponse>(TResponse response, CancellationToken cancellationToken = default)
            where TResponse : class =>
            throw new NotSupportedException();

        public Task RespondAsync<TResponse>(TResponse response, Action<SendContext<TResponse>> configure, CancellationToken cancellationToken = default)
            where TResponse : class =>
            throw new NotSupportedException();

        public Task PublishAsync<T>(T msg, CancellationToken cancellationToken = default)
            where T : class =>
            throw new NotSupportedException();

        public Task PublishAsync<T>(T msg, Action<PublishContext<T>> configure, CancellationToken cancellationToken = default)
            where T : class =>
            throw new NotSupportedException();

        public Task PublishBatchAsync<T>(IEnumerable<T> messages, Action<PublishContext<T>>? configureEach = null, CancellationToken cancellationToken = default)
            where T : class =>
            throw new NotSupportedException();

        public ValueTask<ISendEndpoint> GetSendEndpointAsync(string endpointName, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<ScheduledMessageHandle> ScheduleSendAsync<T>(string endpointName, DateTimeOffset scheduledEnqueueTime, T msg, Action<SendContext<T>>? configure = null, CancellationToken cancellationToken = default)
            where T : class =>
            throw new NotSupportedException();

        public Task<ScheduledMessageHandle> ScheduleSendAsync<T>(string endpointName, TimeSpan delay, T msg, Action<SendContext<T>>? configure = null, CancellationToken cancellationToken = default)
            where T : class =>
            throw new NotSupportedException();

        public Task<ScheduledMessageHandle> SchedulePublishAsync<T>(DateTimeOffset scheduledEnqueueTime, T msg, Action<PublishContext<T>>? configure = null, CancellationToken cancellationToken = default)
            where T : class =>
            throw new NotSupportedException();

        public Task<ScheduledMessageHandle> SchedulePublishAsync<T>(TimeSpan delay, T msg, Action<PublishContext<T>>? configure = null, CancellationToken cancellationToken = default)
            where T : class =>
            throw new NotSupportedException();

        public Task<bool> CancelScheduledAsync(Guid tokenId, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
    }
}
