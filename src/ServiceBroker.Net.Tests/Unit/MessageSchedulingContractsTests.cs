using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Text.Json;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests verifying Wave 1 public scheduling contracts, DTOs, headers, diagnostics constants, and metrics.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
[DoNotParallelize]
public sealed class MessageSchedulingContractsTests
{
    [TestMethod]
    public void SendContextScheduledEnqueueTimeDefaultsNullAndIsInheritedByTypedContexts()
    {
        var baseContext = new SendContext();
        var sendContext = new SendContext<SampleMessage>(new SampleMessage("cmd"));
        var publishContext = new PublishContext<SampleMessage>(new SampleMessage("evt"));

        Assert.IsNull(baseContext.ScheduledEnqueueTime);
        Assert.IsNull(sendContext.ScheduledEnqueueTime);
        Assert.IsNull(publishContext.ScheduledEnqueueTime);

        var scheduledAt = new DateTimeOffset(2026, 12, 24, 12, 30, 0, TimeSpan.FromHours(2));
        sendContext.ScheduledEnqueueTime = scheduledAt;
        publishContext.ScheduledEnqueueTime = scheduledAt;

        Assert.AreEqual(scheduledAt, sendContext.ScheduledEnqueueTime);
        Assert.AreEqual(scheduledAt, publishContext.ScheduledEnqueueTime);
    }

    [TestMethod]
    public void HeaderAndDiagnosticsConstantsMatchExpectedCanonicalValues()
    {
        Assert.AreEqual("sb-scheduled-enqueue-time", ServiceBrokerHeaders.ScheduledEnqueueTime);
        Assert.StartsWith(ServiceBrokerHeaders.ReservedPrefix, ServiceBrokerHeaders.ScheduledEnqueueTime, StringComparison.Ordinal);

        Assert.AreEqual("servicebroker.schedule.token_id", ServiceBrokerDiagnostics.Tags.ServiceBrokerScheduleTokenId);
        Assert.AreEqual("schedule", ServiceBrokerDiagnostics.Operations.Schedule);
        Assert.AreEqual("cancel_schedule", ServiceBrokerDiagnostics.Operations.CancelSchedule);
    }

    [TestMethod]
    public void ScheduledMessageEnumsAndContractsExposeExpectedValues()
    {
        Assert.AreEqual(0, (int)ScheduledMessageOperationKind.Send);
        Assert.AreEqual(1, (int)ScheduledMessageOperationKind.Publish);

        Assert.AreEqual(0, (int)ScheduledMessageStatus.Pending);
        Assert.AreEqual(1, (int)ScheduledMessageStatus.Dispatched);
        Assert.AreEqual(2, (int)ScheduledMessageStatus.Cancelled);

        Guid tokenId = Guid.CreateVersion7();
        Guid messageId = Guid.CreateVersion7();
        var createdAtUtc = new DateTimeOffset(2026, 12, 24, 0, 0, 0, TimeSpan.Zero);
        DateTimeOffset scheduledAtUtc = createdAtUtc.AddMinutes(5);
        DateTimeOffset dispatchedAtUtc = scheduledAtUtc.AddSeconds(1);

        var handle = new ScheduledMessageHandle(tokenId, messageId, scheduledAtUtc);
        Assert.AreEqual(tokenId, handle.TokenId);
        Assert.AreEqual(messageId, handle.MessageId);
        Assert.AreEqual(scheduledAtUtc, handle.ScheduledEnqueueTimeUtc);

        using JsonDocument payloadDoc = JsonDocument.Parse("""{"orderId":"123"}""");
        var dto = new ScheduledMessageDto(
            tokenId,
            messageId,
            ScheduledMessageOperationKind.Send,
            "orders",
            "tenant-a",
            "urn:message:orders:create:v1",
            ["urn:message:orders:create:v1"],
            scheduledAtUtc,
            ScheduledMessageStatus.Pending,
            createdAtUtc,
            dispatchedAtUtc,
            new Dictionary<string, string> { [ServiceBrokerHeaders.ScheduledEnqueueTime] = scheduledAtUtc.ToString("O") },
            payloadDoc.RootElement.Clone(),
            PayloadRedacted: false);

        var listResponse = new ScheduledMessagesResponse(
            PayloadInspectionEnabled: true,
            Count: 1,
            TotalPendingCount: 3,
            Messages: [dto]);

        var cancelResponse = new CancelScheduledMessageResponse(tokenId, Cancelled: true);

        Assert.AreEqual("orders", listResponse.Messages[0].TargetEndpoint);
        Assert.AreEqual(ScheduledMessageOperationKind.Send, listResponse.Messages[0].OperationKind);
        Assert.AreEqual(ScheduledMessageStatus.Pending, listResponse.Messages[0].Status);
        Assert.AreEqual(dispatchedAtUtc, listResponse.Messages[0].DispatchedAtUtc);
        Assert.IsFalse(listResponse.Messages[0].PayloadRedacted);
        Assert.IsTrue(listResponse.PayloadInspectionEnabled);
        Assert.AreEqual(1, listResponse.Count);
        Assert.AreEqual(3, listResponse.TotalPendingCount);
        Assert.AreEqual(tokenId, cancelResponse.TokenId);
        Assert.IsTrue(cancelResponse.Cancelled);
    }

    [TestMethod]
    public void ScheduledMessageMetricsRecordExpectedInstrumentsAndTags()
    {
        var measurements = new ConcurrentQueue<(string InstrumentName, long Value, Dictionary<string, object?> Tags)>();

        using var listener = new MeterListener
        {
            InstrumentPublished = (instrument, meterListener) =>
            {
                if (string.Equals(instrument.Meter.Name, ServiceBrokerMetrics.MeterName, StringComparison.Ordinal)
                    && instrument.Name.StartsWith("servicebroker.messages.schedule", StringComparison.Ordinal))
                {
                    meterListener.EnableMeasurementEvents(instrument);
                }
            },
        };

        listener.SetMeasurementEventCallback<long>((instrument, measurement, tags, _) =>
        {
            var tagMap = new Dictionary<string, object?>(StringComparer.Ordinal);
            foreach (KeyValuePair<string, object?> tag in tags)
            {
                tagMap[tag.Key] = tag.Value;
            }

            measurements.Enqueue((instrument.Name, measurement, tagMap));
        });

        listener.Start();

        ServiceBrokerMetrics.RecordMessageScheduled("orders", ServiceBrokerDiagnostics.Components.Client);
        ServiceBrokerMetrics.RecordScheduledMessageDispatched("orders");
        ServiceBrokerMetrics.RecordScheduledMessageCancelled(ServiceBrokerDiagnostics.Components.Service);

        listener.RecordObservableInstruments();

        (string InstrumentName, long Value, Dictionary<string, object?> Tags)[] captured = [.. measurements];

        (string InstrumentName, long Value, Dictionary<string, object?> Tags) scheduled = captured.Single(static m => m.InstrumentName == "servicebroker.messages.scheduled");
        Assert.AreEqual(1L, scheduled.Value);
        Assert.AreEqual("orders", scheduled.Tags[ServiceBrokerDiagnostics.Tags.MessagingDestinationName]);
        Assert.AreEqual(ServiceBrokerDiagnostics.Components.Client, scheduled.Tags[ServiceBrokerDiagnostics.Tags.ServiceBrokerComponent]);

        (string InstrumentName, long Value, Dictionary<string, object?> Tags) dispatched = captured.Single(static m => m.InstrumentName == "servicebroker.messages.schedule_dispatched");
        Assert.AreEqual(1L, dispatched.Value);
        Assert.AreEqual("orders", dispatched.Tags[ServiceBrokerDiagnostics.Tags.MessagingDestinationName]);

        (string InstrumentName, long Value, Dictionary<string, object?> Tags) cancelled = captured.Single(static m => m.InstrumentName == "servicebroker.messages.schedule_cancelled");
        Assert.AreEqual(1L, cancelled.Value);
        Assert.AreEqual(ServiceBrokerDiagnostics.Components.Service, cancelled.Tags[ServiceBrokerDiagnostics.Tags.ServiceBrokerComponent]);
    }

    private sealed record SampleMessage(string Text);
}
