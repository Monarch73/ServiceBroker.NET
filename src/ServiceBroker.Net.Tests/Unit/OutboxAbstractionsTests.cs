using System.Diagnostics.Metrics;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Outbox;

namespace ServiceBroker.Net.Tests.Unit;

[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class OutboxAbstractionsTests
{
    [TestMethod]
    public void OutboxOptions_ExposesExpectedDefaults()
    {
        var options = new OutboxOptions();

        Assert.AreEqual(TimeSpan.FromSeconds(1), options.QueryDelay);
        Assert.AreEqual(100, options.QueryMessageLimit);
        Assert.AreEqual(TimeSpan.FromSeconds(30), options.LockDuration);
        Assert.AreEqual(TimeSpan.FromDays(3), options.DuplicateDetectionWindow);
        Assert.AreEqual(TimeSpan.FromDays(7), options.OutboxRetentionWindow);
        Assert.AreEqual(TimeSpan.FromHours(1), options.InboxCleanupInterval);
        Assert.AreEqual(1_000, options.CleanupBatchSize);
        Assert.AreEqual(TimeSpan.FromSeconds(1), options.DeliveryRetryBaseDelay);
        Assert.AreEqual(TimeSpan.FromSeconds(60), options.DeliveryRetryMaxDelay);
        Assert.IsFalse(options.DisableDeliveryService);
        Assert.IsFalse(options.DisableInboxCleanupService);
    }

    [TestMethod]
    public void OutboxConcurrencyException_DerivesFromServiceBrokerException()
    {
        var inner = new InvalidOperationException("inner");
        var exception = new OutboxConcurrencyException("conflict", inner);

        Assert.IsInstanceOfType<ServiceBrokerException>(exception);
        Assert.AreEqual("conflict", exception.Message);
        Assert.AreSame(inner, exception.InnerException);
    }

    [TestMethod]
    public void ServiceBrokerOutboxMetrics_EmitsAllCountersOnSharedServiceBrokerMeter()
    {
        var observed = new Dictionary<string, long>(StringComparer.Ordinal);
        using MeterListener listener = new();
        listener.InstrumentPublished = (instrument, meterListener) =>
        {
            if (instrument.Meter == ServiceBrokerMetrics.Meter
                && (instrument.Name.StartsWith("servicebroker.outbox.", StringComparison.Ordinal)
                    || instrument.Name.StartsWith("servicebroker.inbox.", StringComparison.Ordinal)))
            {
                meterListener.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((instrument, measurement, _, _) =>
        {
            observed[instrument.Name] = observed.GetValueOrDefault(instrument.Name) + measurement;
        });
        listener.Start();

        ServiceBrokerOutboxMetrics.RecordOutboxEnqueued(OutboxOperationKind.Send, 2);
        ServiceBrokerOutboxMetrics.RecordOutboxDelivered(OutboxOperationKind.Publish, 3);
        ServiceBrokerOutboxMetrics.RecordOutboxDeliveryFailure(OutboxOperationKind.Send, 1);
        ServiceBrokerOutboxMetrics.RecordInboxProcessed("orders");
        ServiceBrokerOutboxMetrics.RecordInboxDuplicateSkipped("orders");
        ServiceBrokerOutboxMetrics.RecordInboxPurged(5);
        ServiceBrokerOutboxMetrics.RecordOutboxPurged(7);
        ServiceBrokerOutboxMetrics.RecordInboxPurged(0);
        ServiceBrokerOutboxMetrics.RecordOutboxPurged(0);

        Assert.AreEqual(2, observed[ServiceBrokerOutboxMetrics.OutboxEnqueuedName]);
        Assert.AreEqual(3, observed[ServiceBrokerOutboxMetrics.OutboxDeliveredName]);
        Assert.AreEqual(1, observed[ServiceBrokerOutboxMetrics.OutboxDeliveryFailuresName]);
        Assert.AreEqual(1, observed[ServiceBrokerOutboxMetrics.InboxProcessedName]);
        Assert.AreEqual(1, observed[ServiceBrokerOutboxMetrics.InboxDuplicatesSkippedName]);
        Assert.AreEqual(5, observed[ServiceBrokerOutboxMetrics.InboxPurgedName]);
        Assert.AreEqual(7, observed[ServiceBrokerOutboxMetrics.OutboxPurgedName]);
    }
}
