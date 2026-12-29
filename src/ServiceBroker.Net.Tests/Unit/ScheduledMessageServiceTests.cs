using System.Diagnostics.CodeAnalysis;
using System.Diagnostics.Metrics;
using System.Text.Json;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Management;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Security;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests for Wave 2 scheduling engine: <see cref="ScheduledMessageService"/>, <see cref="ScheduledMessageWorker"/>,
/// <see cref="MessageSettlementProcessor"/> <c>downstream_schedules</c>, <see cref="ScheduledMessageManagementService"/>,
/// and <see cref="PipelineDiagnosticsService"/>.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ScheduledMessageServiceTests
{
    private const string ValidConnectionString = "Server=localhost;Database=sb_ut;Integrated Security=true;TrustServerCertificate=true;";
    private static readonly DateTimeOffset FixedNow = new(2026, 6, 15, 12, 0, 0, TimeSpan.Zero);
    private static readonly string[] ExpectedFirstSiblingSavepoint = ["sb_sched_0"];

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task ScheduleAsync_SubSecondPositiveDelay_RoundsUpToOneSecond()
    {
        using var fixture = new SchedulerTestFixture();
        ReadOnlyMemory<byte> envelopeBytes = fixture.CreateEnvelopeBytes();

        ScheduledMessageResult result = await fixture.Service.ScheduleAsync(
            new ScheduleMessageCommand(
                TokenId: Guid.Empty,
                OperationKind: ScheduledMessageOperationKind.Send,
                EndpointName: "orders",
                PartitionKey: "p1",
                MessageTypes: [],
                EnvelopeJsonUtf8: envelopeBytes,
                ScheduledEnqueueTimeUtc: FixedNow.AddMilliseconds(150)),
            TestContext.CancellationToken);

        Assert.IsFalse(result.DispatchedImmediately);
        Assert.AreNotEqual(Guid.Empty, result.TokenId);
        Assert.HasCount(1, fixture.Store.Inserted);
        Assert.HasCount(1, fixture.Transport.Timers);
        Assert.AreEqual(1, fixture.Transport.Timers[0].TimeoutSeconds);
        Assert.IsEmpty(fixture.Dispatcher.Sent);
    }

    [TestMethod]
    public async Task ScheduleAsync_FractionalPositiveDelay_UsesCeiling()
    {
        using var fixture = new SchedulerTestFixture();
        ReadOnlyMemory<byte> envelopeBytes = fixture.CreateEnvelopeBytes();

        ScheduledMessageResult result = await fixture.Service.ScheduleAsync(
            new ScheduleMessageCommand(
                TokenId: Guid.CreateVersion7(),
                OperationKind: ScheduledMessageOperationKind.Publish,
                EndpointName: null,
                PartitionKey: null,
                MessageTypes: ["urn:message:orders:created:v1"],
                EnvelopeJsonUtf8: envelopeBytes,
                ScheduledEnqueueTimeUtc: FixedNow.AddMilliseconds(1200)),
            TestContext.CancellationToken);

        Assert.IsFalse(result.DispatchedImmediately);
        Assert.HasCount(1, fixture.Transport.Timers);
        Assert.AreEqual(2, fixture.Transport.Timers[0].TimeoutSeconds);
        Assert.AreEqual(ScheduledMessageOperationKind.Publish, fixture.Store.Inserted[0].OperationKind);
    }

    [TestMethod]
    public async Task ScheduleAsync_PastOrZeroDelay_DispatchesImmediatelyWithoutTimer()
    {
        using var fixture = new SchedulerTestFixture();
        ReadOnlyMemory<byte> envelopeBytes = fixture.CreateEnvelopeBytes();

        ScheduledMessageResult pastResult = await fixture.Service.ScheduleAsync(
            new ScheduleMessageCommand(
                TokenId: Guid.CreateVersion7(),
                OperationKind: ScheduledMessageOperationKind.Send,
                EndpointName: "orders",
                PartitionKey: null,
                MessageTypes: [],
                EnvelopeJsonUtf8: envelopeBytes,
                ScheduledEnqueueTimeUtc: FixedNow.AddSeconds(-5)),
            TestContext.CancellationToken);

        ScheduledMessageResult zeroResult = await fixture.Service.ScheduleAsync(
            new ScheduleMessageCommand(
                TokenId: Guid.CreateVersion7(),
                OperationKind: ScheduledMessageOperationKind.Publish,
                EndpointName: null,
                PartitionKey: null,
                MessageTypes: ["urn:message:orders:created:v1"],
                EnvelopeJsonUtf8: envelopeBytes,
                ScheduledEnqueueTimeUtc: FixedNow),
            TestContext.CancellationToken);

        Assert.IsTrue(pastResult.DispatchedImmediately);
        Assert.IsTrue(zeroResult.DispatchedImmediately);
        Assert.IsEmpty(fixture.Store.Inserted);
        Assert.IsEmpty(fixture.Transport.Timers);
        Assert.HasCount(1, fixture.Dispatcher.Sent);
        Assert.HasCount(1, fixture.Dispatcher.Published);
    }

    [TestMethod]
    public async Task ScheduleAsync_DelayExceedingIntMaxSeconds_ThrowsConfigurationException()
    {
        using var fixture = new SchedulerTestFixture();
        ReadOnlyMemory<byte> envelopeBytes = fixture.CreateEnvelopeBytes();

        await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(async () =>
            await fixture.Service.ScheduleAsync(
                new ScheduleMessageCommand(
                    TokenId: Guid.CreateVersion7(),
                    OperationKind: ScheduledMessageOperationKind.Send,
                    EndpointName: "orders",
                    PartitionKey: null,
                    MessageTypes: [],
                    EnvelopeJsonUtf8: envelopeBytes,
                    ScheduledEnqueueTimeUtc: FixedNow.AddSeconds((double)int.MaxValue + 10)),
                TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task CancelAsync_PendingMessageReturnsTrueAndEndsDialog_RepeatedOrEmptyReturnsFalse()
    {
        using var fixture = new SchedulerTestFixture();
        ReadOnlyMemory<byte> envelopeBytes = fixture.CreateEnvelopeBytes();

        ScheduledMessageResult scheduled = await fixture.Service.ScheduleAsync(
            new ScheduleMessageCommand(
                TokenId: Guid.Empty,
                OperationKind: ScheduledMessageOperationKind.Send,
                EndpointName: "orders",
                PartitionKey: null,
                MessageTypes: [],
                EnvelopeJsonUtf8: envelopeBytes,
                ScheduledEnqueueTimeUtc: FixedNow.AddSeconds(30)),
            TestContext.CancellationToken);

        int txBefore = fixture.TransactionFactory.AutonomousTransactionCount;
        bool firstCancel = await fixture.Service.CancelAsync(scheduled.TokenId, TestContext.CancellationToken);
        int txAfterFirst = fixture.TransactionFactory.AutonomousTransactionCount;
        IBrokerTransactionContext? storeCancelTx = fixture.Store.LastCancelTransaction;
        IBrokerTransactionContext? endDialogTx = fixture.Transport.LastEndConversationTransaction;

        bool secondCancel = await fixture.Service.CancelAsync(scheduled.TokenId, TestContext.CancellationToken);
        int txAfterSecond = fixture.TransactionFactory.AutonomousTransactionCount;
        bool emptyCancel = await fixture.Service.CancelAsync(Guid.Empty, TestContext.CancellationToken);

        Assert.IsTrue(firstCancel);
        Assert.IsFalse(secondCancel);
        Assert.IsFalse(emptyCancel);
        Assert.AreEqual(2, txAfterFirst - txBefore, "CancelAsync must run store cancel and EndConversation in two separate autonomous transactions.");
        Assert.IsNotNull(storeCancelTx);
        Assert.IsNotNull(endDialogTx);
        Assert.AreNotSame(storeCancelTx, endDialogTx, "CancelAsync must never hold [sb].[ScheduledMessages] and dialog locks in the same transaction.");
        Assert.AreEqual(1, txAfterSecond - txAfterFirst, "Miss cancel must only run the store lookup transaction.");
        Assert.HasCount(1, fixture.Transport.EndedHandles);
        Assert.AreEqual(fixture.Transport.Timers[0].Handle, fixture.Transport.EndedHandles[0]);
    }

    [TestMethod]
    [DoNotParallelize]
    public async Task CancelAsync_DialogCloseFailureOrCancelledCallerToken_StillReturnsTrueAndRecordsMetric()
    {
        long cancelledMetricCount = 0;
        using var meterListener = new MeterListener();
        meterListener.InstrumentPublished = (instrument, listener) =>
        {
            if (instrument.Meter.Name == ServiceBrokerMetrics.MeterName
                && instrument.Name == "servicebroker.messages.schedule_cancelled")
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        meterListener.SetMeasurementEventCallback<long>((_, measurement, tags, _) =>
        {
            foreach (KeyValuePair<string, object?> tag in tags)
            {
                if (tag.Key == ServiceBrokerDiagnostics.Tags.ServiceBrokerComponent
                    && string.Equals(tag.Value as string, ServiceBrokerDiagnostics.Components.Service, StringComparison.Ordinal))
                {
                    Interlocked.Add(ref cancelledMetricCount, measurement);
                    break;
                }
            }
        });
        meterListener.Start();

        using var fixture = new SchedulerTestFixture();
        ReadOnlyMemory<byte> envelopeBytes = fixture.CreateEnvelopeBytes();

        ScheduledMessageResult firstScheduled = await fixture.Service.ScheduleAsync(
            new ScheduleMessageCommand(
                TokenId: Guid.Empty,
                OperationKind: ScheduledMessageOperationKind.Send,
                EndpointName: "orders",
                PartitionKey: null,
                MessageTypes: [],
                EnvelopeJsonUtf8: envelopeBytes,
                ScheduledEnqueueTimeUtc: FixedNow.AddSeconds(30)),
            TestContext.CancellationToken);

        ScheduledMessageResult secondScheduled = await fixture.Service.ScheduleAsync(
            new ScheduleMessageCommand(
                TokenId: Guid.Empty,
                OperationKind: ScheduledMessageOperationKind.Send,
                EndpointName: "orders",
                PartitionKey: null,
                MessageTypes: [],
                EnvelopeJsonUtf8: envelopeBytes,
                ScheduledEnqueueTimeUtc: FixedNow.AddSeconds(30)),
            TestContext.CancellationToken);

        // Case 1: Tx2 dialog close throws a transient exception.
        fixture.Transport.OnEndConversation = static (_, _) =>
            throw new InvalidOperationException("Simulated transient dialog close failure.");

        bool cancelledOnError = await fixture.Service.CancelAsync(firstScheduled.TokenId, TestContext.CancellationToken);
        Assert.IsTrue(cancelledOnError);
        Assert.AreEqual(1, Interlocked.Read(ref cancelledMetricCount));

        // Case 2: Caller token is cancelled after Tx1 commits; Tx2 must receive an unlinked, non-cancelled token.
        using var callerCts = new CancellationTokenSource();
        CancellationToken observedTx2Token = default;
        fixture.Store.OnAfterCancel = () => callerCts.Cancel();
        fixture.Transport.OnEndConversation = (_, ct) =>
        {
            observedTx2Token = ct;
            return Task.CompletedTask;
        };

        bool cancelledAfterCallerCancel = await fixture.Service.CancelAsync(secondScheduled.TokenId, callerCts.Token);
        Assert.IsTrue(cancelledAfterCallerCancel);
        Assert.IsTrue(callerCts.IsCancellationRequested);
        Assert.IsFalse(observedTx2Token.IsCancellationRequested, "Tx2 dialog close must use a bounded token unlinked from the caller.");
        Assert.AreEqual(2, Interlocked.Read(ref cancelledMetricCount));
    }

    [TestMethod]
    public async Task ScheduledMessageWorker_PermanentDispatchFailure_MarksFailedEndsDialogAndContinues()
    {
        using var fixture = new SchedulerTestFixture(deleteCompletedScheduledMessages: false);
        ReadOnlyMemory<byte> envelopeBytes = fixture.CreateEnvelopeBytes();

        ScheduledMessageResult poisoned = await fixture.Service.ScheduleAsync(
            new ScheduleMessageCommand(
                TokenId: Guid.Empty,
                OperationKind: ScheduledMessageOperationKind.Publish,
                EndpointName: null,
                PartitionKey: null,
                MessageTypes: ["urn:message:orders:poison:v1"],
                EnvelopeJsonUtf8: envelopeBytes,
                ScheduledEnqueueTimeUtc: FixedNow.AddSeconds(10)),
            TestContext.CancellationToken);

        ScheduledMessageResult healthy = await fixture.Service.ScheduleAsync(
            new ScheduleMessageCommand(
                TokenId: Guid.Empty,
                OperationKind: ScheduledMessageOperationKind.Send,
                EndpointName: "orders",
                PartitionKey: "pk-ok",
                MessageTypes: [],
                EnvelopeJsonUtf8: envelopeBytes,
                ScheduledEnqueueTimeUtc: FixedNow.AddSeconds(10)),
            TestContext.CancellationToken);

        fixture.Dispatcher.ThrowOnPublish = new MessageSerializationException("Header count 65 exceeds maximum 64.");

        Guid poisonedHandle = fixture.Transport.Timers[0].Handle;
        Guid healthyHandle = fixture.Transport.Timers[1].Handle;
        fixture.Transport.EnqueueReceiveBatch(
        [
            CreateTimerMessage(poisonedHandle, fixture.Model.SchedulerServiceUri, fixture.Model.SchedulerContractUri),
            CreateTimerMessage(healthyHandle, fixture.Model.SchedulerServiceUri, fixture.Model.SchedulerContractUri),
        ]);

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        var worker = new ScheduledMessageWorker(
            fixture.TopologyProvider,
            fixture.Dispatcher,
            fixture.Store,
            fixture.TransactionFactory,
            fixture.Transport,
            fixture.Options,
            new ServiceBrokerSystemMessageHandler(fixture.Transport),
            NullLogger<ScheduledMessageWorker>.Instance,
            fixture.TimeProvider);

        fixture.Transport.OnEmptyReceive = () => cts.Cancel();
        await worker.StartAsync(cts.Token);
        await worker.ExecuteTask!.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        await worker.StopAsync(CancellationToken.None);

        Assert.AreEqual(1, worker.DispatchedCount);
        Assert.HasCount(1, fixture.Dispatcher.Sent);
        Assert.AreEqual("pk-ok", fixture.Dispatcher.Sent[0].PartitionKey);
        Assert.HasCount(2, fixture.Transport.EndedHandles);
        CollectionAssert.Contains(fixture.Transport.EndedHandles, poisonedHandle);
        CollectionAssert.Contains(fixture.Transport.EndedHandles, healthyHandle);
        Assert.AreEqual(ScheduledMessageStatus.Failed, fixture.Store.Inserted.Single(r => r.TokenId == poisoned.TokenId).Status);
        Assert.AreEqual(ScheduledMessageStatus.Dispatched, fixture.Store.Inserted.Single(r => r.TokenId == healthy.TokenId).Status);
    }

    [TestMethod]
    public async Task ScheduledMessageWorker_DefaultDeleteCompleted_StillRetainsFailedRowForPermanentAndCorruptSubscriptionErrors()
    {
        using var fixture = new SchedulerTestFixture(deleteCompletedScheduledMessages: true);
        ReadOnlyMemory<byte> envelopeBytes = fixture.CreateEnvelopeBytes();

        ScheduledMessageResult serializationFail = await fixture.Service.ScheduleAsync(
            new ScheduleMessageCommand(
                TokenId: Guid.Empty,
                OperationKind: ScheduledMessageOperationKind.Publish,
                EndpointName: null,
                PartitionKey: null,
                MessageTypes: ["urn:message:orders:bad-hdr:v1"],
                EnvelopeJsonUtf8: envelopeBytes,
                ScheduledEnqueueTimeUtc: FixedNow.AddSeconds(10)),
            TestContext.CancellationToken);

        ScheduledMessageResult corruptSubFail = await fixture.Service.ScheduleAsync(
            new ScheduleMessageCommand(
                TokenId: Guid.Empty,
                OperationKind: ScheduledMessageOperationKind.Publish,
                EndpointName: null,
                PartitionKey: null,
                MessageTypes: ["urn:message:orders:corrupt-sub:v1"],
                EnvelopeJsonUtf8: envelopeBytes,
                ScheduledEnqueueTimeUtc: FixedNow.AddSeconds(10)),
            TestContext.CancellationToken);

        ScheduledMessageResult healthy = await fixture.Service.ScheduleAsync(
            new ScheduleMessageCommand(
                TokenId: Guid.Empty,
                OperationKind: ScheduledMessageOperationKind.Send,
                EndpointName: "orders",
                PartitionKey: "pk-default-ok",
                MessageTypes: [],
                EnvelopeJsonUtf8: envelopeBytes,
                ScheduledEnqueueTimeUtc: FixedNow.AddSeconds(10)),
            TestContext.CancellationToken);

        fixture.Dispatcher.ThrowOnPublishByType = messageTypes =>
            messageTypes.Contains("urn:message:orders:corrupt-sub:v1", StringComparer.Ordinal)
                ? new CorruptSubscriptionException("urn:message:orders:corrupt-sub:v1", "//servicebroker.net/services/broken")
                : new MessageSerializationException("Header count 65 exceeds maximum 64.");

        Guid hdrHandle = fixture.Transport.Timers[0].Handle;
        Guid corruptHandle = fixture.Transport.Timers[1].Handle;
        Guid healthyHandle = fixture.Transport.Timers[2].Handle;
        fixture.Transport.EnqueueReceiveBatch(
        [
            CreateTimerMessage(hdrHandle, fixture.Model.SchedulerServiceUri, fixture.Model.SchedulerContractUri),
            CreateTimerMessage(corruptHandle, fixture.Model.SchedulerServiceUri, fixture.Model.SchedulerContractUri),
            CreateTimerMessage(healthyHandle, fixture.Model.SchedulerServiceUri, fixture.Model.SchedulerContractUri),
        ]);

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        var worker = new ScheduledMessageWorker(
            fixture.TopologyProvider,
            fixture.Dispatcher,
            fixture.Store,
            fixture.TransactionFactory,
            fixture.Transport,
            fixture.Options,
            new ServiceBrokerSystemMessageHandler(fixture.Transport),
            NullLogger<ScheduledMessageWorker>.Instance,
            fixture.TimeProvider);

        fixture.Transport.OnEmptyReceive = () => cts.Cancel();
        await worker.StartAsync(cts.Token);
        await worker.ExecuteTask!.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        await worker.StopAsync(CancellationToken.None);

        Assert.AreEqual(1, worker.DispatchedCount);
        Assert.HasCount(1, fixture.Dispatcher.Sent);
        Assert.AreEqual("pk-default-ok", fixture.Dispatcher.Sent[0].PartitionKey);
        CollectionAssert.Contains(fixture.Transport.EndedHandles, hdrHandle);
        CollectionAssert.Contains(fixture.Transport.EndedHandles, corruptHandle);
        CollectionAssert.Contains(fixture.Transport.EndedHandles, healthyHandle);

        ScheduledMessageRecord retainedHdr = fixture.Store.Inserted.Single(r => r.TokenId == serializationFail.TokenId);
        Assert.AreEqual(ScheduledMessageStatus.Failed, retainedHdr.Status);
        Assert.AreEqual(hdrHandle, retainedHdr.ConversationHandle);
        Assert.AreEqual(FixedNow, retainedHdr.DispatchedAtUtc);

        ScheduledMessageRecord retainedCorrupt = fixture.Store.Inserted.Single(r => r.TokenId == corruptSubFail.TokenId);
        Assert.AreEqual(ScheduledMessageStatus.Failed, retainedCorrupt.Status);
        Assert.AreEqual(corruptHandle, retainedCorrupt.ConversationHandle);
        Assert.AreEqual(FixedNow, retainedCorrupt.DispatchedAtUtc);

        Assert.IsFalse(fixture.Store.Inserted.Any(r => r.TokenId == healthy.TokenId));
    }

    [TestMethod]
    public async Task ScheduledMessageWorker_MissingTargetEndpoint_MarksFailedWithoutPoisoning()
    {
        using var fixture = new SchedulerTestFixture(deleteCompletedScheduledMessages: true);
        Guid tokenId = Guid.CreateVersion7();
        Guid timerHandle = Guid.CreateVersion7();
        await fixture.Store.InsertAsync(
            new FakeBrokerTransactionContext(),
            fixture.Model.SchemaName,
            tokenId,
            timerHandle,
            ScheduledMessageOperationKind.Send,
            targetEndpoint: null,
            partitionKey: null,
            messageTypes: null,
            fixture.CreateEnvelopeBytes(),
            FixedNow.AddSeconds(10).UtcDateTime,
            FixedNow.UtcDateTime,
            TestContext.CancellationToken);

        fixture.Transport.EnqueueReceiveBatch(
            [CreateTimerMessage(timerHandle, fixture.Model.SchedulerServiceUri, fixture.Model.SchedulerContractUri)]);

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        var worker = new ScheduledMessageWorker(
            fixture.TopologyProvider,
            fixture.Dispatcher,
            fixture.Store,
            fixture.TransactionFactory,
            fixture.Transport,
            fixture.Options,
            new ServiceBrokerSystemMessageHandler(fixture.Transport),
            NullLogger<ScheduledMessageWorker>.Instance,
            fixture.TimeProvider);

        fixture.Transport.OnEmptyReceive = () => cts.Cancel();
        await worker.StartAsync(cts.Token);
        await worker.ExecuteTask!.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        await worker.StopAsync(CancellationToken.None);

        Assert.AreEqual(0, worker.DispatchedCount);
        CollectionAssert.Contains(fixture.Transport.EndedHandles, timerHandle);
        Assert.AreEqual(ScheduledMessageStatus.Failed, fixture.Store.Inserted.Single(r => r.TokenId == tokenId).Status);
    }

    [TestMethod]
    public async Task ScheduledMessageWorker_InvalidOperationException_TreatedAsTransientAndRetried()
    {
        using var fixture = new SchedulerTestFixture(deleteCompletedScheduledMessages: true);
        fixture.Options.Value.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(1);
        fixture.Options.Value.SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(5);
        ReadOnlyMemory<byte> envelopeBytes = fixture.CreateEnvelopeBytes();

        ScheduledMessageResult scheduled = await fixture.Service.ScheduleAsync(
            new ScheduleMessageCommand(
                TokenId: Guid.Empty,
                OperationKind: ScheduledMessageOperationKind.Send,
                EndpointName: "orders",
                PartitionKey: "pk-pool",
                MessageTypes: [],
                EnvelopeJsonUtf8: envelopeBytes,
                ScheduledEnqueueTimeUtc: FixedNow.AddSeconds(10)),
            TestContext.CancellationToken);

        Guid timerHandle = fixture.Transport.Timers[0].Handle;
        ScheduledMessageRecord originalRow = fixture.Store.Inserted.Single(r => r.TokenId == scheduled.TokenId);
        int sendAttempts = 0;
        fixture.Dispatcher.OnSend = () =>
        {
            if (Interlocked.Increment(ref sendAttempts) == 1)
            {
                // In SQL Server, throwing inside the receive transaction rolls back the DELETE in ClaimForDispatchAsync.
                // Simulate that rollback on the in-memory store for attempt 1.
                Assert.IsEmpty(fixture.Transport.EndedHandles, "Transient InvalidOperationException must not end the timer dialog.");
                fixture.Store.Inserted.Add(originalRow);
                throw new InvalidOperationException("Timeout expired. The timeout period elapsed prior to obtaining a connection from the pool.");
            }
        };

        // Attempt 1 fails with InvalidOperationException (not committed / not ended).
        // Attempt 2 succeeds cleanly.
        fixture.Transport.EnqueueReceiveBatch(
            [CreateTimerMessage(timerHandle, fixture.Model.SchedulerServiceUri, fixture.Model.SchedulerContractUri)]);
        fixture.Transport.EnqueueReceiveBatch(
            [CreateTimerMessage(timerHandle, fixture.Model.SchedulerServiceUri, fixture.Model.SchedulerContractUri)]);

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        var worker = new ScheduledMessageWorker(
            fixture.TopologyProvider,
            fixture.Dispatcher,
            fixture.Store,
            fixture.TransactionFactory,
            fixture.Transport,
            fixture.Options,
            new ServiceBrokerSystemMessageHandler(fixture.Transport),
            NullLogger<ScheduledMessageWorker>.Instance,
            fixture.TimeProvider);

        fixture.Transport.OnEmptyReceive = () => cts.Cancel();
        await worker.StartAsync(cts.Token);
        await worker.ExecuteTask!.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        await worker.StopAsync(CancellationToken.None);

        Assert.AreEqual(2, sendAttempts);
        Assert.AreEqual(1, worker.DispatchedCount);
        Assert.HasCount(1, fixture.Dispatcher.Sent);
        Assert.AreEqual("pk-pool", fixture.Dispatcher.Sent[0].PartitionKey);
        CollectionAssert.Contains(fixture.Transport.EndedHandles, timerHandle);
        Assert.IsTrue(fixture.TransactionFactory.EnsureXactAbortOffRequested);
        Assert.HasCount(1, fixture.TransactionFactory.RolledBackSavepoints);
        Assert.HasCount(1, fixture.Transport.Timers.Skip(1).ToList());
        Assert.IsFalse(fixture.Store.Inserted.Any(r => r.TokenId == scheduled.TokenId && r.Status == ScheduledMessageStatus.Failed));
    }

    [TestMethod]
    public async Task ScheduledMessageWorker_TransientFailureMoreThanFiveTimes_CommitsZeroOuterRollbacksWithGrowingTimerDelays()
    {
        using var fixture = new SchedulerTestFixture(deleteCompletedScheduledMessages: true);
        fixture.Options.Value.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(500);
        fixture.Options.Value.SqlReconnectMaxDelay = TimeSpan.FromSeconds(30);
        ReadOnlyMemory<byte> envelopeBytes = fixture.CreateEnvelopeBytes();

        ScheduledMessageResult scheduled = await fixture.Service.ScheduleAsync(
            new ScheduleMessageCommand(
                TokenId: Guid.Empty,
                OperationKind: ScheduledMessageOperationKind.Send,
                EndpointName: "orders",
                PartitionKey: "pk-6x",
                MessageTypes: [],
                EnvelopeJsonUtf8: envelopeBytes,
                ScheduledEnqueueTimeUtc: FixedNow.AddSeconds(10)),
            TestContext.CancellationToken);

        Guid timerHandle = fixture.Transport.Timers[0].Handle;
        ScheduledMessageRecord originalRow = fixture.Store.Inserted.Single(r => r.TokenId == scheduled.TokenId);
        fixture.TransactionFactory.OnRollbackToSavepoint = _ =>
        {
            if (!fixture.Store.Inserted.Any(r => r.TokenId == scheduled.TokenId))
            {
                fixture.Store.Inserted.Add(originalRow);
            }
        };

        int sendAttempts = 0;
        fixture.Dispatcher.OnSend = () =>
        {
            if (Interlocked.Increment(ref sendAttempts) <= 6)
            {
                throw new InvalidOperationException("Timeout expired. The timeout period elapsed prior to obtaining a connection from the pool.");
            }
        };

        for (int i = 0; i < 7; i++)
        {
            fixture.Transport.EnqueueReceiveBatch(
                [CreateTimerMessage(timerHandle, fixture.Model.SchedulerServiceUri, fixture.Model.SchedulerContractUri)]);
        }

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        var worker = new ScheduledMessageWorker(
            fixture.TopologyProvider,
            fixture.Dispatcher,
            fixture.Store,
            fixture.TransactionFactory,
            fixture.Transport,
            fixture.Options,
            new ServiceBrokerSystemMessageHandler(fixture.Transport),
            NullLogger<ScheduledMessageWorker>.Instance,
            fixture.TimeProvider);

        fixture.Transport.OnEmptyReceive = () => cts.Cancel();
        await worker.StartAsync(cts.Token);
        await worker.ExecuteTask!.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        await worker.StopAsync(CancellationToken.None);

        Assert.AreEqual(7, sendAttempts);
        Assert.IsTrue(fixture.TransactionFactory.EnsureXactAbortOffRequested);
        Assert.HasCount(6, fixture.TransactionFactory.RolledBackSavepoints);
        Assert.AreEqual(0, fixture.TransactionFactory.RollbackCount, "Committable transient failures must cause zero outer rollbacks.");
        Assert.AreEqual(8, fixture.TransactionFactory.CommitCount, "Expected 7 timer batch commits plus 1 final empty-receive commit.");
        int[] retryDelays = [.. fixture.Transport.Timers.Skip(1).Select(static t => t.TimeoutSeconds)];
        Assert.HasCount(6, retryDelays);
        Assert.AreEqual(1, retryDelays[0]);
        Assert.AreEqual(2, retryDelays[1]);
        Assert.IsGreaterThanOrEqualTo(3, retryDelays[2]);
        Assert.IsGreaterThanOrEqualTo(6, retryDelays[3]);
        Assert.IsGreaterThanOrEqualTo(12, retryDelays[4]);
        Assert.IsGreaterThanOrEqualTo(23, retryDelays[5]);
        Assert.AreEqual(1, worker.DispatchedCount);
        CollectionAssert.AreEqual(new[] { timerHandle }, fixture.Transport.EndedHandles);
    }

    [TestMethod]
    public async Task ScheduledMessageWorker_TransientFailureInBatch_DoesNotAffectHealthySiblingInSameBatch()
    {
        using var fixture = new SchedulerTestFixture(deleteCompletedScheduledMessages: true);
        fixture.Options.Value.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(500);
        fixture.Options.Value.SqlReconnectMaxDelay = TimeSpan.FromSeconds(5);
        ReadOnlyMemory<byte> envelopeBytes = fixture.CreateEnvelopeBytes();

        ScheduledMessageResult failing = await fixture.Service.ScheduleAsync(
            new ScheduleMessageCommand(
                TokenId: Guid.Empty,
                OperationKind: ScheduledMessageOperationKind.Send,
                EndpointName: "orders",
                PartitionKey: "pk-fail",
                MessageTypes: [],
                EnvelopeJsonUtf8: envelopeBytes,
                ScheduledEnqueueTimeUtc: FixedNow.AddSeconds(10)),
            TestContext.CancellationToken);

        await fixture.Service.ScheduleAsync(
            new ScheduleMessageCommand(
                TokenId: Guid.Empty,
                OperationKind: ScheduledMessageOperationKind.Send,
                EndpointName: "orders",
                PartitionKey: "pk-ok",
                MessageTypes: [],
                EnvelopeJsonUtf8: envelopeBytes,
                ScheduledEnqueueTimeUtc: FixedNow.AddSeconds(10)),
            TestContext.CancellationToken);

        Guid failingHandle = fixture.Transport.Timers[0].Handle;
        Guid healthyHandle = fixture.Transport.Timers[1].Handle;
        ScheduledMessageRecord failingRow = fixture.Store.Inserted.Single(r => r.TokenId == failing.TokenId);
        fixture.TransactionFactory.OnRollbackToSavepoint = _ =>
        {
            if (!fixture.Store.Inserted.Any(r => r.TokenId == failing.TokenId))
            {
                fixture.Store.Inserted.Add(failingRow);
            }
        };

        int sendCall = 0;
        fixture.Dispatcher.OnSend = () =>
        {
            if (Interlocked.Increment(ref sendCall) == 1)
            {
                throw new InvalidOperationException("Pool exhausted for first sibling.");
            }
        };

        fixture.Transport.EnqueueReceiveBatch(
        [
            CreateTimerMessage(failingHandle, fixture.Model.SchedulerServiceUri, fixture.Model.SchedulerContractUri),
            CreateTimerMessage(healthyHandle, fixture.Model.SchedulerServiceUri, fixture.Model.SchedulerContractUri),
        ]);

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        var worker = new ScheduledMessageWorker(
            fixture.TopologyProvider,
            fixture.Dispatcher,
            fixture.Store,
            fixture.TransactionFactory,
            fixture.Transport,
            fixture.Options,
            new ServiceBrokerSystemMessageHandler(fixture.Transport),
            NullLogger<ScheduledMessageWorker>.Instance,
            fixture.TimeProvider);

        fixture.Transport.OnEmptyReceive = () => cts.Cancel();
        await worker.StartAsync(cts.Token);
        await worker.ExecuteTask!.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        await worker.StopAsync(CancellationToken.None);

        Assert.AreEqual(1, worker.DispatchedCount);
        Assert.HasCount(1, fixture.Dispatcher.Sent);
        Assert.AreEqual("pk-ok", fixture.Dispatcher.Sent[0].PartitionKey);
        CollectionAssert.AreEqual(ExpectedFirstSiblingSavepoint, fixture.TransactionFactory.RolledBackSavepoints);
        CollectionAssert.AreEqual(new[] { healthyHandle }, fixture.Transport.EndedHandles);
        Assert.IsTrue(fixture.Transport.Timers.Skip(2).Any(t => t.Handle == failingHandle));
        Assert.IsTrue(fixture.Store.Inserted.Any(r => r.TokenId == failing.TokenId && r.Status == ScheduledMessageStatus.Pending));
    }

    [TestMethod]
    public async Task ScheduledMessageWorker_CancelledMessageAfterTransientFailure_StaysCancelled()
    {
        using var fixture = new SchedulerTestFixture(deleteCompletedScheduledMessages: true);
        ReadOnlyMemory<byte> envelopeBytes = fixture.CreateEnvelopeBytes();

        ScheduledMessageResult scheduled = await fixture.Service.ScheduleAsync(
            new ScheduleMessageCommand(
                TokenId: Guid.Empty,
                OperationKind: ScheduledMessageOperationKind.Send,
                EndpointName: "orders",
                PartitionKey: "pk-cancel",
                MessageTypes: [],
                EnvelopeJsonUtf8: envelopeBytes,
                ScheduledEnqueueTimeUtc: FixedNow.AddSeconds(10)),
            TestContext.CancellationToken);

        Guid timerHandle = fixture.Transport.Timers[0].Handle;
        ScheduledMessageRecord originalRow = fixture.Store.Inserted.Single(r => r.TokenId == scheduled.TokenId);
        fixture.TransactionFactory.OnRollbackToSavepoint = _ =>
        {
            if (!fixture.Store.Inserted.Any(r => r.TokenId == scheduled.TokenId))
            {
                fixture.Store.Inserted.Add(originalRow);
            }
        };

        fixture.Dispatcher.OnSend = () => throw new InvalidOperationException("Temporary pool exhaustion.");

        fixture.Transport.EnqueueReceiveBatch(
            [CreateTimerMessage(timerHandle, fixture.Model.SchedulerServiceUri, fixture.Model.SchedulerContractUri)]);

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        var worker = new ScheduledMessageWorker(
            fixture.TopologyProvider,
            fixture.Dispatcher,
            fixture.Store,
            fixture.TransactionFactory,
            fixture.Transport,
            fixture.Options,
            new ServiceBrokerSystemMessageHandler(fixture.Transport),
            NullLogger<ScheduledMessageWorker>.Instance,
            fixture.TimeProvider);

        fixture.Transport.OnEmptyReceive = () => cts.Cancel();
        await worker.StartAsync(cts.Token);
        await worker.ExecuteTask!.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        await worker.StopAsync(CancellationToken.None);

        Assert.IsTrue(await fixture.Service.CancelAsync(scheduled.TokenId, TestContext.CancellationToken));
        fixture.Dispatcher.OnSend = null;
        fixture.Transport.EnqueueReceiveBatch(
            [CreateTimerMessage(timerHandle, fixture.Model.SchedulerServiceUri, fixture.Model.SchedulerContractUri)]);

        using var cts2 = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        var worker2 = new ScheduledMessageWorker(
            fixture.TopologyProvider,
            fixture.Dispatcher,
            fixture.Store,
            fixture.TransactionFactory,
            fixture.Transport,
            fixture.Options,
            new ServiceBrokerSystemMessageHandler(fixture.Transport),
            NullLogger<ScheduledMessageWorker>.Instance,
            fixture.TimeProvider);

        fixture.Transport.OnEmptyReceive = () => cts2.Cancel();
        await worker2.StartAsync(cts2.Token);
        await worker2.ExecuteTask!.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        await worker2.StopAsync(CancellationToken.None);

        Assert.AreEqual(0, worker2.DispatchedCount);
        Assert.IsEmpty(fixture.Dispatcher.Sent);
        CollectionAssert.Contains(fixture.Transport.EndedHandles, timerHandle);
    }

    [TestMethod]
    public async Task ScheduledMessageWorker_DoomedTransactionDuringTransientFailure_FallsBackToOuterRollback()
    {
        using var fixture = new SchedulerTestFixture(deleteCompletedScheduledMessages: true);
        fixture.Options.Value.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(1);
        fixture.Options.Value.SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(5);
        ReadOnlyMemory<byte> envelopeBytes = fixture.CreateEnvelopeBytes();

        ScheduledMessageResult scheduled = await fixture.Service.ScheduleAsync(
            new ScheduleMessageCommand(
                TokenId: Guid.Empty,
                OperationKind: ScheduledMessageOperationKind.Send,
                EndpointName: "orders",
                PartitionKey: "pk-doomed",
                MessageTypes: [],
                EnvelopeJsonUtf8: envelopeBytes,
                ScheduledEnqueueTimeUtc: FixedNow.AddSeconds(10)),
            TestContext.CancellationToken);

        Guid timerHandle = fixture.Transport.Timers[0].Handle;
        ScheduledMessageRecord originalRow = fixture.Store.Inserted.Single(r => r.TokenId == scheduled.TokenId);
        fixture.TransactionFactory.CanRollbackToSavepoint = false;

        int sendAttempts = 0;
        fixture.Dispatcher.OnSend = () =>
        {
            if (Interlocked.Increment(ref sendAttempts) == 1)
            {
                fixture.Store.Inserted.Add(originalRow);
                throw new InvalidOperationException("Doomed transaction failure.");
            }
        };

        fixture.Transport.EnqueueReceiveBatch(
            [CreateTimerMessage(timerHandle, fixture.Model.SchedulerServiceUri, fixture.Model.SchedulerContractUri)]);
        fixture.Transport.EnqueueReceiveBatch(
            [CreateTimerMessage(timerHandle, fixture.Model.SchedulerServiceUri, fixture.Model.SchedulerContractUri)]);

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        var worker = new ScheduledMessageWorker(
            fixture.TopologyProvider,
            fixture.Dispatcher,
            fixture.Store,
            fixture.TransactionFactory,
            fixture.Transport,
            fixture.Options,
            new ServiceBrokerSystemMessageHandler(fixture.Transport),
            NullLogger<ScheduledMessageWorker>.Instance,
            fixture.TimeProvider);

        fixture.Transport.OnEmptyReceive = () => cts.Cancel();
        await worker.StartAsync(cts.Token);
        await worker.ExecuteTask!.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        await worker.StopAsync(CancellationToken.None);

        Assert.AreEqual(2, sendAttempts);
        Assert.AreEqual(1, worker.DispatchedCount);
        Assert.HasCount(1, fixture.Transport.Timers, "Doomed tx must NOT re-arm timer on the doomed transaction.");
        Assert.AreEqual(2, fixture.TransactionFactory.CommitCount, "Expected commit only on attempt 2 and final empty receive.");
        CollectionAssert.Contains(fixture.Transport.EndedHandles, timerHandle);
    }

    [TestMethod]
    public async Task ScheduledMessageWorker_DialogTimerDispatchesSendAndPublishAndIgnoresCancelled()
    {
        using var fixture = new SchedulerTestFixture();
        ReadOnlyMemory<byte> envelopeBytes = fixture.CreateEnvelopeBytes();

        ScheduledMessageResult sendScheduled = await fixture.Service.ScheduleAsync(
            new ScheduleMessageCommand(
                TokenId: Guid.Empty,
                OperationKind: ScheduledMessageOperationKind.Send,
                EndpointName: "orders",
                PartitionKey: "pk-1",
                MessageTypes: [],
                EnvelopeJsonUtf8: envelopeBytes,
                ScheduledEnqueueTimeUtc: FixedNow.AddSeconds(10)),
            TestContext.CancellationToken);

        ScheduledMessageResult publishScheduled = await fixture.Service.ScheduleAsync(
            new ScheduleMessageCommand(
                TokenId: Guid.Empty,
                OperationKind: ScheduledMessageOperationKind.Publish,
                EndpointName: null,
                PartitionKey: null,
                MessageTypes: ["urn:message:orders:created:v1"],
                EnvelopeJsonUtf8: envelopeBytes,
                ScheduledEnqueueTimeUtc: FixedNow.AddSeconds(10)),
            TestContext.CancellationToken);

        Guid sendHandle = fixture.Transport.Timers[0].Handle;
        Guid publishHandle = fixture.Transport.Timers[1].Handle;
        Guid cancelledHandle = Guid.CreateVersion7();

        fixture.Transport.EnqueueReceiveBatch(
        [
            CreateTimerMessage(sendHandle, fixture.Model.SchedulerServiceUri, fixture.Model.SchedulerContractUri),
            CreateTimerMessage(publishHandle, fixture.Model.SchedulerServiceUri, fixture.Model.SchedulerContractUri),
            CreateTimerMessage(cancelledHandle, fixture.Model.SchedulerServiceUri, fixture.Model.SchedulerContractUri),
        ]);

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        var worker = new ScheduledMessageWorker(
            fixture.TopologyProvider,
            fixture.Dispatcher,
            fixture.Store,
            fixture.TransactionFactory,
            fixture.Transport,
            fixture.Options,
            new ServiceBrokerSystemMessageHandler(fixture.Transport),
            NullLogger<ScheduledMessageWorker>.Instance,
            fixture.TimeProvider);

        fixture.Transport.OnEmptyReceive = () => cts.Cancel();
        await worker.StartAsync(cts.Token);
        await worker.ExecuteTask!.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        await worker.StopAsync(CancellationToken.None);

        Assert.AreNotEqual(Guid.Empty, sendScheduled.TokenId);
        Assert.AreNotEqual(Guid.Empty, publishScheduled.TokenId);
        Assert.AreEqual(2, worker.DispatchedCount);
        Assert.HasCount(1, fixture.Dispatcher.Sent);
        Assert.AreEqual("pk-1", fixture.Dispatcher.Sent[0].PartitionKey);
        Assert.HasCount(1, fixture.Dispatcher.Published);
        Assert.HasCount(3, fixture.Transport.EndedHandles);
        CollectionAssert.Contains(fixture.Transport.EndedHandles, sendHandle);
        CollectionAssert.Contains(fixture.Transport.EndedHandles, publishHandle);
        CollectionAssert.Contains(fixture.Transport.EndedHandles, cancelledHandle);
    }

    [TestMethod]
    public async Task MessageSettlementProcessor_AckExecutesDownstreamSchedulesOnSameTransaction()
    {
        using var fixture = new SchedulerTestFixture();
        ReadOnlyMemory<byte> envelopeBytes = fixture.CreateEnvelopeBytes();
        using var pipelineState = new ReceivePipelineState(fixture.Options);
        var processor = new MessageSettlementProcessor(
            fixture.TopologyProvider,
            fixture.Transport,
            fixture.Dispatcher,
            fixture.Service,
            fixture.Options,
            fixture.Serializer,
            new DeadLetterRouter(new StubDialogPool()),
            new DelayedRetryScheduler(new StubDelayedRetryStore(), fixture.Transport, fixture.Serializer),
            new PoisonMessageGuard(),
            pipelineState,
            new BrokerAuthorizer(new EndpointAclEvaluator(Options.Create(new BrokerSecurityOptions())), NullLogger<BrokerAuthorizer>.Instance),
            NullLogger<MessageSettlementProcessor>.Instance,
            fixture.TimeProvider);

        Guid tokenId = Guid.CreateVersion7();
        var ack = new DeliveryAckPayload(
            DeliveryId: "d-1",
            DownstreamSends: [],
            DownstreamPublishes: [],
            ResponseEnvelopeJsonUtf8: ReadOnlyMemory<byte>.Empty,
            DownstreamSchedules:
            [
                new DownstreamScheduleItem(
                    TokenId: tokenId,
                    OperationKind: ScheduledMessageOperationKind.Send,
                    EndpointName: "orders",
                    PartitionKey: "k1",
                    MessageTypes: [],
                    EnvelopeJsonUtf8: envelopeBytes,
                    ScheduledEnqueueTimeUtc: FixedNow.AddSeconds(15),
                    Envelope: null),
            ]);

        var tx = new FakeBrokerTransactionContext();
        ReceivedBrokerMessage received = CreateTimerMessage(Guid.CreateVersion7(), fixture.Model.Endpoints[0].ServiceUri, fixture.Model.MessagingContractUri);

        SettlementOutcome outcome = await processor.ProcessSettlementAsync(
            fixture.Model.Endpoints[0],
            tx,
            received,
            parsedEnvelope: null,
            redeliveryAttempt: 0,
            savepointName: "sp_0",
            deliveryId: "d-1",
            expectsResponse: false,
            new DeliverySettlement(SettlementKind.Ack, Ack: ack),
            new CreditWindow(1),
            new HashSet<Guid>(),
            TestContext.CancellationToken);

        Assert.IsTrue(outcome.CommitMessage);
        Assert.IsFalse(outcome.RollbackOuterTransaction);
        Assert.HasCount(1, fixture.Store.Inserted);
        Assert.AreEqual(tokenId, fixture.Store.Inserted[0].TokenId);
    }

    [TestMethod]
    public async Task ScheduledMessageManagementService_RedactsByDefaultAndEnforcesReadOnlyMode()
    {
        using var fixture = new SchedulerTestFixture();
        ReadOnlyMemory<byte> secretEnvelope = fixture.CreateEnvelopeBytes(
            new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                ["Authorization"] = "Bearer super-secret-token",
                ["x-trace"] = "trace-123",
            });

        ScheduledMessageResult scheduled = await fixture.Service.ScheduleAsync(
            new ScheduleMessageCommand(
                TokenId: Guid.CreateVersion7(),
                OperationKind: ScheduledMessageOperationKind.Send,
                EndpointName: "orders",
                PartitionKey: null,
                MessageTypes: [],
                EnvelopeJsonUtf8: secretEnvelope,
                ScheduledEnqueueTimeUtc: FixedNow.AddMinutes(5)),
            TestContext.CancellationToken);

        var redactedMgmt = new ScheduledMessageManagementService(
            fixture.TopologyProvider,
            fixture.Store,
            fixture.Service,
            fixture.Serializer,
            Options.Create(new ManagementOptions { EnablePayloadInspection = false, ReadOnlyMode = true }));

        ScheduledMessagesResponse redactedResponse = await redactedMgmt.ListScheduledMessagesAsync(10, TestContext.CancellationToken);
        Assert.IsFalse(redactedResponse.PayloadInspectionEnabled);
        Assert.AreEqual(1, redactedResponse.Count);
        Assert.AreEqual(1, redactedResponse.TotalPendingCount);
        Assert.IsTrue(redactedResponse.Messages[0].PayloadRedacted);
        Assert.IsNull(redactedResponse.Messages[0].Payload);
        Assert.AreEqual("[REDACTED]", redactedResponse.Messages[0].Headers!["Authorization"]);
        Assert.AreEqual("trace-123", redactedResponse.Messages[0].Headers!["x-trace"]);

        await Assert.ThrowsExactlyAsync<ManagementOperationForbiddenException>(() =>
            redactedMgmt.CancelScheduledMessageAsync(scheduled.TokenId.ToString("D"), TestContext.CancellationToken));

        var writableMgmt = new ScheduledMessageManagementService(
            fixture.TopologyProvider,
            fixture.Store,
            fixture.Service,
            fixture.Serializer,
            Options.Create(new ManagementOptions { EnablePayloadInspection = true, ReadOnlyMode = false }));

        ScheduledMessagesResponse inspectedResponse = await writableMgmt.ListScheduledMessagesAsync(9999, TestContext.CancellationToken);
        Assert.IsTrue(inspectedResponse.PayloadInspectionEnabled);
        Assert.IsFalse(inspectedResponse.Messages[0].PayloadRedacted);
        Assert.IsNotNull(inspectedResponse.Messages[0].Payload);

        await Assert.ThrowsExactlyAsync<ManagementOperationValidationException>(() =>
            writableMgmt.CancelScheduledMessageAsync("not-a-guid", TestContext.CancellationToken));

        CancelScheduledMessageResponse cancelResponse = await writableMgmt.CancelScheduledMessageAsync(
            scheduled.TokenId.ToString("D"),
            TestContext.CancellationToken);
        Assert.IsTrue(cancelResponse.Cancelled);
        Assert.AreEqual(scheduled.TokenId, cancelResponse.TokenId);
    }

    [TestMethod]
    public async Task PipelineDiagnosticsService_ExcludesSchedulerQueueAndReportsPositionalCounts()
    {
        using var fixture = new SchedulerTestFixture();
        await fixture.Service.ScheduleAsync(
            new ScheduleMessageCommand(
                TokenId: Guid.CreateVersion7(),
                OperationKind: ScheduledMessageOperationKind.Send,
                EndpointName: "orders",
                PartitionKey: null,
                MessageTypes: [],
                EnvelopeJsonUtf8: fixture.CreateEnvelopeBytes(),
                ScheduledEnqueueTimeUtc: FixedNow.AddSeconds(60)),
            TestContext.CancellationToken);

        var catalog = new FakeCatalogStore
        {
            Snapshot = new BrokerDiagnosticsCatalogSnapshot(
                IsBrokerEnabled: true,
                QueueStats: new Dictionary<string, (bool, long)>(StringComparer.OrdinalIgnoreCase)
                {
                    ["q_orders"] = (true, 2),
                    ["q_orders_dlq"] = (true, 0),
                    ["q_retry"] = (true, 3),
                    ["q_broker_bus"] = (true, 4),
                    ["q_scheduler"] = (true, 7),
                },
                QueueServiceUris: new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
                ConversationStates: [],
                TransmissionErrors: []),
        };

        var diagnostics = new PipelineDiagnosticsService(
            fixture.TopologyProvider,
            catalog,
            fixture.Store,
            new FakeSubscriptionRegistry(),
            new FakeReceiveEndpointDiagnostics(),
            Options.Create(new ManagementOptions()),
            fixture.TimeProvider);

        PipelineOverviewDto overview = await diagnostics.GetOverviewAsync(TestContext.CancellationToken);

        Assert.AreEqual(7, overview.SchedulerQueueDepth);
        Assert.AreEqual(1, overview.PendingScheduledMessageCount);
        Assert.HasCount(1, overview.Endpoints);
        Assert.AreEqual("orders", overview.Endpoints[0].EndpointName);
    }

    [TestMethod]
    public async Task ScheduleAsync_RejectsEmptyEnvelopeInvalidEndpointAndOversizedPayload()
    {
        using var fixture = new SchedulerTestFixture(maxMessageSizeBytes: 64);
        ReadOnlyMemory<byte> envelopeBytes = fixture.CreateEnvelopeBytes();

        await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(async () =>
            await fixture.Service.ScheduleAsync(
                new ScheduleMessageCommand(
                    TokenId: Guid.CreateVersion7(),
                    OperationKind: ScheduledMessageOperationKind.Send,
                    EndpointName: "orders",
                    PartitionKey: null,
                    MessageTypes: [],
                    EnvelopeJsonUtf8: ReadOnlyMemory<byte>.Empty,
                    ScheduledEnqueueTimeUtc: FixedNow.AddSeconds(10)),
                TestContext.CancellationToken));

        await Assert.ThrowsExactlyAsync<MessageTooLargeException>(async () =>
            await fixture.Service.ScheduleAsync(
                new ScheduleMessageCommand(
                    TokenId: Guid.CreateVersion7(),
                    OperationKind: ScheduledMessageOperationKind.Send,
                    EndpointName: "orders",
                    PartitionKey: null,
                    MessageTypes: [],
                    EnvelopeJsonUtf8: envelopeBytes,
                    ScheduledEnqueueTimeUtc: FixedNow.AddSeconds(10)),
                TestContext.CancellationToken));

        using var normalFixture = new SchedulerTestFixture();
        ReadOnlyMemory<byte> validEnvelope = normalFixture.CreateEnvelopeBytes();

        await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(async () =>
            await normalFixture.Service.ScheduleAsync(
                new ScheduleMessageCommand(
                    TokenId: Guid.CreateVersion7(),
                    OperationKind: ScheduledMessageOperationKind.Send,
                    EndpointName: string.Empty,
                    PartitionKey: null,
                    MessageTypes: [],
                    EnvelopeJsonUtf8: validEnvelope,
                    ScheduledEnqueueTimeUtc: FixedNow.AddSeconds(10)),
                TestContext.CancellationToken));

        await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(async () =>
            await normalFixture.Service.ScheduleAsync(
                new ScheduleMessageCommand(
                    TokenId: Guid.CreateVersion7(),
                    OperationKind: ScheduledMessageOperationKind.Send,
                    EndpointName: "bad]; DROP TABLE x;--",
                    PartitionKey: null,
                    MessageTypes: [],
                    EnvelopeJsonUtf8: validEnvelope,
                    ScheduledEnqueueTimeUtc: FixedNow.AddSeconds(10)),
                TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task CancelAndWorker_RespectDeleteCompletedScheduledMessagesFlag()
    {
        // deleteCompleted == true (default): rows removed on cancel and dispatch.
        using var deleteFixture = new SchedulerTestFixture(deleteCompletedScheduledMessages: true);
        ReadOnlyMemory<byte> deleteEnv = deleteFixture.CreateEnvelopeBytes();

        ScheduledMessageResult toCancelDelete = await deleteFixture.Service.ScheduleAsync(
            new ScheduleMessageCommand(Guid.CreateVersion7(), ScheduledMessageOperationKind.Send, "orders", null, [], deleteEnv, FixedNow.AddSeconds(10)),
            TestContext.CancellationToken);
        Assert.IsTrue(await deleteFixture.Service.CancelAsync(toCancelDelete.TokenId, TestContext.CancellationToken));
        Assert.IsEmpty(deleteFixture.Store.Inserted);

        // deleteCompleted == false: rows retained with Status = Cancelled / Dispatched and DispatchedAtUtc set.
        using var retainFixture = new SchedulerTestFixture(deleteCompletedScheduledMessages: false);
        ReadOnlyMemory<byte> retainEnv = retainFixture.CreateEnvelopeBytes();

        ScheduledMessageResult toCancelRetain = await retainFixture.Service.ScheduleAsync(
            new ScheduleMessageCommand(Guid.CreateVersion7(), ScheduledMessageOperationKind.Send, "orders", null, [], retainEnv, FixedNow.AddSeconds(10)),
            TestContext.CancellationToken);
        _ = await retainFixture.Service.ScheduleAsync(
            new ScheduleMessageCommand(Guid.CreateVersion7(), ScheduledMessageOperationKind.Send, "orders", null, [], retainEnv, FixedNow.AddSeconds(10)),
            TestContext.CancellationToken);

        Assert.IsTrue(await retainFixture.Service.CancelAsync(toCancelRetain.TokenId, TestContext.CancellationToken));
        Guid dispatchHandle = retainFixture.Transport.Timers[1].Handle;
        retainFixture.Transport.EnqueueReceiveBatch(
            [CreateTimerMessage(dispatchHandle, retainFixture.Model.SchedulerServiceUri, retainFixture.Model.SchedulerContractUri)]);

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        var worker = new ScheduledMessageWorker(
            retainFixture.TopologyProvider,
            retainFixture.Dispatcher,
            retainFixture.Store,
            retainFixture.TransactionFactory,
            retainFixture.Transport,
            retainFixture.Options,
            new ServiceBrokerSystemMessageHandler(retainFixture.Transport),
            NullLogger<ScheduledMessageWorker>.Instance,
            retainFixture.TimeProvider);

        retainFixture.Transport.OnEmptyReceive = () => cts.Cancel();
        await worker.StartAsync(cts.Token);
        await worker.ExecuteTask!.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        await worker.StopAsync(CancellationToken.None);

        Assert.HasCount(2, retainFixture.Store.Inserted);
        Assert.AreEqual(ScheduledMessageStatus.Cancelled, retainFixture.Store.Inserted[0].Status);
        Assert.IsNull(retainFixture.Store.Inserted[0].DispatchedAtUtc);
        Assert.AreEqual(ScheduledMessageStatus.Dispatched, retainFixture.Store.Inserted[1].Status);
        Assert.AreEqual(FixedNow, retainFixture.Store.Inserted[1].DispatchedAtUtc);
        Assert.IsFalse(await retainFixture.Service.CancelAsync(retainFixture.Store.Inserted[1].TokenId, TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task ScheduledMessageWorker_HandlesEndDialogAndErrorSystemMessagesCleanly()
    {
        using var fixture = new SchedulerTestFixture();
        Guid endDialogHandle = Guid.CreateVersion7();
        Guid errorHandle = Guid.CreateVersion7();

        fixture.Transport.EnqueueReceiveBatch(
        [
            new ReceivedBrokerMessage(
                ConversationGroupId: Guid.CreateVersion7(),
                ConversationHandle: endDialogHandle,
                MessageSequenceNumber: 1,
                MessageTypeName: ServiceBrokerSystemMessageTypes.EndDialog,
                MessageBody: ReadOnlyMemory<byte>.Empty,
                ServiceName: fixture.Model.SchedulerServiceUri,
                ContractName: fixture.Model.SchedulerContractUri,
                QueuingOrder: 1),
            new ReceivedBrokerMessage(
                ConversationGroupId: Guid.CreateVersion7(),
                ConversationHandle: errorHandle,
                MessageSequenceNumber: 2,
                MessageTypeName: ServiceBrokerSystemMessageTypes.Error,
                MessageBody: "<Error xmlns=\"http://schemas.microsoft.com/SQL/ServiceBroker/Error\"><Code>-8489</Code><Description>Test error</Description></Error>"u8.ToArray(),
                ServiceName: fixture.Model.SchedulerServiceUri,
                ContractName: fixture.Model.SchedulerContractUri,
                QueuingOrder: 2),
        ]);

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        var worker = new ScheduledMessageWorker(
            fixture.TopologyProvider,
            fixture.Dispatcher,
            fixture.Store,
            fixture.TransactionFactory,
            fixture.Transport,
            fixture.Options,
            new ServiceBrokerSystemMessageHandler(fixture.Transport),
            NullLogger<ScheduledMessageWorker>.Instance,
            fixture.TimeProvider);

        fixture.Transport.OnEmptyReceive = () => cts.Cancel();
        await worker.StartAsync(cts.Token);
        await worker.ExecuteTask!.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        await worker.StopAsync(CancellationToken.None);

        Assert.AreEqual(0, worker.DispatchedCount);
        Assert.IsEmpty(fixture.Dispatcher.Sent);
        Assert.IsEmpty(fixture.Dispatcher.Published);
        Assert.HasCount(2, fixture.Transport.EndedHandles);
        CollectionAssert.Contains(fixture.Transport.EndedHandles, endDialogHandle);
        CollectionAssert.Contains(fixture.Transport.EndedHandles, errorHandle);
    }

    private static ReceivedBrokerMessage CreateTimerMessage(Guid handle, string serviceUri, string contractUri) =>
        new(
            ConversationGroupId: Guid.CreateVersion7(),
            ConversationHandle: handle,
            MessageSequenceNumber: 1,
            MessageTypeName: ServiceBrokerSystemMessageTypes.DialogTimer,
            MessageBody: ReadOnlyMemory<byte>.Empty,
            ServiceName: serviceUri,
            ContractName: contractUri,
            QueuingOrder: 1);

    private sealed class SchedulerTestFixture : IDisposable
    {
        public SchedulerTestFixture(
            bool deleteCompletedScheduledMessages = true,
            int? maxMessageSizeBytes = null)
        {
            var opts = new SqlServerTransportOptions
            {
                ConnectionString = ValidConnectionString,
                DeleteCompletedScheduledMessages = deleteCompletedScheduledMessages,
                Endpoints = { new EndpointTopologyDefinition("orders") },
            };
            if (maxMessageSizeBytes is { } maxBytes)
            {
                opts.MaxMessageSizeBytes = maxBytes;
            }
            Options = Microsoft.Extensions.Options.Options.Create(opts);
            Model = TopologyModel.Build(opts.ToTopologyOptions());
            TopologyProvider = new FakeTopologyStateProvider(Model);
            Store = new InMemoryScheduledMessageStore();
            TransactionFactory = new FakeBrokerTransactionFactory();
            Transport = new FakeServiceBrokerTransport();
            Dispatcher = new FakeBrokerMessageDispatcher();
            Serializer = new SystemTextJsonMessageSerializer();
            TimeProvider = new FixedTimeProvider(FixedNow);
            Service = new ScheduledMessageService(
                TopologyProvider,
                Dispatcher,
                Store,
                TransactionFactory,
                Transport,
                Serializer,
                Options,
                NullLogger<ScheduledMessageService>.Instance,
                TimeProvider);
        }

        public IOptions<SqlServerTransportOptions> Options { get; }
        public TopologyModel Model { get; }
        public FakeTopologyStateProvider TopologyProvider { get; }
        public InMemoryScheduledMessageStore Store { get; }
        public FakeBrokerTransactionFactory TransactionFactory { get; }
        public FakeServiceBrokerTransport Transport { get; }
        public FakeBrokerMessageDispatcher Dispatcher { get; }
        public SystemTextJsonMessageSerializer Serializer { get; }
        public FixedTimeProvider TimeProvider { get; }
        public ScheduledMessageService Service { get; }

        public ReadOnlyMemory<byte> CreateEnvelopeBytes(IReadOnlyDictionary<string, string>? headers = null)
        {
            using JsonDocument doc = JsonDocument.Parse("""{"orderId":42}""");
            var envelope = new MessageEnvelope
            {
                EnvelopeVersion = MessageEnvelope.CurrentVersion,
                MessageId = Guid.CreateVersion7(),
                MessageType = "urn:message:orders:create:v1",
                MessageTypes = ["urn:message:orders:create:v1"],
                SchemaVersion = 1,
                SentAt = FixedNow,
                SourceService = Model.BusInitiatorServiceUri,
                ContentType = Serializer.ContentType,
                Headers = headers ?? new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
                Payload = doc.RootElement.Clone(),
            };
            return Serializer.SerializeEnvelope(envelope);
        }

        public void Dispose()
        {
        }
    }

    private sealed class FixedTimeProvider(DateTimeOffset now) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => now;
    }

    private sealed class FakeTopologyStateProvider(ITopologyModel model) : ITopologyStateProvider
    {
        public string ServiceInstanceId => "svc-ut";
        public ITopologyModel CurrentModel => model;
        public bool IsInitialized => true;
        public Task InitializeAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<EndpointTopologyModel> RegisterEndpointAsync(string endpointName, bool enableNativePoisonHandling = true, CancellationToken cancellationToken = default) =>
            Task.FromResult(model.Endpoints.Single(e => e.EndpointName == endpointName));
        public string ResolveTargetServiceUri(string endpointName) =>
            TopologyModel.FormatEndpointServiceUri(model.ServicePrefix, endpointName);
        public bool TryExtractEndpointName(string serviceUri, [NotNullWhen(true)] out string? endpointName) =>
            TopologyModel.TryExtractEndpointSlugFromServiceUri(serviceUri, out endpointName);
    }

    private sealed class InMemoryScheduledMessageStore : IScheduledMessageStore
    {
        public List<ScheduledMessageRecord> Inserted { get; } = [];
        public IBrokerTransactionContext? LastCancelTransaction { get; private set; }
        public Action? OnAfterCancel { get; set; }

        public Task InsertAsync(
            IBrokerTransactionContext transaction,
            string schemaName,
            Guid tokenId,
            Guid conversationHandle,
            ScheduledMessageOperationKind operationKind,
            string? targetEndpoint,
            string? partitionKey,
            IReadOnlyList<string>? messageTypes,
            ReadOnlyMemory<byte> envelopeJsonUtf8,
            DateTime scheduledEnqueueTimeUtc,
            DateTime createdAtUtc,
            CancellationToken cancellationToken = default)
        {
            Inserted.Add(new ScheduledMessageRecord(
                tokenId,
                conversationHandle,
                operationKind,
                targetEndpoint,
                partitionKey,
                messageTypes ?? [],
                envelopeJsonUtf8,
                new DateTimeOffset(DateTime.SpecifyKind(scheduledEnqueueTimeUtc, DateTimeKind.Utc), TimeSpan.Zero),
                ScheduledMessageStatus.Pending,
                new DateTimeOffset(DateTime.SpecifyKind(createdAtUtc, DateTimeKind.Utc), TimeSpan.Zero),
                DispatchedAtUtc: null));
            return Task.CompletedTask;
        }

        public Task<ScheduledMessageEntry?> ClaimForDispatchAsync(
            IBrokerTransactionContext transaction,
            string schemaName,
            Guid conversationHandle,
            bool deleteOnCompletion,
            DateTime dispatchedAtUtc,
            CancellationToken cancellationToken = default)
        {
            int idx = Inserted.FindIndex(r => r.ConversationHandle == conversationHandle && r.Status == ScheduledMessageStatus.Pending);
            if (idx < 0)
            {
                return Task.FromResult<ScheduledMessageEntry?>(null);
            }

            ScheduledMessageRecord record = Inserted[idx];
            if (deleteOnCompletion)
            {
                Inserted.RemoveAt(idx);
            }
            else
            {
                Inserted[idx] = record with
                {
                    Status = ScheduledMessageStatus.Dispatched,
                    DispatchedAtUtc = new DateTimeOffset(DateTime.SpecifyKind(dispatchedAtUtc, DateTimeKind.Utc), TimeSpan.Zero),
                };
            }

            return Task.FromResult<ScheduledMessageEntry?>(new ScheduledMessageEntry(
                record.TokenId,
                record.OperationKind,
                record.TargetEndpoint,
                record.PartitionKey,
                record.MessageTypes,
                record.EnvelopeJsonUtf8,
                record.ScheduledEnqueueTimeUtc,
                record.ConversationHandle,
                record.CreatedAtUtc));
        }

        public Task<Guid?> CancelAsync(
            IBrokerTransactionContext transaction,
            string schemaName,
            Guid tokenId,
            bool deleteOnCompletion,
            CancellationToken cancellationToken = default)
        {
            LastCancelTransaction = transaction;
            int idx = Inserted.FindIndex(r => r.TokenId == tokenId && r.Status == ScheduledMessageStatus.Pending);
            if (idx < 0)
            {
                return Task.FromResult<Guid?>(null);
            }

            ScheduledMessageRecord record = Inserted[idx];
            if (deleteOnCompletion)
            {
                Inserted.RemoveAt(idx);
            }
            else
            {
                Inserted[idx] = record with { Status = ScheduledMessageStatus.Cancelled };
            }

            OnAfterCancel?.Invoke();
            return Task.FromResult<Guid?>(record.ConversationHandle);
        }

        public Task<IReadOnlyList<ScheduledMessageRecord>> ListPendingAsync(string schemaName, int maxCount, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<ScheduledMessageRecord>>(
                [.. Inserted.Where(static r => r.Status == ScheduledMessageStatus.Pending)
                    .OrderBy(static r => r.ScheduledEnqueueTimeUtc)
                    .Take(maxCount)]);

        public Task<long> CountPendingAsync(string schemaName, CancellationToken cancellationToken = default) =>
            Task.FromResult<long>(Inserted.Count(static r => r.Status == ScheduledMessageStatus.Pending));

        public Task<IReadOnlyList<ScheduledMessageRecord>> ListFailedAsync(string schemaName, int maxCount, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<ScheduledMessageRecord>>(
                [.. Inserted.Where(static r => r.Status == ScheduledMessageStatus.Failed)
                    .OrderBy(static r => r.ScheduledEnqueueTimeUtc)
                    .Take(maxCount)]);

        public Task<long> CountFailedAsync(string schemaName, CancellationToken cancellationToken = default) =>
            Task.FromResult<long>(Inserted.Count(static r => r.Status == ScheduledMessageStatus.Failed));

        public Task<bool> DeleteFailedAsync(string schemaName, Guid tokenId, CancellationToken cancellationToken = default)
        {
            int idx = Inserted.FindIndex(r => r.TokenId == tokenId && r.Status == ScheduledMessageStatus.Failed);
            if (idx < 0)
            {
                return Task.FromResult(false);
            }

            Inserted.RemoveAt(idx);
            return Task.FromResult(true);
        }

        public Task MarkFailedAsync(IBrokerTransactionContext transaction, string schemaName, ScheduledMessageEntry entry, DateTime failedAtUtc, CancellationToken cancellationToken = default)
        {
            var failedOffset = new DateTimeOffset(DateTime.SpecifyKind(failedAtUtc, DateTimeKind.Utc), TimeSpan.Zero);
            int idx = Inserted.FindIndex(r => r.TokenId == entry.TokenId);
            if (idx >= 0)
            {
                Inserted[idx] = Inserted[idx] with
                {
                    Status = ScheduledMessageStatus.Failed,
                    DispatchedAtUtc = failedOffset,
                };
            }
            else
            {
                Inserted.Add(new ScheduledMessageRecord(
                    entry.TokenId,
                    entry.ConversationHandle,
                    entry.OperationKind,
                    entry.TargetEndpoint,
                    entry.PartitionKey,
                    entry.MessageTypes,
                    entry.EnvelopeJsonUtf8,
                    entry.ScheduledEnqueueTimeUtc,
                    ScheduledMessageStatus.Failed,
                    entry.CreatedAtUtc == default ? failedOffset : entry.CreatedAtUtc,
                    failedOffset));
            }

            return Task.CompletedTask;
        }
    }

    private sealed class FakeBrokerTransactionContext(FakeBrokerTransactionFactory? factory = null) : IBrokerTransactionContext
    {
        public Task CommitAsync(CancellationToken cancellationToken = default)
        {
            factory?.RecordCommit();
            return Task.CompletedTask;
        }

        public Task RollbackAsync(CancellationToken cancellationToken = default)
        {
            factory?.RecordRollback();
            return Task.CompletedTask;
        }

        public Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default)
        {
            factory?.Savepoints.Add(savepointName);
            return Task.CompletedTask;
        }

        public Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default)
        {
            if (factory is not null && !factory.CanRollbackToSavepoint)
            {
                return Task.FromResult(false);
            }

            factory?.RolledBackSavepoints.Add(savepointName);
            factory?.OnRollbackToSavepoint?.Invoke(savepointName);
            return Task.FromResult(true);
        }

        public Task SafeRollbackAsync() => Task.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class FakeBrokerConnectionSession(FakeBrokerTransactionFactory? factory = null) : IBrokerConnectionSession
    {
        public bool IsOpen => true;

        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new FakeBrokerTransactionContext(factory));

        public void ClearPoolOnTransientError(Exception exception)
        {
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class FakeBrokerTransactionFactory : IBrokerTransactionFactory
    {
        private int _autonomousTransactionCount;
        private int _commitCount;
        private int _rollbackCount;

        public int AutonomousTransactionCount => Volatile.Read(ref _autonomousTransactionCount);
        public int CommitCount => Volatile.Read(ref _commitCount);
        public int RollbackCount => Volatile.Read(ref _rollbackCount);
        public bool EnsureXactAbortOffRequested { get; private set; }
        public bool CanRollbackToSavepoint { get; set; } = true;
        public List<string> Savepoints { get; } = [];
        public List<string> RolledBackSavepoints { get; } = [];
        public Action<string>? OnRollbackToSavepoint { get; set; }

        public void RecordCommit() => Interlocked.Increment(ref _commitCount);
        public void RecordRollback() => Interlocked.Increment(ref _rollbackCount);

        public ValueTask<IBrokerConnectionSession> OpenSessionAsync(bool ensureXactAbortOff = false, CancellationToken cancellationToken = default)
        {
            if (ensureXactAbortOff)
            {
                EnsureXactAbortOffRequested = true;
            }

            return ValueTask.FromResult<IBrokerConnectionSession>(new FakeBrokerConnectionSession(this));
        }

        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new FakeBrokerTransactionContext(this));

        public ValueTask<IBrokerTransactionContext> BeginAutonomousTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new FakeBrokerTransactionContext(this));

        public async Task ExecuteAutonomousAsync(Func<IBrokerTransactionContext, CancellationToken, Task> action, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _autonomousTransactionCount);
            await using var tx = new FakeBrokerTransactionContext();
            await action(tx, cancellationToken).ConfigureAwait(false);
        }

        public async Task<TResult> ExecuteAutonomousAsync<TResult>(Func<IBrokerTransactionContext, CancellationToken, Task<TResult>> action, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _autonomousTransactionCount);
            await using var tx = new FakeBrokerTransactionContext();
            return await action(tx, cancellationToken).ConfigureAwait(false);
        }
    }

    private sealed class FakeServiceBrokerTransport : IServiceBrokerTransport
    {
        private readonly Queue<IReadOnlyList<ReceivedBrokerMessage>> _batches = new();

        public List<(Guid Handle, int TimeoutSeconds)> Timers { get; } = [];
        public List<Guid> EndedHandles { get; } = [];
        public IBrokerTransactionContext? LastEndConversationTransaction { get; private set; }
        public Action? OnEmptyReceive { get; set; }
        public Func<Guid, CancellationToken, Task>? OnEndConversation { get; set; }

        public void EnqueueReceiveBatch(IReadOnlyList<ReceivedBrokerMessage> batch) => _batches.Enqueue(batch);

        public Task<Guid> BeginDialogAsync(IBrokerTransactionContext transaction, string fromServiceUri, string toServiceUri, string contractUri, bool enableEncryption = false, int? lifetimeSeconds = null, string? brokerInstanceSpecifier = null, Guid? relatedConversationGroupId = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(Guid.CreateVersion7());

        public Task SendAsync(IBrokerTransactionContext transaction, Guid conversationHandle, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task SendMulticastAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(IBrokerTransactionContext transaction, string schemaName, string queueName, int batchSize, int waitTimeoutMs, CancellationToken cancellationToken = default)
        {
            if (_batches.TryDequeue(out IReadOnlyList<ReceivedBrokerMessage>? batch))
            {
                return Task.FromResult(batch);
            }

            OnEmptyReceive?.Invoke();
            return Task.FromResult<IReadOnlyList<ReceivedBrokerMessage>>([]);
        }

        public Task EndConversationAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int? errorCode = null, string? errorDescription = null, CancellationToken cancellationToken = default)
        {
            LastEndConversationTransaction = transaction;
            if (OnEndConversation is { } callback)
            {
                return EndWithCallbackAsync(callback, conversationHandle, cancellationToken);
            }

            EndedHandles.Add(conversationHandle);
            return Task.CompletedTask;
        }

        private async Task EndWithCallbackAsync(
            Func<Guid, CancellationToken, Task> callback,
            Guid conversationHandle,
            CancellationToken cancellationToken)
        {
            await callback(conversationHandle, cancellationToken).ConfigureAwait(false);
            EndedHandles.Add(conversationHandle);
        }

        public Task BeginConversationTimerAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int timeoutSeconds, CancellationToken cancellationToken = default)
        {
            Timers.Add((conversationHandle, timeoutSeconds));
            return Task.CompletedTask;
        }
    }

    private sealed class FakeBrokerMessageDispatcher : IBrokerMessageDispatcher
    {
        public List<(string TargetServiceUri, string? PartitionKey)> Sent { get; } = [];
        public List<(IReadOnlyList<string> MessageTypes, string? PartitionKey)> Published { get; } = [];
        public Exception? ThrowOnPublish { get; set; }
        public Func<IReadOnlyList<string>, Exception?>? ThrowOnPublishByType { get; set; }
        public Action? OnSend { get; set; }

        public Task SendAsync(string endpointName, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task SendBatchAsync(IReadOnlyList<(string EndpointName, ReadOnlyMemory<byte> EnvelopeUtf8Bytes, string? PartitionKey)> messages, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task SendOnTransactionAsync(IBrokerTransactionContext transaction, string targetServiceUri, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, CancellationToken cancellationToken = default)
        {
            OnSend?.Invoke();
            Sent.Add((targetServiceUri, partitionKey));
            return Task.CompletedTask;
        }

        public Task<PublishDispatchResult> PublishAsync(IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(new PublishDispatchResult(1, RoutedToAlternate: false));

        public Task PublishBatchAsync(IReadOnlyList<PublishBatchItem> messages, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task<PublishDispatchResult> PublishOnTransactionAsync(IBrokerTransactionContext transaction, IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken cancellationToken = default)
        {
            if (ThrowOnPublishByType?.Invoke(messageTypes) is { } typeEx)
            {
                throw typeEx;
            }

            if (ThrowOnPublish is not null)
            {
                throw ThrowOnPublish;
            }

            Published.Add((messageTypes, partitionKey));
            return Task.FromResult(new PublishDispatchResult(1, RoutedToAlternate: false));
        }
    }

    private sealed class StubDialogPool : IDialogPool
    {
        public long RotationCount => 0;
        public long NewBrokerRecoveryCount => 0;

        public Task CaptureServiceBrokerGuidAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public int SelectSlot(string? partitionKey, string? targetServiceOrEndpoint = null) => 0;
        public Task<CachedDialogSlot> AcquireSlotAsync(ITopologyModel model, string targetServiceUri, int slotIndex, string? contractUri = null, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task<CachedDialogSlot> AcquireSlotForTransactionAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, string? contractUri = null, CancellationToken cancellationToken = default) =>
            AcquireSlotAsync(model, targetServiceUri, slotIndex, contractUri, cancellationToken);
        public Task<CachedDialogSlot> RecoverBrokenSlotAsync(ITopologyModel model, string targetServiceUri, int slotIndex, Guid failedHandle, string? contractUri = null, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task<CachedDialogSlot> RecoverBrokenSlotForTransactionAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, Guid failedHandle, string? contractUri = null, CancellationToken cancellationToken = default) =>
            RecoverBrokenSlotAsync(model, targetServiceUri, slotIndex, failedHandle, contractUri, cancellationToken);
        public Task SendWithRecoveryAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, string messageTypeUri, ReadOnlyMemory<byte> messageBody, string? contractUri = null, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task InvalidateHandleAsync(string schemaName, Guid conversationHandle, IBrokerTransactionContext? transaction = null, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task<int> RetireTargetServiceAsync(string schemaName, string targetServiceUri, CancellationToken cancellationToken = default) =>
            Task.FromResult(0);
        public Task<int> PurgeCrossDatabaseDialogsAsync(ITopologyModel model, CancellationToken cancellationToken = default) =>
            Task.FromResult(0);
    }

    private sealed class StubDelayedRetryStore : IDelayedRetryStore
    {
        public Task InsertAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, string targetService, string? partitionKey, ReadOnlyMemory<byte> envelopeBody, DateTime scheduledAtUtc, DateTime dueAtUtc, int attemptNumber, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task<DelayedRetryEntry?> DeleteAndReturnAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, CancellationToken cancellationToken = default) =>
            Task.FromResult<DelayedRetryEntry?>(null);
    }

    private sealed class FakeCatalogStore : IBrokerCatalogStore
    {
        public string TargetDescription => "localhost/sb_ut";
        public BrokerDiagnosticsCatalogSnapshot Snapshot { get; set; } = new(true, new Dictionary<string, (bool, long)>(), new Dictionary<string, string>(), [], []);

        public Task<BrokerDiagnosticsCatalogSnapshot> ReadDiagnosticsSnapshotAsync(string schemaName, int maxTransmissionErrors, CancellationToken cancellationToken = default) =>
            Task.FromResult(Snapshot);

        public Task<BrokerReadinessCatalogSnapshot> ReadReadinessSnapshotAsync(string schemaName, bool checkTransmissionQueue, bool checkDeadLetterDepth, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
    }

    private sealed class FakeSubscriptionRegistry : ISubscriptionRegistry
    {
        public void ValidateBindingsForService(string subscriberServiceUri, IReadOnlyList<SubscriptionBinding> bindings)
        {
        }

        public Task UpsertSubscriptionBindingsAsync(string schemaName, string subscriberServiceUri, string endpointName, IReadOnlyList<SubscriptionBinding> bindings, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task<IReadOnlyList<string>> ResolveSubscriberServicesAsync(string schemaName, IReadOnlyList<string> messageTypes, Func<MessageRoutingContext> getRoutingContext, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<string>>([]);

        public void InvalidateCache()
        {
        }

        public Task<IReadOnlyList<SubscriptionDto>> ListSubscriptionsAsync(string schemaName, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<SubscriptionDto>>([]);

        public Task<bool> DeleteSubscriptionAsync(string schemaName, string messageType, string subscriberService, string? bindingKey = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(false);

        public Task<int> DeleteSubscriptionsForServiceAsync(string schemaName, string subscriberService, CancellationToken cancellationToken = default) =>
            Task.FromResult(0);
    }

    private sealed class FakeReceiveEndpointDiagnostics : IReceiveEndpointDiagnostics
    {
        public long ActiveStreamCount => 0;
        public long ActiveSqlWorkerCount => 0;
        public long LeaseExtensionCount => 0;
        public long LeaseExpirationCount => 0;
        public long QuarantinedPoisonCount => 0;
        public long QueueDisabledDetectionCount => 0;
        public long TotalSqlReceiveRoundTrips => 0;
        public long GetReceiveBatchCount(string endpointName) => 0;
        public bool IsQueueDisabled(string endpointName) => false;
        public IReadOnlyList<string> GetDisabledEndpoints() => [];
        public IReadOnlyList<ConnectedClientStreamDto> GetConnectedClients() => [];
    }
}
