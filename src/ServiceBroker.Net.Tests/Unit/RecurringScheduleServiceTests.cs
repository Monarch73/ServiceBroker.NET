using System.Diagnostics.CodeAnalysis;
using System.Text.Json;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests for Feature #20 Wave 2 recurring CRON scheduling engine:
/// <see cref="RecurringScheduleService"/>, <see cref="RecurringEnvelopeBuilder"/>,
/// <see cref="ScheduledMessageWorker"/> fire-and-rearm integration, origin isolation,
/// misfire policies, and <see cref="SqlServerTransportOptionsValidator"/> grace-period bounds.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class RecurringScheduleServiceTests
{
    private const string ValidConnectionString = "Server=localhost;Database=sb_ut;Integrated Security=true;TrustServerCertificate=true;";
    private static readonly DateTimeOffset FixedNow = new(2026, 6, 15, 12, 0, 0, TimeSpan.Zero);

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public void EnvelopeBuilder_CreatesFreshMessageIdExpiresAtHeadersAndStripsStaleTrace()
    {
        var serializer = new SystemTextJsonMessageSerializer();
        using JsonDocument doc = JsonDocument.Parse("""{"job":"cleanup"}""");
        var template = new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = Guid.CreateVersion7(),
            CorrelationId = Guid.CreateVersion7(),
            CausationId = Guid.CreateVersion7(),
            ConversationId = Guid.CreateVersion7(),
            MessageType = "urn:message:jobs:cleanup:v1",
            MessageTypes = ["urn:message:jobs:cleanup:v1"],
            SentAt = FixedNow.AddHours(-1),
            ExpiresAt = FixedNow.AddMinutes(-30),
            SourceService = "//servicebroker.net/services/broker/bus",
            DestinationService = "//servicebroker.net/services/jobs",
            RoutingKey = "jobs.nightly",
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                [ServiceBrokerHeaders.TraceParent] = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01",
                [ServiceBrokerHeaders.TraceState] = "vendor=stale",
                ["x-custom"] = "keep-me",
            },
            Payload = doc.RootElement.Clone(),
        };

        DateTimeOffset fireTime = FixedNow.AddMinutes(5);
        (Guid id1, MessageEnvelope builtEnvelope, ReadOnlyMemory<byte> bytes1) = RecurringEnvelopeBuilder.Build(
            template,
            "nightly-cleanup",
            ScheduledMessageOperationKind.Send,
            "tenant-a",
            timeToLiveMs: 30_000,
            fireTime,
            serializer);
        (Guid id2, _, _) = RecurringEnvelopeBuilder.Build(
            template,
            "nightly-cleanup",
            ScheduledMessageOperationKind.Send,
            "tenant-a",
            timeToLiveMs: 30_000,
            fireTime,
            serializer);

        MessageEnvelope built = serializer.DeserializeEnvelope(bytes1);
        Assert.AreEqual(id1, builtEnvelope.MessageId);
        Assert.AreNotEqual(template.MessageId, id1);
        Assert.AreNotEqual(id1, id2);
        Assert.AreEqual(id1, built.MessageId);
        Assert.AreEqual(id1, built.CorrelationId);
        Assert.IsNull(built.CausationId);
        Assert.IsNull(built.ConversationId);
        Assert.AreEqual(fireTime, built.SentAt);
        Assert.AreEqual(fireTime.AddMilliseconds(30_000), built.ExpiresAt);
        Assert.AreEqual("jobs.nightly", built.RoutingKey);
        Assert.AreEqual("jobs.nightly", built.Headers[ServiceBrokerHeaders.RoutingKey]);
        Assert.AreEqual("nightly-cleanup", built.Headers[ServiceBrokerHeaders.RecurringScheduleKey]);
        Assert.AreEqual(fireTime.ToString("O"), built.Headers[ServiceBrokerHeaders.RecurringFireTimeUtc]);
        Assert.AreEqual(ServiceBrokerHeaders.MessageKinds.Command, built.Headers[ServiceBrokerHeaders.MessageKind]);
        Assert.AreEqual("tenant-a", built.Headers[ServiceBrokerHeaders.PartitionKey]);
        Assert.AreEqual("keep-me", built.Headers["x-custom"]);
        Assert.IsFalse(built.Headers.ContainsKey(ServiceBrokerHeaders.TraceParent));
        Assert.IsFalse(built.Headers.ContainsKey(ServiceBrokerHeaders.TraceState));
    }

    [TestMethod]
    public async Task ProcessDialogTimerAsync_OnTimeWithinGrace_DispatchesAndRearmsSameDialog()
    {
        var fixture = new RecurringTestFixture(gracePeriod: TimeSpan.FromSeconds(60));
        RecurringScheduleUpsertOutcome upsert = await fixture.Service.UpsertAsync(
            new UpsertRecurringScheduleCommand(
                "heartbeat",
                "0 * * * * *",
                "UTC",
                RecurringMisfirePolicy.SkipMissed,
                ScheduledMessageOperationKind.Send,
                "jobs",
                "pk-1",
                [],
                fixture.CreateEnvelopeBytes(),
                TimeToLiveMs: 15_000),
            TestContext.CancellationToken);

        Assert.AreEqual(FixedNow.AddMinutes(1), upsert.NextFireTimeUtc);
        Guid handle = fixture.Store.Rows["heartbeat"].ConversationHandle!.Value;

        // Wake 10s late, still well within 60s grace period -> must fire normally even with SkipMissed.
        fixture.TimeProvider.SetNow(FixedNow.AddMinutes(1).AddSeconds(10));
        var postCommit = new List<Action>();
        bool rearmed = await fixture.Service.ProcessDialogTimerAsync(
            new FakeBrokerTransactionContext(),
            fixture.Model.SchemaName,
            handle,
            postCommit,
            TestContext.CancellationToken);

        Assert.IsTrue(rearmed);
        Assert.HasCount(1, fixture.Dispatcher.Sent);
        Assert.AreEqual("pk-1", fixture.Dispatcher.Sent[0].PartitionKey);
        Assert.AreEqual(1L, fixture.Store.Rows["heartbeat"].TotalFireCount);
        Assert.AreEqual(handle, fixture.Store.Rows["heartbeat"].ConversationHandle);
        Assert.AreEqual(FixedNow.AddMinutes(2), fixture.Store.Rows["heartbeat"].NextFireTimeUtc);
        Assert.AreEqual(50, fixture.Transport.Timers[^1].TimeoutSeconds);
        Assert.AreEqual(handle, fixture.Transport.Timers[^1].Handle);
        foreach (Action action in postCommit)
        {
            action();
        }
    }

    [TestMethod]
    public async Task ProcessDialogTimerAsync_CorruptSubscriptionException_RearmsWithoutThrowing()
    {
        var fixture = new RecurringTestFixture(gracePeriod: TimeSpan.FromSeconds(60));
        await fixture.Service.UpsertAsync(
            new UpsertRecurringScheduleCommand(
                "corrupt-sub-recurring",
                "0 * * * * *",
                "UTC",
                RecurringMisfirePolicy.SkipMissed,
                ScheduledMessageOperationKind.Publish,
                null,
                null,
                ["urn:message:jobs:corrupt:v1"],
                fixture.CreateEnvelopeBytes()),
            TestContext.CancellationToken);

        Guid handle = fixture.Store.Rows["corrupt-sub-recurring"].ConversationHandle!.Value;
        fixture.Dispatcher.ThrowOnPublish = new CorruptSubscriptionException("urn:message:jobs:corrupt:v1", "//servicebroker.net/services/broken");
        fixture.TimeProvider.SetNow(FixedNow.AddMinutes(1));

        var postCommit = new List<Action>();
        bool rearmed = await fixture.Service.ProcessDialogTimerAsync(
            new FakeBrokerTransactionContext(),
            fixture.Model.SchemaName,
            handle,
            postCommit,
            TestContext.CancellationToken);

        Assert.IsTrue(rearmed);
        Assert.AreEqual(0L, fixture.Store.Rows["corrupt-sub-recurring"].TotalFireCount);
        Assert.AreEqual(FixedNow.AddMinutes(2), fixture.Store.Rows["corrupt-sub-recurring"].NextFireTimeUtc);
        Assert.AreEqual(handle, fixture.Transport.Timers[^1].Handle);
    }

    [TestMethod]
    public async Task ProcessDialogTimerAsync_InvalidOperationException_PropagatesForRetry()
    {
        var fixture = new RecurringTestFixture(gracePeriod: TimeSpan.FromSeconds(60));
        await fixture.Service.UpsertAsync(
            new UpsertRecurringScheduleCommand(
                "pool-timeout-recurring",
                "0 * * * * *",
                "UTC",
                RecurringMisfirePolicy.SkipMissed,
                ScheduledMessageOperationKind.Publish,
                null,
                null,
                ["urn:message:jobs:pool:v1"],
                fixture.CreateEnvelopeBytes()),
            TestContext.CancellationToken);

        Guid handle = fixture.Store.Rows["pool-timeout-recurring"].ConversationHandle!.Value;
        fixture.Dispatcher.ThrowOnPublish = new InvalidOperationException("Connection pool timeout.");
        fixture.TimeProvider.SetNow(FixedNow.AddMinutes(1));

        await Assert.ThrowsExactlyAsync<InvalidOperationException>(() =>
            fixture.Service.ProcessDialogTimerAsync(
                new FakeBrokerTransactionContext(),
                fixture.Model.SchemaName,
                handle,
                [],
                TestContext.CancellationToken));

        Assert.AreEqual(0L, fixture.Store.Rows["pool-timeout-recurring"].TotalFireCount);
        Assert.AreEqual(FixedNow.AddMinutes(1), fixture.Store.Rows["pool-timeout-recurring"].NextFireTimeUtc);
    }

    [TestMethod]
    public async Task ProcessDialogTimerAsync_PermanentDispatchFailure_RearmsWithoutThrowing()
    {
        var fixture = new RecurringTestFixture(gracePeriod: TimeSpan.FromSeconds(60));
        await fixture.Service.UpsertAsync(
            new UpsertRecurringScheduleCommand(
                "poison-recurring",
                "0 * * * * *",
                "UTC",
                RecurringMisfirePolicy.SkipMissed,
                ScheduledMessageOperationKind.Publish,
                null,
                null,
                ["urn:message:jobs:poison:v1"],
                fixture.CreateEnvelopeBytes()),
            TestContext.CancellationToken);

        Guid handle = fixture.Store.Rows["poison-recurring"].ConversationHandle!.Value;
        fixture.Dispatcher.ThrowOnPublish = new MessageSerializationException("Header count 65 exceeds maximum 64.");
        fixture.TimeProvider.SetNow(FixedNow.AddMinutes(1));

        var postCommit = new List<Action>();
        bool rearmed = await fixture.Service.ProcessDialogTimerAsync(
            new FakeBrokerTransactionContext(),
            fixture.Model.SchemaName,
            handle,
            postCommit,
            TestContext.CancellationToken);

        Assert.IsTrue(rearmed);
        Assert.AreEqual(0L, fixture.Store.Rows["poison-recurring"].TotalFireCount);
        Assert.AreEqual(FixedNow.AddMinutes(2), fixture.Store.Rows["poison-recurring"].NextFireTimeUtc);
        Assert.AreEqual(handle, fixture.Transport.Timers[^1].Handle);
        foreach (Action action in postCommit)
        {
            action();
        }
    }

    [TestMethod]
    public async Task ProcessDialogTimerAsync_MisfirePolicies_SkipMissedVsFireOnceIfMissed()
    {
        var fixture = new RecurringTestFixture(gracePeriod: TimeSpan.FromSeconds(60));

        await fixture.Service.UpsertAsync(
            new UpsertRecurringScheduleCommand(
                "skip-job",
                "0 * * * * *",
                "UTC",
                RecurringMisfirePolicy.SkipMissed,
                ScheduledMessageOperationKind.Send,
                "jobs",
                null,
                [],
                fixture.CreateEnvelopeBytes()),
            TestContext.CancellationToken);

        await fixture.Service.UpsertAsync(
            new UpsertRecurringScheduleCommand(
                "catchup-job",
                "0 * * * * *",
                "UTC",
                RecurringMisfirePolicy.FireOnceIfMissed,
                ScheduledMessageOperationKind.Publish,
                null,
                null,
                ["urn:message:jobs:tick:v1"],
                fixture.CreateEnvelopeBytes()),
            TestContext.CancellationToken);

        Guid skipHandle = fixture.Store.Rows["skip-job"].ConversationHandle!.Value;
        Guid catchupHandle = fixture.Store.Rows["catchup-job"].ConversationHandle!.Value;

        // Advance 5 minutes past due time (well beyond 60s grace period).
        fixture.TimeProvider.SetNow(FixedNow.AddMinutes(6).AddSeconds(5));

        bool skipRearmed = await fixture.Service.ProcessDialogTimerAsync(
            new FakeBrokerTransactionContext(),
            fixture.Model.SchemaName,
            skipHandle,
            [],
            TestContext.CancellationToken);
        bool catchupRearmed = await fixture.Service.ProcessDialogTimerAsync(
            new FakeBrokerTransactionContext(),
            fixture.Model.SchemaName,
            catchupHandle,
            [],
            TestContext.CancellationToken);

        Assert.IsTrue(skipRearmed);
        Assert.IsEmpty(fixture.Dispatcher.Sent, "SkipMissed must skip overdue execution.");
        Assert.AreEqual(0L, fixture.Store.Rows["skip-job"].TotalFireCount);
        Assert.AreEqual(FixedNow.AddMinutes(7), fixture.Store.Rows["skip-job"].NextFireTimeUtc);

        Assert.IsTrue(catchupRearmed);
        Assert.HasCount(1, fixture.Dispatcher.Published, "FireOnceIfMissed must dispatch exactly once.");
        Assert.AreEqual(1L, fixture.Store.Rows["catchup-job"].TotalFireCount);
        Assert.AreEqual(FixedNow.AddMinutes(7), fixture.Store.Rows["catchup-job"].NextFireTimeUtc);
    }

    [TestMethod]
    public async Task ProcessDialogTimerAsync_EarlyWakeup_RearmsWithoutFiring()
    {
        var fixture = new RecurringTestFixture();
        await fixture.Service.UpsertAsync(
            new UpsertRecurringScheduleCommand(
                "early-wake",
                "0 0 * * *",
                "UTC",
                RecurringMisfirePolicy.SkipMissed,
                ScheduledMessageOperationKind.Send,
                "jobs",
                null,
                [],
                fixture.CreateEnvelopeBytes()),
            TestContext.CancellationToken);

        Guid handle = fixture.Store.Rows["early-wake"].ConversationHandle!.Value;
        fixture.TimeProvider.SetNow(FixedNow.AddHours(6));
        int timersBefore = fixture.Transport.Timers.Count;

        bool rearmed = await fixture.Service.ProcessDialogTimerAsync(
            new FakeBrokerTransactionContext(),
            fixture.Model.SchemaName,
            handle,
            [],
            TestContext.CancellationToken);

        Assert.IsTrue(rearmed);
        Assert.IsEmpty(fixture.Dispatcher.Sent);
        Assert.AreEqual(0L, fixture.Store.Rows["early-wake"].TotalFireCount);
        Assert.HasCount(timersBefore + 1, fixture.Transport.Timers);
        Assert.AreEqual(6 * 3600, fixture.Transport.Timers[^1].TimeoutSeconds);
    }

    [TestMethod]
    public async Task ProcessDialogTimerAsync_PausedOrUnknownHandle_ReturnsFalseWithoutDispatch()
    {
        var fixture = new RecurringTestFixture();
        await fixture.Service.UpsertAsync(
            new UpsertRecurringScheduleCommand(
                "paused-job",
                "0 * * * * *",
                "UTC",
                RecurringMisfirePolicy.SkipMissed,
                ScheduledMessageOperationKind.Send,
                "jobs",
                null,
                [],
                fixture.CreateEnvelopeBytes()),
            TestContext.CancellationToken);

        Guid staleHandle = fixture.Store.Rows["paused-job"].ConversationHandle!.Value;
        await fixture.Service.PauseAsync("paused-job", TestContext.CancellationToken);

        bool pausedResult = await fixture.Service.ProcessDialogTimerAsync(
            new FakeBrokerTransactionContext(),
            fixture.Model.SchemaName,
            staleHandle,
            [],
            TestContext.CancellationToken);
        bool unknownResult = await fixture.Service.ProcessDialogTimerAsync(
            new FakeBrokerTransactionContext(),
            fixture.Model.SchemaName,
            Guid.CreateVersion7(),
            [],
            TestContext.CancellationToken);

        Assert.IsFalse(pausedResult);
        Assert.IsFalse(unknownResult);
        Assert.IsEmpty(fixture.Dispatcher.Sent);
    }

    [TestMethod]
    public async Task UpsertAsync_PreservesPausedStateAndClosesSupersededDialogInSeparateTransaction()
    {
        var fixture = new RecurringTestFixture();
        await fixture.Service.UpsertAsync(
            new UpsertRecurringScheduleCommand(
                "deploy-job",
                "0 * * * * *",
                "UTC",
                RecurringMisfirePolicy.SkipMissed,
                ScheduledMessageOperationKind.Send,
                "jobs",
                null,
                [],
                fixture.CreateEnvelopeBytes()),
            TestContext.CancellationToken);

        Guid originalHandle = fixture.Store.Rows["deploy-job"].ConversationHandle!.Value;

        // Re-upsert active schedule -> closes old handle in autonomous Tx2 unlinked from caller cancellation.
        using var callerCts = new CancellationTokenSource();
        CancellationToken observedCloseToken = default;
        fixture.Store.OnAfterUpdate = () => callerCts.Cancel();
        fixture.Transport.OnEndConversation = (_, ct) =>
        {
            observedCloseToken = ct;
            return Task.CompletedTask;
        };

        int txBefore = fixture.TransactionFactory.AutonomousTransactionCount;
        await fixture.Service.UpsertAsync(
            new UpsertRecurringScheduleCommand(
                "deploy-job",
                "*/30 * * * * *",
                "UTC",
                RecurringMisfirePolicy.FireOnceIfMissed,
                ScheduledMessageOperationKind.Send,
                "jobs",
                "pk-new",
                [],
                fixture.CreateEnvelopeBytes()),
            callerCts.Token);
        int txAfter = fixture.TransactionFactory.AutonomousTransactionCount;

        Assert.AreEqual(2, txAfter - txBefore);
        Assert.IsFalse(observedCloseToken.IsCancellationRequested);
        Assert.AreNotSame(fixture.Store.LastUpdateTransaction, fixture.Transport.LastEndConversationTransaction);
        CollectionAssert.Contains(fixture.Transport.EndedHandles, originalHandle);

        // Pause, then upsert again -> IsPaused stays true and no timer handle is armed.
        RecurringScheduleActionOutcome paused = await fixture.Service.PauseAsync("deploy-job", TestContext.CancellationToken);
        Assert.IsTrue(paused.Changed);
        Assert.IsTrue(paused.IsPaused);

        RecurringScheduleUpsertOutcome updatedWhilePaused = await fixture.Service.UpsertAsync(
            new UpsertRecurringScheduleCommand(
                "deploy-job",
                "*/10 * * * * *",
                "UTC",
                RecurringMisfirePolicy.SkipMissed,
                ScheduledMessageOperationKind.Send,
                "jobs",
                "pk-paused",
                [],
                fixture.CreateEnvelopeBytes()),
            TestContext.CancellationToken);

        Assert.IsTrue(updatedWhilePaused.IsPaused);
        Assert.IsNull(updatedWhilePaused.NextFireTimeUtc);
        Assert.AreEqual("*/10 * * * * *", fixture.Store.Rows["deploy-job"].CronExpression);
        Assert.IsNull(fixture.Store.Rows["deploy-job"].ConversationHandle);

        // TriggerNow works even when paused without disturbing IsPaused or NextFireTimeUtc.
        RecurringScheduleTriggerOutcome triggered = await fixture.Service.TriggerNowAsync("deploy-job", TestContext.CancellationToken);
        Assert.IsTrue(triggered.Found);
        Assert.IsNotNull(triggered.MessageId);
        Assert.HasCount(1, fixture.Dispatcher.Sent);
        Assert.IsTrue(fixture.Store.Rows["deploy-job"].IsPaused);
        Assert.IsNull(fixture.Store.Rows["deploy-job"].NextFireTimeUtc);
        Assert.AreEqual(1L, fixture.Store.Rows["deploy-job"].TotalFireCount);
    }

    [TestMethod]
    public async Task OriginIsolation_EnforcesGrpcAndManualBoundariesAndPreservesOmittedFields()
    {
        var fixture = new RecurringTestFixture();

        // 1. Create a manual schedule; duplicate create fails for either origin.
        RecurringScheduleRecord manual = await fixture.Service.CreateManualAsync(
            new UpsertRecurringScheduleCommand(
                "manual-job",
                "0 * * * * *",
                "UTC",
                RecurringMisfirePolicy.SkipMissed,
                ScheduledMessageOperationKind.Send,
                "jobs",
                "pk-orig",
                [],
                fixture.CreateEnvelopeBytes(
                    """{"alpha":1}""",
                    new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase) { ["x-secret"] = "keep-secret" })),
            TestContext.CancellationToken);

        Assert.AreEqual(RecurringScheduleOrigin.Manual, manual.Origin);

        await Assert.ThrowsExactlyAsync<RecurringScheduleAlreadyExistsException>(() =>
            fixture.Service.CreateManualAsync(
                new UpsertRecurringScheduleCommand(
                    "manual-job",
                    "0 * * * * *",
                    "UTC",
                    RecurringMisfirePolicy.SkipMissed,
                    ScheduledMessageOperationKind.Send,
                    "jobs",
                    null,
                    [],
                    fixture.CreateEnvelopeBytes()),
                TestContext.CancellationToken));

        // 2. gRPC upsert targeting Manual row fails closed without mutating the row.
        await Assert.ThrowsExactlyAsync<RecurringScheduleOriginConflictException>(() =>
            fixture.Service.UpsertAsync(
                new UpsertRecurringScheduleCommand(
                    "manual-job",
                    "*/5 * * * * *",
                    "UTC",
                    RecurringMisfirePolicy.FireOnceIfMissed,
                    ScheduledMessageOperationKind.Send,
                    "jobs",
                    null,
                    [],
                    fixture.CreateEnvelopeBytes(),
                    Origin: RecurringScheduleOrigin.Grpc),
                TestContext.CancellationToken));
        Assert.AreEqual("0 * * * * *", fixture.Store.Rows["manual-job"].CronExpression);

        // 3. Pause manual job, then update omitting Payload and Headers -> preserves both IsPaused and stored envelope data.
        await fixture.Service.PauseAsync("manual-job", TestContext.CancellationToken);
        RecurringScheduleRecord? updatedManual = await fixture.Service.UpdateManualAsync(
            new UpdateManualRecurringScheduleCommand(
                "manual-job",
                "*/15 * * * * *",
                "UTC",
                RecurringMisfirePolicy.FireOnceIfMissed,
                ScheduledMessageOperationKind.Send,
                "jobs",
                "pk-updated",
                MessageType: "urn:message:jobs:updated:v1",
                MessageTypes: ["urn:message:jobs:updated:v1"],
                TimeToLiveMs: 60_000,
                HasPayloadUpdate: false,
                Payload: null,
                HasHeadersUpdate: false,
                Headers: null),
            TestContext.CancellationToken);

        Assert.IsNotNull(updatedManual);
        Assert.IsTrue(updatedManual.IsPaused);
        Assert.AreEqual(RecurringScheduleOrigin.Manual, updatedManual.Origin);
        MessageEnvelope persistedTemplate = fixture.Serializer.DeserializeEnvelope(updatedManual.EnvelopeJsonUtf8);
        Assert.AreEqual(1, persistedTemplate.Payload.GetProperty("alpha").GetInt32());
        Assert.AreEqual("keep-secret", persistedTemplate.Headers["x-secret"]);
        Assert.AreEqual("urn:message:jobs:updated:v1", persistedTemplate.MessageType);
        Assert.AreEqual("pk-updated", persistedTemplate.Headers[ServiceBrokerHeaders.PartitionKey]);

        // 3b. RoutingKey preservation when HasRoutingKeyUpdate is false, update when true, and clear when true + null.
        RecurringScheduleRecord rkManual = await fixture.Service.CreateManualAsync(
            new UpsertRecurringScheduleCommand(
                "manual-rk-job",
                "0 * * * * *",
                "UTC",
                RecurringMisfirePolicy.SkipMissed,
                ScheduledMessageOperationKind.Publish,
                null,
                null,
                ["urn:message:jobs:rk:v1"],
                fixture.CreateEnvelopeBytes("""{"rk":1}""", new Dictionary<string, string> { [ServiceBrokerHeaders.RoutingKey] = "jobs.eu.nightly" })),
            TestContext.CancellationToken);
        MessageEnvelope rkSeeded = fixture.Serializer.DeserializeEnvelope(rkManual.EnvelopeJsonUtf8);
        Assert.AreEqual("jobs.eu.nightly", rkSeeded.Headers[ServiceBrokerHeaders.RoutingKey]);

        RecurringScheduleRecord? rkPreserved = await fixture.Service.UpdateManualAsync(
            new UpdateManualRecurringScheduleCommand(
                "manual-rk-job",
                "*/5 * * * * *",
                "UTC",
                RecurringMisfirePolicy.SkipMissed,
                ScheduledMessageOperationKind.Publish,
                null,
                null,
                "urn:message:jobs:rk:v1",
                ["urn:message:jobs:rk:v1"],
                null,
                HasPayloadUpdate: false,
                Payload: null,
                HasHeadersUpdate: false,
                Headers: null,
                RoutingKey: null,
                HasRoutingKeyUpdate: false),
            TestContext.CancellationToken);
        MessageEnvelope rkPreservedEnv = fixture.Serializer.DeserializeEnvelope(rkPreserved!.EnvelopeJsonUtf8);
        Assert.AreEqual("jobs.eu.nightly", rkPreservedEnv.RoutingKey);
        Assert.AreEqual("jobs.eu.nightly", rkPreservedEnv.Headers[ServiceBrokerHeaders.RoutingKey]);

        RecurringScheduleRecord? rkCleared = await fixture.Service.UpdateManualAsync(
            new UpdateManualRecurringScheduleCommand(
                "manual-rk-job",
                "*/5 * * * * *",
                "UTC",
                RecurringMisfirePolicy.SkipMissed,
                ScheduledMessageOperationKind.Publish,
                null,
                null,
                "urn:message:jobs:rk:v1",
                ["urn:message:jobs:rk:v1"],
                null,
                HasPayloadUpdate: false,
                Payload: null,
                HasHeadersUpdate: false,
                Headers: null,
                RoutingKey: null,
                HasRoutingKeyUpdate: true),
            TestContext.CancellationToken);
        MessageEnvelope rkClearedEnv = fixture.Serializer.DeserializeEnvelope(rkCleared!.EnvelopeJsonUtf8);
        Assert.IsNull(rkClearedEnv.RoutingKey);
        Assert.IsFalse(rkClearedEnv.Headers.ContainsKey(ServiceBrokerHeaders.RoutingKey));

        // 4. Create a gRPC schedule; manual CreateManualAsync and UpdateManualAsync both reject it.
        await fixture.Service.UpsertAsync(
            new UpsertRecurringScheduleCommand(
                "grpc-job",
                "0 * * * * *",
                "UTC",
                RecurringMisfirePolicy.SkipMissed,
                ScheduledMessageOperationKind.Send,
                "jobs",
                null,
                [],
                fixture.CreateEnvelopeBytes(),
                Origin: RecurringScheduleOrigin.Grpc),
            TestContext.CancellationToken);

        await Assert.ThrowsExactlyAsync<RecurringScheduleAlreadyExistsException>(() =>
            fixture.Service.CreateManualAsync(
                new UpsertRecurringScheduleCommand(
                    "grpc-job",
                    "0 * * * * *",
                    "UTC",
                    RecurringMisfirePolicy.SkipMissed,
                    ScheduledMessageOperationKind.Send,
                    "jobs",
                    null,
                    [],
                    fixture.CreateEnvelopeBytes()),
                TestContext.CancellationToken));

        await Assert.ThrowsExactlyAsync<RecurringScheduleOriginConflictException>(() =>
            fixture.Service.UpdateManualAsync(
                new UpdateManualRecurringScheduleCommand(
                    "grpc-job",
                    "*/5 * * * * *",
                    "UTC",
                    RecurringMisfirePolicy.SkipMissed,
                    ScheduledMessageOperationKind.Send,
                    "jobs",
                    null,
                    null,
                    [],
                    null,
                    HasPayloadUpdate: false,
                    Payload: null,
                    HasHeadersUpdate: false,
                    Headers: null),
                TestContext.CancellationToken));

        // 5. Missing key returns null on UpdateManualAsync.
        Assert.IsNull(await fixture.Service.UpdateManualAsync(
            new UpdateManualRecurringScheduleCommand(
                "does-not-exist",
                "0 * * * * *",
                "UTC",
                RecurringMisfirePolicy.SkipMissed,
                ScheduledMessageOperationKind.Send,
                "jobs",
                null,
                null,
                [],
                null,
                HasPayloadUpdate: false,
                Payload: null,
                HasHeadersUpdate: false,
                Headers: null),
            TestContext.CancellationToken));

        // 6. Operational controls work identically on both Manual and Grpc origins.
        Assert.IsTrue((await fixture.Service.ResumeAsync("manual-job", TestContext.CancellationToken)).Changed);
        Assert.IsTrue((await fixture.Service.PauseAsync("grpc-job", TestContext.CancellationToken)).Changed);
        Assert.IsTrue((await fixture.Service.TriggerNowAsync("manual-job", TestContext.CancellationToken)).Found);
        Assert.IsTrue((await fixture.Service.TriggerNowAsync("grpc-job", TestContext.CancellationToken)).Found);
        Assert.IsTrue(await fixture.Service.DeleteAsync("manual-job", TestContext.CancellationToken));
        Assert.IsTrue(await fixture.Service.DeleteAsync("grpc-job", TestContext.CancellationToken));
        Assert.IsFalse(await fixture.Service.DeleteAsync("grpc-job", TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task ScheduledMessageWorker_ReconcilesOrphansAndDoesNotEndRearmedDialog()
    {
        var fixture = new RecurringTestFixture();
        await fixture.Service.UpsertAsync(
            new UpsertRecurringScheduleCommand(
                "worker-recurring",
                "0 * * * * *",
                "UTC",
                RecurringMisfirePolicy.SkipMissed,
                ScheduledMessageOperationKind.Send,
                "jobs",
                null,
                [],
                fixture.CreateEnvelopeBytes()),
            TestContext.CancellationToken);

        // Simulate NEW_BROKER clearing ConversationHandle = NULL.
        RecurringScheduleRecord beforeReconcile = fixture.Store.Rows["worker-recurring"];
        fixture.Store.Rows["worker-recurring"] = beforeReconcile with { ConversationHandle = null };

        Guid staleHandle = Guid.CreateVersion7();
        fixture.TimeProvider.SetNow(FixedNow.AddMinutes(1));

        fixture.Transport.EnqueueReceiveBatch(
        [
            new ReceivedBrokerMessage(
                ConversationGroupId: Guid.CreateVersion7(),
                ConversationHandle: staleHandle,
                MessageSequenceNumber: 1,
                MessageTypeName: ServiceBrokerSystemMessageTypes.DialogTimer,
                MessageBody: ReadOnlyMemory<byte>.Empty,
                ServiceName: fixture.Model.SchedulerServiceUri,
                ContractName: fixture.Model.SchedulerContractUri,
                QueuingOrder: 1),
        ]);

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        var worker = new ScheduledMessageWorker(
            fixture.TopologyProvider,
            fixture.Dispatcher,
            new EmptyScheduledMessageStore(),
            fixture.TransactionFactory,
            fixture.Transport,
            fixture.Options,
            new ServiceBrokerSystemMessageHandler(fixture.Transport),
            NullLogger<ScheduledMessageWorker>.Instance,
            fixture.TimeProvider,
            fixture.Service);

        fixture.Transport.OnEmptyReceive = () => cts.Cancel();
        await worker.StartAsync(cts.Token);
        await worker.ExecuteTask!.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        await worker.StopAsync(CancellationToken.None);

        // Orphan reconciled with a fresh handle.
        Guid reconciledHandle = fixture.Store.Rows["worker-recurring"].ConversationHandle!.Value;
        Assert.AreNotEqual(Guid.Empty, reconciledHandle);

        // Stale handle ended cleanly.
        CollectionAssert.Contains(fixture.Transport.EndedHandles, staleHandle);

        // Now deliver a timer wakeup for the active reconciledHandle -> must NOT end the dialog.
        fixture.Transport.EndedHandles.Clear();
        fixture.TimeProvider.SetNow(FixedNow.AddMinutes(2));
        fixture.Transport.EnqueueReceiveBatch(
        [
            new ReceivedBrokerMessage(
                ConversationGroupId: Guid.CreateVersion7(),
                ConversationHandle: reconciledHandle,
                MessageSequenceNumber: 2,
                MessageTypeName: ServiceBrokerSystemMessageTypes.DialogTimer,
                MessageBody: ReadOnlyMemory<byte>.Empty,
                ServiceName: fixture.Model.SchedulerServiceUri,
                ContractName: fixture.Model.SchedulerContractUri,
                QueuingOrder: 2),
        ]);

        using var cts2 = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        var worker2 = new ScheduledMessageWorker(
            fixture.TopologyProvider,
            fixture.Dispatcher,
            new EmptyScheduledMessageStore(),
            fixture.TransactionFactory,
            fixture.Transport,
            fixture.Options,
            new ServiceBrokerSystemMessageHandler(fixture.Transport),
            NullLogger<ScheduledMessageWorker>.Instance,
            fixture.TimeProvider,
            fixture.Service);

        fixture.Transport.OnEmptyReceive = () => cts2.Cancel();
        await worker2.StartAsync(cts2.Token);
        await worker2.ExecuteTask!.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        await worker2.StopAsync(CancellationToken.None);

        Assert.HasCount(1, fixture.Dispatcher.Sent);
        Assert.IsEmpty(fixture.Transport.EndedHandles, "Re-armed recurring dialog MUST remain open.");
    }

    [TestMethod]
    public async Task ScheduledMessageWorker_RecurringScheduleTransientFailure_RollsBackSavepointRearmsTimerAndDeliversOnce()
    {
        var fixture = new RecurringTestFixture();
        fixture.Options.Value.SqlReconnectMinDelay = TimeSpan.FromMilliseconds(500);
        fixture.Options.Value.SqlReconnectMaxDelay = TimeSpan.FromSeconds(30);

        await fixture.Service.UpsertAsync(
            new UpsertRecurringScheduleCommand(
                "retry-recurring",
                "0 * * * * *",
                "UTC",
                RecurringMisfirePolicy.SkipMissed,
                ScheduledMessageOperationKind.Publish,
                null,
                null,
                ["urn:message:jobs:tick:v1"],
                fixture.CreateEnvelopeBytes()),
            TestContext.CancellationToken);

        Guid handle = fixture.Store.Rows["retry-recurring"].ConversationHandle!.Value;
        fixture.TimeProvider.SetNow(FixedNow.AddMinutes(1));

        int attempts = 0;
        fixture.Dispatcher.OnPublish = () =>
        {
            if (Interlocked.Increment(ref attempts) <= 6)
            {
                throw new InvalidOperationException("Connection pool exhausted.");
            }
        };

        for (int i = 0; i < 7; i++)
        {
            fixture.Transport.EnqueueReceiveBatch(
            [
                new ReceivedBrokerMessage(
                    ConversationGroupId: Guid.CreateVersion7(),
                    ConversationHandle: handle,
                    MessageSequenceNumber: i + 1,
                    MessageTypeName: ServiceBrokerSystemMessageTypes.DialogTimer,
                    MessageBody: ReadOnlyMemory<byte>.Empty,
                    ServiceName: fixture.Model.SchedulerServiceUri,
                    ContractName: fixture.Model.SchedulerContractUri,
                    QueuingOrder: i + 1),
            ]);
        }

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        var worker = new ScheduledMessageWorker(
            fixture.TopologyProvider,
            fixture.Dispatcher,
            new EmptyScheduledMessageStore(),
            fixture.TransactionFactory,
            fixture.Transport,
            fixture.Options,
            new ServiceBrokerSystemMessageHandler(fixture.Transport),
            NullLogger<ScheduledMessageWorker>.Instance,
            fixture.TimeProvider,
            fixture.Service);

        fixture.Transport.OnEmptyReceive = () => cts.Cancel();
        await worker.StartAsync(cts.Token);
        await worker.ExecuteTask!.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        await worker.StopAsync(CancellationToken.None);

        Assert.AreEqual(7, attempts);
        Assert.IsTrue(fixture.TransactionFactory.EnsureXactAbortOffRequested);
        Assert.HasCount(6, fixture.TransactionFactory.RolledBackSavepoints);
        Assert.AreEqual(0, fixture.TransactionFactory.RollbackCount);
        int[] retryDelays = [.. fixture.Transport.Timers.Skip(1).Take(6).Select(static t => t.TimeoutSeconds)];
        Assert.HasCount(6, retryDelays);
        Assert.AreEqual(1, retryDelays[0]);
        Assert.AreEqual(2, retryDelays[1]);
        Assert.IsGreaterThanOrEqualTo(3, retryDelays[2]);
        Assert.HasCount(1, fixture.Dispatcher.Published);
        Assert.AreEqual(1L, fixture.Store.Rows["retry-recurring"].TotalFireCount);
        Assert.IsEmpty(fixture.Transport.EndedHandles, "Re-armed recurring dialog MUST remain open after retry recovery.");
    }

    [TestMethod]
    public void ComputeClampedTimerSeconds_AndValidatorBounds_WorkAsExpected()
    {
        Assert.AreEqual(1, RecurringScheduleService.ComputeClampedTimerSeconds(FixedNow.AddSeconds(-5), FixedNow));
        Assert.AreEqual(1, RecurringScheduleService.ComputeClampedTimerSeconds(FixedNow.AddMilliseconds(50), FixedNow));
        Assert.AreEqual(42, RecurringScheduleService.ComputeClampedTimerSeconds(FixedNow.AddSeconds(41.2), FixedNow));
        Assert.AreEqual(int.MaxValue, RecurringScheduleService.ComputeClampedTimerSeconds(FixedNow.AddSeconds((double)int.MaxValue + 500), FixedNow));

        var validator = new SqlServerTransportOptionsValidator();
        ValidateOptionsResult tooLow = validator.Validate(null, new SqlServerTransportOptions
        {
            ConnectionString = ValidConnectionString,
            RecurringMisfireGracePeriod = TimeSpan.FromMilliseconds(500),
        });
        ValidateOptionsResult tooHigh = validator.Validate(null, new SqlServerTransportOptions
        {
            ConnectionString = ValidConnectionString,
            RecurringMisfireGracePeriod = TimeSpan.FromHours(25),
        });
        ValidateOptionsResult ok = validator.Validate(null, new SqlServerTransportOptions
        {
            ConnectionString = ValidConnectionString,
            RecurringMisfireGracePeriod = TimeSpan.FromSeconds(60),
        });

        Assert.IsTrue(tooLow.Failed);
        Assert.IsTrue(tooHigh.Failed);
        Assert.IsTrue(ok.Succeeded);
    }

    private sealed class RecurringTestFixture
    {
        public RecurringTestFixture(TimeSpan? gracePeriod = null)
        {
            var opts = new SqlServerTransportOptions
            {
                ConnectionString = ValidConnectionString,
                RecurringMisfireGracePeriod = gracePeriod ?? ServiceBrokerServiceDefaults.DefaultRecurringMisfireGracePeriod,
                Endpoints = { new EndpointTopologyDefinition("jobs") },
            };
            Options = Microsoft.Extensions.Options.Options.Create(opts);
            Model = TopologyModel.Build(opts.ToTopologyOptions());
            TopologyProvider = new FakeTopologyStateProvider(Model);
            Store = new InMemoryRecurringScheduleStore();
            TransactionFactory = new FakeBrokerTransactionFactory();
            Transport = new FakeServiceBrokerTransport();
            Dispatcher = new FakeBrokerMessageDispatcher();
            Serializer = new SystemTextJsonMessageSerializer();
            TimeProvider = new MutableTimeProvider(FixedNow);
            Service = new RecurringScheduleService(
                TopologyProvider,
                Dispatcher,
                Store,
                TransactionFactory,
                Transport,
                Serializer,
                Options,
                NullLogger<RecurringScheduleService>.Instance,
                TimeProvider);
        }

        public IOptions<SqlServerTransportOptions> Options { get; }
        public TopologyModel Model { get; }
        public FakeTopologyStateProvider TopologyProvider { get; }
        public InMemoryRecurringScheduleStore Store { get; }
        public FakeBrokerTransactionFactory TransactionFactory { get; }
        public FakeServiceBrokerTransport Transport { get; }
        public FakeBrokerMessageDispatcher Dispatcher { get; }
        public SystemTextJsonMessageSerializer Serializer { get; }
        public MutableTimeProvider TimeProvider { get; }
        public RecurringScheduleService Service { get; }

        public ReadOnlyMemory<byte> CreateEnvelopeBytes(
            string payloadJson = """{"jobId":1}""",
            IReadOnlyDictionary<string, string>? headers = null)
        {
            using JsonDocument doc = JsonDocument.Parse(payloadJson);
            var envelope = new MessageEnvelope
            {
                EnvelopeVersion = MessageEnvelope.CurrentVersion,
                MessageId = Guid.CreateVersion7(),
                MessageType = "urn:message:jobs:run:v1",
                MessageTypes = ["urn:message:jobs:run:v1"],
                SchemaVersion = 1,
                SentAt = FixedNow,
                SourceService = Model.BusInitiatorServiceUri,
                ContentType = Serializer.ContentType,
                Headers = headers ?? new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
                Payload = doc.RootElement.Clone(),
            };
            return Serializer.SerializeEnvelope(envelope);
        }
    }

    private sealed class MutableTimeProvider(DateTimeOffset initial) : TimeProvider
    {
        private DateTimeOffset _now = initial;
        public override DateTimeOffset GetUtcNow() => _now;
        public void SetNow(DateTimeOffset value) => _now = value;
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

    private sealed class InMemoryRecurringScheduleStore : IRecurringScheduleStore
    {
        public Dictionary<string, RecurringScheduleRecord> Rows { get; } = new(StringComparer.OrdinalIgnoreCase);
        public IBrokerTransactionContext? LastUpdateTransaction { get; private set; }
        public Action? OnAfterUpdate { get; set; }

        public Task<RecurringScheduleLockedRow?> GetForUpsertLockedAsync(IBrokerTransactionContext transaction, string schemaName, string scheduleKey, CancellationToken cancellationToken = default) =>
            Task.FromResult(Rows.TryGetValue(scheduleKey, out RecurringScheduleRecord? r) ? ToLocked(r) : null);

        public Task InsertAsync(IBrokerTransactionContext transaction, string schemaName, RecurringScheduleWriteModel model, CancellationToken cancellationToken = default)
        {
            DateTimeOffset ts = ToUtc(model.TimestampUtc);
            Rows[model.ScheduleKey] = new RecurringScheduleRecord(
                model.ScheduleKey,
                model.ConversationHandle,
                model.Origin,
                model.CronExpression,
                model.TimeZoneId,
                model.MisfirePolicy,
                model.OperationKind,
                model.TargetEndpoint,
                model.PartitionKey,
                model.MessageTypes ?? [],
                model.EnvelopeJsonUtf8,
                model.TimeToLiveMs,
                model.IsPaused,
                model.NextFireTimeUtc.HasValue ? ToUtc(model.NextFireTimeUtc.Value) : null,
                LastFireTimeUtc: null,
                TotalFireCount: 0,
                ts,
                ts);
            return Task.CompletedTask;
        }

        public Task UpdateDefinitionAsync(IBrokerTransactionContext transaction, string schemaName, RecurringScheduleWriteModel model, CancellationToken cancellationToken = default)
        {
            LastUpdateTransaction = transaction;
            RecurringScheduleRecord existing = Rows[model.ScheduleKey];
            Rows[model.ScheduleKey] = existing with
            {
                ConversationHandle = model.ConversationHandle,
                CronExpression = model.CronExpression,
                TimeZoneId = model.TimeZoneId,
                MisfirePolicy = model.MisfirePolicy,
                OperationKind = model.OperationKind,
                TargetEndpoint = model.TargetEndpoint,
                PartitionKey = model.PartitionKey,
                MessageTypes = model.MessageTypes ?? [],
                EnvelopeJsonUtf8 = model.EnvelopeJsonUtf8,
                TimeToLiveMs = model.TimeToLiveMs,
                IsPaused = model.IsPaused,
                NextFireTimeUtc = model.NextFireTimeUtc.HasValue ? ToUtc(model.NextFireTimeUtc.Value) : null,
                UpdatedAtUtc = ToUtc(model.TimestampUtc),
            };
            OnAfterUpdate?.Invoke();
            return Task.CompletedTask;
        }

        public Task<RecurringScheduleLockedRow?> TryLockByConversationHandleAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, CancellationToken cancellationToken = default)
        {
            RecurringScheduleRecord? match = Rows.Values.FirstOrDefault(r => r.ConversationHandle == conversationHandle);
            return Task.FromResult(match is null ? null : ToLocked(match));
        }

        public Task<RecurringScheduleLockedRow?> TryLockByKeyAsync(IBrokerTransactionContext transaction, string schemaName, string scheduleKey, CancellationToken cancellationToken = default) =>
            Task.FromResult(Rows.TryGetValue(scheduleKey, out RecurringScheduleRecord? r) ? ToLocked(r) : null);

        public Task RecordFireAndRearmAsync(IBrokerTransactionContext transaction, string schemaName, string scheduleKey, Guid? conversationHandle, DateTime? nextFireTimeUtc, DateTime? lastFireTimeUtc, bool incrementFireCount, DateTime updatedAtUtc, CancellationToken cancellationToken = default)
        {
            RecurringScheduleRecord existing = Rows[scheduleKey];
            Rows[scheduleKey] = existing with
            {
                ConversationHandle = conversationHandle,
                NextFireTimeUtc = nextFireTimeUtc.HasValue ? ToUtc(nextFireTimeUtc.Value) : null,
                LastFireTimeUtc = lastFireTimeUtc.HasValue ? ToUtc(lastFireTimeUtc.Value) : existing.LastFireTimeUtc,
                TotalFireCount = existing.TotalFireCount + (incrementFireCount ? 1 : 0),
                UpdatedAtUtc = ToUtc(updatedAtUtc),
            };
            return Task.CompletedTask;
        }

        public Task SetPausedStateAsync(IBrokerTransactionContext transaction, string schemaName, string scheduleKey, bool isPaused, Guid? conversationHandle, DateTime? nextFireTimeUtc, DateTime updatedAtUtc, CancellationToken cancellationToken = default)
        {
            RecurringScheduleRecord existing = Rows[scheduleKey];
            Rows[scheduleKey] = existing with
            {
                IsPaused = isPaused,
                ConversationHandle = conversationHandle,
                NextFireTimeUtc = nextFireTimeUtc.HasValue ? ToUtc(nextFireTimeUtc.Value) : null,
                UpdatedAtUtc = ToUtc(updatedAtUtc),
            };
            return Task.CompletedTask;
        }

        public Task<(bool Deleted, Guid? OldConversationHandle)> DeleteAsync(IBrokerTransactionContext transaction, string schemaName, string scheduleKey, CancellationToken cancellationToken = default)
        {
            if (!Rows.Remove(scheduleKey, out RecurringScheduleRecord? removed))
            {
                return Task.FromResult<(bool, Guid?)>((false, null));
            }

            return Task.FromResult<(bool, Guid?)>((true, removed.ConversationHandle));
        }

        public Task<IReadOnlyList<string>> ListActiveKeysWithNullHandleAsync(string schemaName, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<string>>(
                [.. Rows.Values.Where(static r => !r.IsPaused && r.ConversationHandle is null).Select(static r => r.ScheduleKey).OrderBy(static k => k, StringComparer.Ordinal)]);

        public Task<IReadOnlyList<RecurringScheduleRecord>> ListAsync(string schemaName, int maxCount, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<RecurringScheduleRecord>>(
                [.. Rows.Values.OrderBy(static r => r.IsPaused).ThenBy(static r => r.NextFireTimeUtc).ThenBy(static r => r.ScheduleKey, StringComparer.Ordinal).Take(maxCount)]);

        public Task<RecurringScheduleCounts> GetCountsAsync(string schemaName, CancellationToken cancellationToken = default) =>
            Task.FromResult(new RecurringScheduleCounts(
                Rows.Count,
                Rows.Values.Count(static r => !r.IsPaused),
                Rows.Values.Count(static r => r.IsPaused)));

        private static RecurringScheduleLockedRow ToLocked(RecurringScheduleRecord r) =>
            new(
                r.ScheduleKey,
                r.ConversationHandle,
                r.Origin,
                r.CronExpression,
                r.TimeZoneId,
                r.MisfirePolicy,
                r.OperationKind,
                r.TargetEndpoint,
                r.PartitionKey,
                r.MessageTypes,
                r.EnvelopeJsonUtf8,
                r.TimeToLiveMs,
                r.IsPaused,
                r.NextFireTimeUtc,
                r.LastFireTimeUtc,
                r.TotalFireCount,
                r.CreatedAtUtc);

        private static DateTimeOffset ToUtc(DateTime value) =>
            new(DateTime.SpecifyKind(value, DateTimeKind.Utc), TimeSpan.Zero);
    }

    private sealed class EmptyScheduledMessageStore : IScheduledMessageStore
    {
        public Task InsertAsync(IBrokerTransactionContext transaction, string schemaName, Guid tokenId, Guid conversationHandle, ScheduledMessageOperationKind operationKind, string? targetEndpoint, string? partitionKey, IReadOnlyList<string>? messageTypes, ReadOnlyMemory<byte> envelopeJsonUtf8, DateTime scheduledEnqueueTimeUtc, DateTime createdAtUtc, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task<ScheduledMessageEntry?> ClaimForDispatchAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, bool deleteOnCompletion, DateTime dispatchedAtUtc, CancellationToken cancellationToken = default) =>
            Task.FromResult<ScheduledMessageEntry?>(null);

        public Task<Guid?> CancelAsync(IBrokerTransactionContext transaction, string schemaName, Guid tokenId, bool deleteOnCompletion, CancellationToken cancellationToken = default) =>
            Task.FromResult<Guid?>(null);

        public Task<IReadOnlyList<ScheduledMessageRecord>> ListPendingAsync(string schemaName, int maxCount, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<ScheduledMessageRecord>>([]);

        public Task<long> CountPendingAsync(string schemaName, CancellationToken cancellationToken = default) =>
            Task.FromResult(0L);

        public Task MarkFailedAsync(IBrokerTransactionContext transaction, string schemaName, ScheduledMessageEntry entry, DateTime failedAtUtc, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task<IReadOnlyList<ScheduledMessageRecord>> ListFailedAsync(string schemaName, int maxCount, CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlyList<ScheduledMessageRecord>>([]);

        public Task<long> CountFailedAsync(string schemaName, CancellationToken cancellationToken = default) =>
            Task.FromResult(0L);

        public Task<bool> DeleteFailedAsync(string schemaName, Guid tokenId, CancellationToken cancellationToken = default) =>
            Task.FromResult(false);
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
            factory?.RolledBackSavepoints.Add(savepointName);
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
        public List<string> Savepoints { get; } = [];
        public List<string> RolledBackSavepoints { get; } = [];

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

        public Task BeginConversationTimerAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int timeoutSeconds, CancellationToken cancellationToken = default)
        {
            Timers.Add((conversationHandle, timeoutSeconds));
            return Task.CompletedTask;
        }

        private async Task EndWithCallbackAsync(Func<Guid, CancellationToken, Task> callback, Guid handle, CancellationToken ct)
        {
            await callback(handle, ct).ConfigureAwait(false);
            EndedHandles.Add(handle);
        }
    }

    private sealed class FakeBrokerMessageDispatcher : IBrokerMessageDispatcher
    {
        public List<(string TargetServiceUri, string? PartitionKey)> Sent { get; } = [];
        public List<(IReadOnlyList<string> MessageTypes, string? PartitionKey)> Published { get; } = [];
        public Exception? ThrowOnPublish { get; set; }
        public Action? OnPublish { get; set; }

        public Task SendAsync(string endpointName, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task SendBatchAsync(IReadOnlyList<(string EndpointName, ReadOnlyMemory<byte> EnvelopeUtf8Bytes, string? PartitionKey)> messages, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task SendOnTransactionAsync(IBrokerTransactionContext transaction, string targetServiceUri, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, CancellationToken cancellationToken = default)
        {
            Sent.Add((targetServiceUri, partitionKey));
            return Task.CompletedTask;
        }

        public Task<PublishDispatchResult> PublishAsync(IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(new PublishDispatchResult(1, RoutedToAlternate: false));
        public Task PublishBatchAsync(IReadOnlyList<PublishBatchItem> messages, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task<PublishDispatchResult> PublishOnTransactionAsync(IBrokerTransactionContext transaction, IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken cancellationToken = default)
        {
            OnPublish?.Invoke();
            if (ThrowOnPublish is not null)
            {
                throw ThrowOnPublish;
            }

            Published.Add((messageTypes, partitionKey));
            return Task.FromResult(new PublishDispatchResult(1, RoutedToAlternate: false));
        }
    }
}
