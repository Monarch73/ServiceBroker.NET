using System.Text.Json;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Management;
using ServiceBroker.Net.Service.Topology;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests covering Feature #08 Wave 1: additive <c>Abstractions</c> contracts,
/// <see cref="ManagementOptionsValidator"/> scan bounds, <see cref="DeadLetterRoutingValidator"/>,
/// <see cref="TopologyModel"/> dead-letter routing propagation, and <see cref="DeadLetterEntryFilter"/>.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class SelectiveDlqFilterAndRoutingValidationUnitTests
{
    private const string TestConnectionString = "Server=localhost;Database=SbTest;Integrated Security=true;TrustServerCertificate=true;";
    private const string OrderCreatedUrn = "urn:example:order-created:v1";
    private const string OrderEventBaseUrn = "urn:example:order-event:v1";
    private const string PaymentFailedUrn = "urn:example:payment-failed:v1";

    private static readonly DateTimeOffset BaseTime = new(2026, 6, 15, 12, 0, 0, TimeSpan.Zero);

    [TestMethod]
    public void AbstractionsContractsExposeExpectedHeadersAndDefaults()
    {
        Assert.AreEqual("sb-dlq-replay-count", ServiceBrokerHeaders.DeadLetterReplayCount);

        var key = new DeadLetterQueueEntryKey(Guid.NewGuid(), 42);
        Assert.AreEqual(42, key.MessageSequenceNumber);

        var peek = new DeadLetterPeekResponse("orders", false, 0, []);
        Assert.AreEqual(0, peek.ScannedCount);
        Assert.IsFalse(peek.HasMore);

        var replayResponse = new DeadLetterReplayResponse("orders", 0, 0, []);
        Assert.AreEqual(0, replayResponse.ScannedCount);
        Assert.AreEqual(0, replayResponse.SkippedCount);
        Assert.IsNull(replayResponse.TargetEndpoint);

        var purgeResponse = new DeadLetterPurgeResponse("orders", 0);
        Assert.AreEqual(0, purgeResponse.ScannedCount);
        Assert.AreEqual(0, purgeResponse.SkippedCount);

        var diag = new EndpointDiagnosticsDto(
            "orders",
            "q_orders",
            "//servicebroker.net/services/orders",
            "q_orders_dlq",
            "//servicebroker.net/services/orders/dlq",
            IsReceiveEnabled: true,
            IsFlaggedDisabled: false,
            QueueDepth: 0,
            DeadLetterDepth: 0,
            ReceiveBatchCount: 0);
        Assert.IsNull(diag.DeadLetterEndpoint);
    }

    [TestMethod]
    public void RequestDtosRoundTripStringAndNumericDeadLetterReason()
    {
        var messageId = Guid.NewGuid();
        var convHandle = Guid.NewGuid();

        var replay = new DeadLetterReplayRequest(
            MaxCount: 10,
            MessageIds: [messageId],
            MessageType: OrderCreatedUrn,
            Reason: DeadLetterReason.RetryExhausted,
            OlderThanUtc: BaseTime.AddMinutes(5),
            NewerThanUtc: BaseTime.AddMinutes(-5),
            TargetEndpoint: "orders-retry",
            OriginalEndpoint: "orders");

        string replayJson = JsonSerializer.Serialize(replay);
        StringAssert.Contains(replayJson, "\"RetryExhausted\"");
        DeadLetterReplayRequest? replayFromString = JsonSerializer.Deserialize<DeadLetterReplayRequest>(replayJson);
        Assert.IsNotNull(replayFromString);
        Assert.AreEqual(DeadLetterReason.RetryExhausted, replayFromString.Reason);
        Assert.AreEqual("orders-retry", replayFromString.TargetEndpoint);
        Assert.AreEqual("orders", replayFromString.OriginalEndpoint);

        string replayNumericJson = $"{{\"MaxCount\":10,\"Reason\":{(int)DeadLetterReason.MessageExpired}}}";
        DeadLetterReplayRequest? replayFromNumber = JsonSerializer.Deserialize<DeadLetterReplayRequest>(replayNumericJson);
        Assert.IsNotNull(replayFromNumber);
        Assert.AreEqual(DeadLetterReason.MessageExpired, replayFromNumber.Reason);

        var purge = new DeadLetterPurgeRequest(
            Confirm: true,
            MaxCount: 25,
            MessageIds: [messageId],
            MessageType: PaymentFailedUrn,
            Reason: DeadLetterReason.DeserializationFailed,
            OlderThanUtc: BaseTime,
            NewerThanUtc: BaseTime.AddHours(-1),
            OriginalEndpoint: "billing",
            QueueEntryKeys: [new DeadLetterQueueEntryKey(convHandle, 7)]);

        string purgeJson = JsonSerializer.Serialize(purge);
        StringAssert.Contains(purgeJson, "\"DeserializationFailed\"");
        DeadLetterPurgeRequest? purgeFromString = JsonSerializer.Deserialize<DeadLetterPurgeRequest>(purgeJson);
        Assert.IsNotNull(purgeFromString);
        Assert.IsTrue(purgeFromString.Confirm);
        Assert.AreEqual(DeadLetterReason.DeserializationFailed, purgeFromString.Reason);
        Assert.HasCount(1, purgeFromString.QueueEntryKeys!);
        Assert.AreEqual(convHandle, purgeFromString.QueueEntryKeys![0].ConversationHandle);
        Assert.AreEqual(7, purgeFromString.QueueEntryKeys![0].MessageSequenceNumber);

        string purgeNumericJson = $"{{\"Confirm\":true,\"Reason\":{(int)DeadLetterReason.PoisonMessageQuarantined}}}";
        DeadLetterPurgeRequest? purgeFromNumber = JsonSerializer.Deserialize<DeadLetterPurgeRequest>(purgeNumericJson);
        Assert.IsNotNull(purgeFromNumber);
        Assert.AreEqual(DeadLetterReason.PoisonMessageQuarantined, purgeFromNumber.Reason);
    }

    [TestMethod]
    public void ManagementOptionsValidatorEnforcesScanBoundsAndDefaults()
    {
        var defaults = new ManagementOptions();
        Assert.AreEqual(5_000, defaults.MaxDeadLetterScanCount);
        Assert.AreEqual(64L * 1024 * 1024, defaults.MaxDeadLetterScanBytes);

        var validator = new ManagementOptionsValidator();
        Assert.IsTrue(validator.Validate(null, defaults).Succeeded);

        var zeroCount = new ManagementOptions { MaxDeadLetterScanCount = 0 };
        ValidateOptionsResult zeroCountResult = validator.Validate(null, zeroCount);
        Assert.IsTrue(zeroCountResult.Failed);
        StringAssert.Contains(zeroCountResult.FailureMessage, "MaxDeadLetterScanCount");

        var negativeBytes = new ManagementOptions { MaxDeadLetterScanBytes = -1 };
        ValidateOptionsResult negativeBytesResult = validator.Validate(null, negativeBytes);
        Assert.IsTrue(negativeBytesResult.Failed);
        StringAssert.Contains(negativeBytesResult.FailureMessage, "MaxDeadLetterScanBytes");

        var minValid = new ManagementOptions { MaxDeadLetterScanCount = 1, MaxDeadLetterScanBytes = 1 };
        Assert.IsTrue(validator.Validate(null, minValid).Succeeded);
    }

    [TestMethod]
    public void DeadLetterEntryFilterMatchesAndSemanticsAcrossAllCriteria()
    {
        var matchingId = Guid.NewGuid();
        var otherId = Guid.NewGuid();
        DeadLetterEnvelope matching = CreateDeadLetter(
            matchingId,
            OrderCreatedUrn,
            [OrderCreatedUrn, OrderEventBaseUrn],
            DeadLetterReason.RetryExhausted,
            BaseTime,
            "orders");

        DeadLetterEnvelope wrongType = CreateDeadLetter(
            matchingId,
            PaymentFailedUrn,
            [PaymentFailedUrn],
            DeadLetterReason.RetryExhausted,
            BaseTime,
            "orders");

        DeadLetterEnvelope wrongReason = CreateDeadLetter(
            matchingId,
            OrderCreatedUrn,
            [OrderCreatedUrn],
            DeadLetterReason.MessageExpired,
            BaseTime,
            "orders");

        DeadLetterEnvelope wrongEndpoint = CreateDeadLetter(
            matchingId,
            OrderCreatedUrn,
            [OrderCreatedUrn],
            DeadLetterReason.RetryExhausted,
            BaseTime,
            "billing");

        DeadLetterEnvelope tooOld = CreateDeadLetter(
            matchingId,
            OrderCreatedUrn,
            [OrderCreatedUrn],
            DeadLetterReason.RetryExhausted,
            BaseTime.AddSeconds(-1),
            "orders");

        DeadLetterEnvelope tooNew = CreateDeadLetter(
            matchingId,
            OrderCreatedUrn,
            [OrderCreatedUrn],
            DeadLetterReason.RetryExhausted,
            BaseTime.AddSeconds(1),
            "orders");

        DeadLetterEnvelope wrongId = CreateDeadLetter(
            otherId,
            OrderCreatedUrn,
            [OrderCreatedUrn, OrderEventBaseUrn],
            DeadLetterReason.RetryExhausted,
            BaseTime,
            "orders");

        // Primary message type with surrounding whitespace and different case; inclusive timestamps.
        DeadLetterEntryFilter peekFilter = DeadLetterEntryFilter.CreateForPeek(new DeadLetterPeekQuery(
            MessageType: $"  {OrderEventBaseUrn.ToUpperInvariant()}  ",
            Reason: DeadLetterReason.RetryExhausted,
            OlderThanUtc: BaseTime,
            NewerThanUtc: BaseTime,
            OriginalEndpoint: "  orders  "));

        Assert.IsTrue(peekFilter.HasAnyFilter);
        Assert.IsTrue(peekFilter.MatchesPeek(matching, "shared-errors"));
        Assert.IsFalse(peekFilter.MatchesPeek(wrongType, "shared-errors"));
        Assert.IsFalse(peekFilter.MatchesPeek(wrongReason, "shared-errors"));
        Assert.IsFalse(peekFilter.MatchesPeek(wrongEndpoint, "shared-errors"));
        Assert.IsFalse(peekFilter.MatchesPeek(tooOld, "shared-errors"));
        Assert.IsFalse(peekFilter.MatchesPeek(tooNew, "shared-errors"));

        DeadLetterEntryFilter replayFilter = DeadLetterEntryFilter.CreateForReplay(new DeadLetterReplayRequest(
            MessageIds: [matchingId],
            MessageType: OrderCreatedUrn.ToUpperInvariant(),
            Reason: DeadLetterReason.RetryExhausted,
            OlderThanUtc: BaseTime,
            NewerThanUtc: BaseTime,
            OriginalEndpoint: "orders"));

        Assert.IsTrue(replayFilter.MatchesReplay(matching, "shared-errors"));
        Assert.IsFalse(replayFilter.MatchesReplay(wrongId, "shared-errors"));
        Assert.IsFalse(replayFilter.MatchesReplay(wrongType, "shared-errors"));
        Assert.IsFalse(replayFilter.MatchesReplay(wrongReason, "shared-errors"));
        Assert.IsFalse(replayFilter.MatchesReplay(wrongEndpoint, "shared-errors"));
        Assert.IsFalse(replayFilter.MatchesReplay(tooOld, "shared-errors"));
        Assert.IsFalse(replayFilter.MatchesReplay(tooNew, "shared-errors"));
    }

    [TestMethod]
    public void DeadLetterEntryFilterPurgeUnionsMessageIdsAndQueueEntryKeysThenAndsAttributes()
    {
        var idMatch = Guid.NewGuid();
        var otherId = Guid.NewGuid();
        var keyMatch = new DeadLetterQueueEntryKey(Guid.NewGuid(), 12);
        var otherKey = new DeadLetterQueueEntryKey(Guid.NewGuid(), 13);

        DeadLetterEnvelope byId = CreateDeadLetter(
            idMatch,
            OrderCreatedUrn,
            [OrderCreatedUrn],
            DeadLetterReason.RetryExhausted,
            BaseTime,
            "orders");
        DeadLetterEnvelope byKeyWrongReason = CreateDeadLetter(
            otherId,
            OrderCreatedUrn,
            [OrderCreatedUrn],
            DeadLetterReason.MessageExpired,
            BaseTime,
            "orders");
        DeadLetterEnvelope byKeyRightReason = CreateDeadLetter(
            otherId,
            OrderCreatedUrn,
            [OrderCreatedUrn],
            DeadLetterReason.RetryExhausted,
            BaseTime,
            "orders");
        DeadLetterEnvelope neither = CreateDeadLetter(
            otherId,
            OrderCreatedUrn,
            [OrderCreatedUrn],
            DeadLetterReason.RetryExhausted,
            BaseTime,
            "orders");

        DeadLetterEntryFilter unionFilter = DeadLetterEntryFilter.CreateForPurge(new DeadLetterPurgeRequest(
            Confirm: true,
            MessageIds: [idMatch],
            Reason: DeadLetterReason.RetryExhausted,
            QueueEntryKeys: [keyMatch]));

        Assert.IsTrue(unionFilter.HasAnyFilter);
        Assert.IsFalse(unionFilter.HasExactQueueKeySelection);
        Assert.IsTrue(unionFilter.ContainsQueueEntryKey(keyMatch));
        Assert.IsFalse(unionFilter.ContainsQueueEntryKey(otherKey));
        Assert.IsTrue(unionFilter.MatchesPurge(otherKey, byId, "orders"));
        Assert.IsTrue(unionFilter.MatchesPurge(keyMatch, byKeyRightReason, "orders"));
        Assert.IsFalse(unionFilter.MatchesPurge(keyMatch, byKeyWrongReason, "orders"));
        Assert.IsFalse(unionFilter.MatchesPurge(otherKey, neither, "orders"));

        DeadLetterEntryFilter exactKeyFilter = DeadLetterEntryFilter.CreateForPurge(new DeadLetterPurgeRequest(
            Confirm: true,
            QueueEntryKeys: [keyMatch, keyMatch, otherKey]));

        Assert.IsTrue(exactKeyFilter.HasExactQueueKeySelection);
        Assert.AreEqual(2, exactKeyFilter.ExactQueueKeyCount);
        Assert.IsTrue(exactKeyFilter.MatchesPurge(keyMatch, dlqEnvelope: null, "orders"));
        Assert.IsFalse(exactKeyFilter.MatchesPurge(new DeadLetterQueueEntryKey(Guid.NewGuid(), 99), dlqEnvelope: null, "orders"));
    }

    [TestMethod]
    public void DeadLetterEntryFilterHandlesRawAndCanonicalCorruptEntries()
    {
        var corruptKey = new DeadLetterQueueEntryKey(Guid.NewGuid(), 1);
        DeadLetterEnvelope canonicalCorrupt = new(
            DeadLetterEnvelope.CurrentVersion,
            BaseTime,
            DeadLetterReason.DeserializationFailed,
            "orders",
            "//servicebroker.net/services/orders",
            corruptKey.ConversationHandle,
            corruptKey.MessageSequenceNumber,
            new FaultMetadata("JsonException", "Bad JSON", null, RetryAttempts: 1, RedeliveryAttempts: 0, HostName: "host-1"),
            OriginalEnvelope: null,
            RawBodyBase64: "AAAA");

        DeadLetterEntryFilter reasonFilter = DeadLetterEntryFilter.CreateForPeek(
            new DeadLetterPeekQuery(Reason: DeadLetterReason.DeserializationFailed));
        Assert.IsTrue(reasonFilter.MatchesPeek(null, "orders"));
        Assert.IsTrue(reasonFilter.MatchesPeek(canonicalCorrupt, "shared-errors"));
        Assert.IsFalse(reasonFilter.MatchesReplay(null, "orders"));
        Assert.IsFalse(reasonFilter.MatchesReplay(canonicalCorrupt, "shared-errors"));
        Assert.IsTrue(reasonFilter.MatchesPurge(corruptKey, null, "orders"));
        Assert.IsTrue(reasonFilter.MatchesPurge(corruptKey, canonicalCorrupt, "shared-errors"));

        DeadLetterEntryFilter typeFilter = DeadLetterEntryFilter.CreateForPeek(
            new DeadLetterPeekQuery(MessageType: OrderCreatedUrn));
        Assert.IsFalse(typeFilter.MatchesPeek(null, "orders"));
        Assert.IsFalse(typeFilter.MatchesPeek(canonicalCorrupt, "shared-errors"));
        Assert.IsFalse(typeFilter.MatchesPurge(corruptKey, null, "orders"));
        Assert.IsFalse(typeFilter.MatchesPurge(corruptKey, canonicalCorrupt, "shared-errors"));

        DeadLetterEntryFilter timeFilter = DeadLetterEntryFilter.CreateForPeek(
            new DeadLetterPeekQuery(NewerThanUtc: BaseTime.AddMinutes(-1), OlderThanUtc: BaseTime.AddMinutes(1)));
        Assert.IsFalse(timeFilter.MatchesPeek(null, "orders"));
        Assert.IsTrue(timeFilter.MatchesPeek(canonicalCorrupt, "shared-errors"));
        Assert.IsFalse(timeFilter.MatchesPurge(corruptKey, null, "orders"));
        Assert.IsTrue(timeFilter.MatchesPurge(corruptKey, canonicalCorrupt, "shared-errors"));

        DeadLetterEntryFilter endpointFallbackFilter = DeadLetterEntryFilter.CreateForPeek(
            new DeadLetterPeekQuery(OriginalEndpoint: "orders"));
        Assert.IsTrue(endpointFallbackFilter.MatchesPeek(null, "orders"));
        Assert.IsFalse(endpointFallbackFilter.MatchesPeek(null, "billing"));
        Assert.IsTrue(endpointFallbackFilter.MatchesPeek(canonicalCorrupt, "shared-errors"));
    }

    [TestMethod]
    public void DeadLetterEntryFilterValidationRejectsInvalidInputs()
    {
        Assert.ThrowsExactly<ManagementOperationValidationException>(() =>
            DeadLetterEntryFilter.CreateForPeek(new DeadLetterPeekQuery(
                NewerThanUtc: BaseTime.AddMinutes(1),
                OlderThanUtc: BaseTime)));

        Assert.ThrowsExactly<ManagementOperationValidationException>(() =>
            DeadLetterEntryFilter.CreateForPeek(new DeadLetterPeekQuery(
                Reason: (DeadLetterReason)999)));

        Assert.ThrowsExactly<ManagementOperationValidationException>(() =>
            DeadLetterEntryFilter.CreateForPeek(new DeadLetterPeekQuery(
                OriginalEndpoint: "INVALID_UPPERCASE")));

        Assert.ThrowsExactly<ManagementOperationValidationException>(() =>
            DeadLetterEntryFilter.CreateForPeek(new DeadLetterPeekQuery(
                OriginalEndpoint: "   ")));

        Assert.ThrowsExactly<ManagementOperationValidationException>(() =>
            DeadLetterEntryFilter.CreateForReplay(new DeadLetterReplayRequest(
                MessageIds: [Guid.Empty])));

        Assert.ThrowsExactly<ManagementOperationValidationException>(() =>
            DeadLetterEntryFilter.CreateForPurge(new DeadLetterPurgeRequest(
                Confirm: true,
                QueueEntryKeys: [new DeadLetterQueueEntryKey(Guid.Empty, 1)])));

        Assert.ThrowsExactly<ManagementOperationValidationException>(() =>
            DeadLetterEntryFilter.CreateForPurge(new DeadLetterPurgeRequest(
                Confirm: true,
                QueueEntryKeys: [new DeadLetterQueueEntryKey(Guid.NewGuid(), -1)])));

        Assert.ThrowsExactly<ManagementOperationValidationException>(() =>
            DeadLetterEntryFilter.CreateForPurge(new DeadLetterPurgeRequest(
                Confirm: true,
                QueueEntryKeys: [null!])));

        DeadLetterEntryFilter emptyFilter = DeadLetterEntryFilter.CreateForPeek(null);
        Assert.IsFalse(emptyFilter.HasAnyFilter);
    }

    [TestMethod]
    public void DeadLetterRoutingValidatorAcceptsValidChainsDynamicRoutesAndMergesTopologyOptions()
    {
        var options = new SqlServerTransportOptions { ConnectionString = TestConnectionString };
        options.Endpoints.Add(new EndpointTopologyDefinition("ep-a", DeadLetterEndpoint: "ep-b"));
        options.Endpoints.Add(new EndpointTopologyDefinition("ep-b", DeadLetterEndpoint: "ep-c"));
        options.Endpoints.Add(new EndpointTopologyDefinition("ep-c"));
        options.Endpoints.Add(new EndpointTopologyDefinition("ep-d"));
        options.EndpointRoutes["ep-d"] = new EndpointRoutingOptions { DeadLetterEndpoint = "ep-c" };
        options.EndpointRoutes["//servicebroker.net/services/dynamic-orders"] = new EndpointRoutingOptions
        {
            DeadLetterEndpoint = "ep-c",
        };

        var validator = new SqlServerTransportOptionsValidator();
        Assert.IsTrue(validator.Validate(null, options).Succeeded);

        TopologyOptions topologyOptions = options.ToTopologyOptions(
            [new EndpointTopologyDefinition("dynamic-orders")]);
        TopologyModel model = TopologyModel.Build(topologyOptions);

        Assert.AreEqual("ep-b", model.Endpoints.Single(e => e.EndpointName == "ep-a").DeadLetterEndpoint);
        Assert.AreEqual("ep-c", model.Endpoints.Single(e => e.EndpointName == "ep-b").DeadLetterEndpoint);
        Assert.IsNull(model.Endpoints.Single(e => e.EndpointName == "ep-c").DeadLetterEndpoint);
        Assert.AreEqual("ep-c", model.Endpoints.Single(e => e.EndpointName == "ep-d").DeadLetterEndpoint);
        Assert.AreEqual("ep-c", model.Endpoints.Single(e => e.EndpointName == "dynamic-orders").DeadLetterEndpoint);
    }

    [TestMethod]
    public void DeadLetterRoutingValidatorRejectsConflictsMissingTargetsInvalidSlugsAndCycles()
    {
        var validator = new SqlServerTransportOptionsValidator();

        // Conflict between Endpoints and EndpointRoutes (including full service URI key)
        var conflict = new SqlServerTransportOptions { ConnectionString = TestConnectionString };
        conflict.Endpoints.Add(new EndpointTopologyDefinition("orders", DeadLetterEndpoint: "dlq-a"));
        conflict.Endpoints.Add(new EndpointTopologyDefinition("dlq-a"));
        conflict.Endpoints.Add(new EndpointTopologyDefinition("dlq-b"));
        conflict.EndpointRoutes["//servicebroker.net/services/orders"] = new EndpointRoutingOptions
        {
            DeadLetterEndpoint = "dlq-b",
        };
        ValidateOptionsResult conflictResult = validator.Validate(null, conflict);
        Assert.IsTrue(conflictResult.Failed);
        StringAssert.Contains(conflictResult.FailureMessage, "Conflicting");

        // Invalid target slug
        var invalidSlug = new SqlServerTransportOptions { ConnectionString = TestConnectionString };
        invalidSlug.Endpoints.Add(new EndpointTopologyDefinition("orders", DeadLetterEndpoint: "BAD SLUG!"));
        ValidateOptionsResult invalidSlugResult = validator.Validate(null, invalidSlug);
        Assert.IsTrue(invalidSlugResult.Failed);
        StringAssert.Contains(invalidSlugResult.FailureMessage, "Invalid DeadLetterEndpoint");

        // Missing target endpoint
        var missingTarget = new SqlServerTransportOptions { ConnectionString = TestConnectionString };
        missingTarget.Endpoints.Add(new EndpointTopologyDefinition("orders", DeadLetterEndpoint: "shared-errors"));
        ValidateOptionsResult missingResult = validator.Validate(null, missingTarget);
        Assert.IsTrue(missingResult.Failed);
        StringAssert.Contains(missingResult.FailureMessage, "shared-errors");
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => TopologyModel.Build(missingTarget.ToTopologyOptions()));

        // Self-loop (a -> a)
        var selfLoop = new SqlServerTransportOptions { ConnectionString = TestConnectionString };
        selfLoop.Endpoints.Add(new EndpointTopologyDefinition("ep-a", DeadLetterEndpoint: "ep-a"));
        ValidateOptionsResult selfLoopResult = validator.Validate(null, selfLoop);
        Assert.IsTrue(selfLoopResult.Failed);
        StringAssert.Contains(selfLoopResult.FailureMessage, "cycle");
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => TopologyModel.Build(selfLoop.ToTopologyOptions()));

        // 2-node cycle across Endpoints and EndpointRoutes URI key (a -> b -> a)
        var twoCycle = new SqlServerTransportOptions { ConnectionString = TestConnectionString };
        twoCycle.Endpoints.Add(new EndpointTopologyDefinition("ep-a", DeadLetterEndpoint: "ep-b"));
        twoCycle.Endpoints.Add(new EndpointTopologyDefinition("ep-b"));
        twoCycle.EndpointRoutes["//servicebroker.net/services/ep-b"] = new EndpointRoutingOptions
        {
            DeadLetterEndpoint = "ep-a",
        };
        ValidateOptionsResult twoCycleResult = validator.Validate(null, twoCycle);
        Assert.IsTrue(twoCycleResult.Failed);
        StringAssert.Contains(twoCycleResult.FailureMessage, "ep-a -> ep-b -> ep-a");
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => TopologyModel.Build(twoCycle.ToTopologyOptions()));

        // 3-node cycle (a -> b -> c -> b)
        var threeCycle = new SqlServerTransportOptions { ConnectionString = TestConnectionString };
        threeCycle.Endpoints.Add(new EndpointTopologyDefinition("ep-a", DeadLetterEndpoint: "ep-b"));
        threeCycle.Endpoints.Add(new EndpointTopologyDefinition("ep-b", DeadLetterEndpoint: "ep-c"));
        threeCycle.Endpoints.Add(new EndpointTopologyDefinition("ep-c", DeadLetterEndpoint: "ep-b"));
        ValidateOptionsResult threeCycleResult = validator.Validate(null, threeCycle);
        Assert.IsTrue(threeCycleResult.Failed);
        StringAssert.Contains(threeCycleResult.FailureMessage, "ep-b -> ep-c -> ep-b");
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => TopologyModel.Build(threeCycle.ToTopologyOptions()));
    }

    private static DeadLetterEnvelope CreateDeadLetter(
        Guid messageId,
        string messageType,
        IReadOnlyList<string> messageTypes,
        DeadLetterReason reason,
        DateTimeOffset deadLetteredAt,
        string originalEndpoint)
    {
        var payload = JsonDocument.Parse("{}").RootElement.Clone();
        var original = new MessageEnvelope
        {
            MessageId = messageId,
            MessageType = messageType,
            MessageTypes = messageTypes,
            SentAt = deadLetteredAt.AddMinutes(-1),
            SourceService = $"//servicebroker.net/services/{originalEndpoint}",
            Payload = payload,
        };

        return new DeadLetterEnvelope(
            DeadLetterEnvelope.CurrentVersion,
            deadLetteredAt,
            reason,
            originalEndpoint,
            $"//servicebroker.net/services/{originalEndpoint}",
            Guid.NewGuid(),
            1,
            new FaultMetadata("InvalidOperationException", "boom", null, RetryAttempts: 3, RedeliveryAttempts: 0, HostName: "host-1"),
            original,
            RawBodyBase64: null);
    }
}
