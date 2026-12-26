using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Security;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Processes per-delivery settlement outcomes (ACK, NACK, lease expiration, abandonment)
/// and Tier 3 poison-message quarantine inside the active SQL <c>RECEIVE</c> transaction.
/// </summary>
internal sealed partial class MessageSettlementProcessor
{
    private readonly ITopologyStateProvider _topologyStateProvider;
    private readonly IServiceBrokerTransport _transport;
    private readonly IBrokerMessageDispatcher _dispatcher;
    private readonly IScheduledMessageService _scheduledMessageService;
    private readonly SqlServerTransportOptions _options;
    private readonly IMessageSerializer _serializer;
    private readonly DeadLetterRouter _deadLetterRouter;
    private readonly DelayedRetryScheduler _delayedRetryScheduler;
    private readonly PoisonMessageGuard _poisonGuard;
    private readonly ReceivePipelineState _pipelineState;
    private readonly IBrokerAuthorizer _authorizer;
    private readonly ILogger _logger;
    private readonly TimeProvider _timeProvider;

    public MessageSettlementProcessor(
        ITopologyStateProvider topologyStateProvider,
        IServiceBrokerTransport transport,
        IBrokerMessageDispatcher dispatcher,
        IScheduledMessageService scheduledMessageService,
        IOptions<SqlServerTransportOptions> options,
        IMessageSerializer serializer,
        DeadLetterRouter deadLetterRouter,
        DelayedRetryScheduler delayedRetryScheduler,
        PoisonMessageGuard poisonGuard,
        ReceivePipelineState pipelineState,
        IBrokerAuthorizer authorizer,
        ILogger<MessageSettlementProcessor>? logger = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(topologyStateProvider);
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(dispatcher);
        ArgumentNullException.ThrowIfNull(scheduledMessageService);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentNullException.ThrowIfNull(deadLetterRouter);
        ArgumentNullException.ThrowIfNull(delayedRetryScheduler);
        ArgumentNullException.ThrowIfNull(poisonGuard);
        ArgumentNullException.ThrowIfNull(pipelineState);
        ArgumentNullException.ThrowIfNull(authorizer);

        _topologyStateProvider = topologyStateProvider;
        _transport = transport;
        _dispatcher = dispatcher;
        _scheduledMessageService = scheduledMessageService;
        _options = options.Value;
        _serializer = serializer;
        _deadLetterRouter = deadLetterRouter;
        _delayedRetryScheduler = delayedRetryScheduler;
        _poisonGuard = poisonGuard;
        _pipelineState = pipelineState;
        _authorizer = authorizer;
        _logger = logger ?? (ILogger)NullLogger<MessageSettlementProcessor>.Instance;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    public async Task QuarantinePoisonMessageAsync(
        EndpointTopologyModel endpoint,
        IBrokerTransactionContext transaction,
        ReceivedBrokerMessage message,
        MessageEnvelope? parsedEnvelope,
        int rollbackCount,
        string? poisonReason,
        int redeliveryAttempt,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(message);

        var poisonFault = new FaultMetadata(
            ExceptionType: typeof(InvalidOperationException).FullName!,
            Message: poisonReason ?? $"Message quarantined after {rollbackCount} consecutive outer rollbacks/client aborts.",
            StackTrace: null,
            RetryAttempts: rollbackCount,
            RedeliveryAttempts: redeliveryAttempt,
            HostName: Environment.MachineName);

        await _deadLetterRouter.SendToDeadLetterAsync(
            _topologyStateProvider.CurrentModel,
            endpoint,
            transaction,
            message,
            parsedEnvelope,
            DeadLetterReason.PoisonMessageQuarantined,
            poisonFault,
            cancellationToken).ConfigureAwait(false);

        _pipelineState.IncrementQuarantinedPoison();
        ServiceBrokerMetrics.RecordPoisonQuarantined(endpoint.MetricEndpointName);
        string quarantineOutcome = endpoint.HasDeadLetterQueue || !string.IsNullOrWhiteSpace(endpoint.DeadLetterEndpoint)
            ? "to native DLQ"
            : "(discarded; DLQ disabled)";
        LogPoisonMessageQuarantined(
            _logger,
            endpoint.EndpointName,
            message.ConversationHandle,
            message.MessageSequenceNumber,
            rollbackCount,
            quarantineOutcome);
    }

    public Task<SettlementOutcome> ProcessSettlementAsync(
        EndpointTopologyModel endpoint,
        IBrokerTransactionContext transaction,
        ReceivedBrokerMessage message,
        MessageEnvelope? parsedEnvelope,
        int redeliveryAttempt,
        string savepointName,
        string deliveryId,
        bool expectsResponse,
        DeliverySettlement settlement,
        CreditWindow creditWindow,
        ISet<Guid> endedHandles,
        CancellationToken cancellationToken,
        BrokerPrincipal? principal = null,
        bool suppressPoisonRecording = false)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(message);
        ArgumentException.ThrowIfNullOrWhiteSpace(savepointName);
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId);
        ArgumentNullException.ThrowIfNull(settlement);
        ArgumentNullException.ThrowIfNull(creditWindow);
        ArgumentNullException.ThrowIfNull(endedHandles);

        BrokerPrincipal effectivePrincipal = principal ?? BrokerPrincipal.Anonymous;

        return settlement.Kind switch
        {
            SettlementKind.Ack when settlement.Ack is not null =>
                ProcessAckAsync(transaction, message, settlement.Ack, effectivePrincipal, endedHandles, cancellationToken),
            SettlementKind.Nack when settlement.Nack is not null =>
                ProcessNackAsync(
                    endpoint,
                    transaction,
                    message,
                    parsedEnvelope,
                    redeliveryAttempt,
                    savepointName,
                    expectsResponse,
                    settlement.Nack,
                    effectivePrincipal,
                    endedHandles,
                    cancellationToken),
            _ => Task.FromResult(ProcessExpiredOrAbandoned(endpoint, message, deliveryId, settlement.Kind, creditWindow, suppressPoisonRecording)),
        };
    }

    internal static DeadLetterReason ResolveDeadLetterReason(int rawReason, bool hasParsedEnvelope)
    {
        if (rawReason > 0 && Enum.IsDefined(typeof(DeadLetterReason), rawReason))
        {
            return (DeadLetterReason)rawReason;
        }

        return hasParsedEnvelope ? DeadLetterReason.NonRetryableException : DeadLetterReason.DeserializationFailed;
    }

    private async Task<SettlementOutcome> ProcessAckAsync(
        IBrokerTransactionContext transaction,
        ReceivedBrokerMessage message,
        DeliveryAckPayload ack,
        BrokerPrincipal principal,
        ISet<Guid> endedHandles,
        CancellationToken cancellationToken)
    {
        // Authorize ALL downstream operations BEFORE executing any SQL send, publish, or schedule
        // so a denied item never produces partial side effects.
        IReadOnlyList<string>[] resolvedPublishTypes = AuthorizeDownstreamAckOperations(principal, ack);

        foreach (DownstreamSendItem downstream in ack.DownstreamSends)
        {
            string targetServiceUri = _topologyStateProvider.ResolveTargetServiceUri(downstream.EndpointName);
            string? partitionKey = string.IsNullOrEmpty(downstream.PartitionKey)
                ? null
                : downstream.PartitionKey;
            await _dispatcher.SendOnTransactionAsync(
                transaction,
                targetServiceUri,
                downstream.EnvelopeJsonUtf8,
                partitionKey,
                cancellationToken).ConfigureAwait(false);
        }

        for (int i = 0; i < ack.DownstreamPublishes.Count; i++)
        {
            DownstreamPublishItem downstreamPublish = ack.DownstreamPublishes[i];
            string? partitionKey = string.IsNullOrEmpty(downstreamPublish.PartitionKey)
                ? null
                : downstreamPublish.PartitionKey;
            await _dispatcher.PublishOnTransactionAsync(
                transaction,
                resolvedPublishTypes[i],
                downstreamPublish.EnvelopeJsonUtf8,
                partitionKey,
                cancellationToken).ConfigureAwait(false);
        }

        if (ack.DownstreamSchedules is { Count: > 0 })
        {
            foreach (DownstreamScheduleItem downstreamSchedule in ack.DownstreamSchedules)
            {
                await _scheduledMessageService.ScheduleOnTransactionAsync(
                    transaction,
                    new ScheduleMessageCommand(
                        TokenId: downstreamSchedule.TokenId,
                        OperationKind: downstreamSchedule.OperationKind,
                        EndpointName: downstreamSchedule.EndpointName,
                        PartitionKey: downstreamSchedule.PartitionKey,
                        MessageTypes: downstreamSchedule.MessageTypes,
                        EnvelopeJsonUtf8: downstreamSchedule.EnvelopeJsonUtf8,
                        ScheduledEnqueueTimeUtc: downstreamSchedule.ScheduledEnqueueTimeUtc),
                    cancellationToken).ConfigureAwait(false);
            }
        }

        // Atomic Request/Response reply + graceful END CONVERSATION (ADR-009, FR-030)
        if (ack.ResponseEnvelopeJsonUtf8.Length > 0)
        {
            await SendAndEndConversationIgnoringDialogErrorsAsync(
                transaction,
                message.ConversationHandle,
                ack.ResponseEnvelopeJsonUtf8,
                endedHandles,
                cancellationToken).ConfigureAwait(false);
        }

        return new SettlementOutcome(CommitMessage: true, RollbackOuterTransaction: false);
    }

    private Task<SettlementOutcome> ProcessNackAsync(
        EndpointTopologyModel endpoint,
        IBrokerTransactionContext transaction,
        ReceivedBrokerMessage message,
        MessageEnvelope? parsedEnvelope,
        int redeliveryAttempt,
        string savepointName,
        bool expectsResponse,
        DeliveryNackPayload nack,
        BrokerPrincipal principal,
        ISet<Guid> endedHandles,
        CancellationToken cancellationToken) => nack.Action switch
        {
            DeliveryNackAction.Discard =>
                Task.FromResult(new SettlementOutcome(CommitMessage: true, RollbackOuterTransaction: false)),
            DeliveryNackAction.RequestFault when expectsResponse =>
                ProcessRequestFaultAsync(endpoint, transaction, message, parsedEnvelope, savepointName, nack, endedHandles, cancellationToken),
            DeliveryNackAction.DelayedRedelivery when parsedEnvelope is not null =>
                ProcessDelayedRedeliveryAsync(endpoint, transaction, message, parsedEnvelope, savepointName, nack, cancellationToken),
            _ =>
                ProcessDeadLetterAsync(endpoint, transaction, message, parsedEnvelope, redeliveryAttempt, savepointName, nack, principal, cancellationToken),
        };

    private async Task<SettlementOutcome> ProcessRequestFaultAsync(
        EndpointTopologyModel endpoint,
        IBrokerTransactionContext transaction,
        ReceivedBrokerMessage message,
        MessageEnvelope? parsedEnvelope,
        string savepointName,
        DeliveryNackPayload nack,
        ISet<Guid> endedHandles,
        CancellationToken cancellationToken)
    {
        if (!await TryRollbackToSavepointOrRecordFailureAsync(
                transaction,
                message,
                savepointName,
                "Doomed SQL transaction during RequestFault handling.",
                cancellationToken).ConfigureAwait(false))
        {
            return new SettlementOutcome(CommitMessage: false, RollbackOuterTransaction: true);
        }

        ReadOnlyMemory<byte> faultBytes = RequestFaultEnvelopeFactory.CreateBytes(
            _serializer,
            _timeProvider,
            parsedEnvelope,
            endpoint.ServiceUri,
            parsedEnvelope?.MessageId ?? Guid.Empty,
            nack.ExceptionType,
            nack.FaultMessage,
            nack.FaultErrorCode);

        await SendAndEndConversationIgnoringDialogErrorsAsync(
            transaction,
            message.ConversationHandle,
            faultBytes,
            endedHandles,
            cancellationToken).ConfigureAwait(false);

        return new SettlementOutcome(CommitMessage: true, RollbackOuterTransaction: false);
    }

    private async Task<SettlementOutcome> ProcessDelayedRedeliveryAsync(
        EndpointTopologyModel endpoint,
        IBrokerTransactionContext transaction,
        ReceivedBrokerMessage message,
        MessageEnvelope parsedEnvelope,
        string savepointName,
        DeliveryNackPayload nack,
        CancellationToken cancellationToken)
    {
        // Tier 2: Roll back savepoint -> schedule native BEGIN CONVERSATION TIMER -> commit outer tx (0 SQL rollbacks; FR-037)
        if (!await TryRollbackToSavepointOrRecordFailureAsync(
                transaction,
                message,
                savepointName,
                "Doomed SQL transaction during DelayedRedelivery scheduling.",
                cancellationToken).ConfigureAwait(false))
        {
            return new SettlementOutcome(CommitMessage: false, RollbackOuterTransaction: true);
        }

        await _delayedRetryScheduler.ScheduleAsync(
            _topologyStateProvider.CurrentModel,
            endpoint,
            transaction,
            parsedEnvelope,
            nack.DelaySeconds,
            nack.RetryAttempts,
            cancellationToken).ConfigureAwait(false);

        return new SettlementOutcome(CommitMessage: true, RollbackOuterTransaction: false);
    }

    private async Task<SettlementOutcome> ProcessDeadLetterAsync(
        EndpointTopologyModel endpoint,
        IBrokerTransactionContext transaction,
        ReceivedBrokerMessage message,
        MessageEnvelope? parsedEnvelope,
        int redeliveryAttempt,
        string savepointName,
        DeliveryNackPayload nack,
        BrokerPrincipal principal,
        CancellationToken cancellationToken)
    {
        IReadOnlyList<DownstreamPublishItem>? faultPublishes = nack.FaultPublishes;
        IReadOnlyList<string>[]? resolvedFaultTypes = null;

        if (faultPublishes is { Count: > 0 })
        {
            // Layer 1: Strict pre-savepoint validation (no DLQ write, no publish, no poison strike on rejection).
            if (!TryValidateFaultPublishes(
                    endpoint.EndpointName,
                    nack.DeliveryId,
                    parsedEnvelope,
                    faultPublishes,
                    out resolvedFaultTypes))
            {
                return new SettlementOutcome(CommitMessage: false, RollbackOuterTransaction: true);
            }

            // Layer 2: Feature #04 ACL authorization BEFORE savepoint rollback / DLQ write.
            for (int i = 0; i < resolvedFaultTypes.Length; i++)
            {
                _authorizer.AuthorizeFaultPublish(principal, endpoint.EndpointName, resolvedFaultTypes[i]);
            }
        }

        // Tier 4: Roll back savepoint -> route structured DeadLetterEnvelope to native DLQ -> commit outer tx (0 SQL rollbacks; FR-038)
        if (!await TryRollbackToSavepointOrRecordFailureAsync(
                transaction,
                message,
                savepointName,
                "Doomed SQL transaction during DeadLetter routing.",
                cancellationToken).ConfigureAwait(false))
        {
            return new SettlementOutcome(CommitMessage: false, RollbackOuterTransaction: true);
        }

        DeadLetterReason dlqReason = ResolveDeadLetterReason(nack.DeadLetterReason, parsedEnvelope is not null);
        var fault = new FaultMetadata(
            ExceptionType: string.IsNullOrWhiteSpace(nack.ExceptionType)
                ? typeof(InvalidOperationException).FullName!
                : nack.ExceptionType,
            Message: string.IsNullOrWhiteSpace(nack.FaultMessage)
                ? "Consumer faulted message."
                : nack.FaultMessage,
            StackTrace: string.IsNullOrWhiteSpace(nack.StackTrace) ? null : nack.StackTrace,
            RetryAttempts: nack.RetryAttempts,
            RedeliveryAttempts: redeliveryAttempt,
            HostName: string.IsNullOrWhiteSpace(nack.ClientHostName)
                ? Environment.MachineName
                : nack.ClientHostName);

        await _deadLetterRouter.SendToDeadLetterAsync(
            _topologyStateProvider.CurrentModel,
            endpoint,
            transaction,
            message,
            parsedEnvelope,
            dlqReason,
            fault,
            cancellationToken).ConfigureAwait(false);

        if (faultPublishes is { Count: > 0 } && resolvedFaultTypes is not null)
        {
            for (int i = 0; i < faultPublishes.Count; i++)
            {
                DownstreamPublishItem faultPublish = faultPublishes[i];
                string? partitionKey = string.IsNullOrEmpty(faultPublish.PartitionKey)
                    ? null
                    : faultPublish.PartitionKey;
                await _dispatcher.PublishOnTransactionAsync(
                    transaction,
                    resolvedFaultTypes[i],
                    faultPublish.EnvelopeJsonUtf8,
                    partitionKey,
                    cancellationToken).ConfigureAwait(false);
            }

            ServiceBrokerMetrics.RecordFaultPublished(
                endpoint.MetricEndpointName,
                ServiceBrokerDiagnostics.Components.Service,
                faultPublishes.Count);
            LogFaultEventPublished(_logger, endpoint.EndpointName, nack.DeliveryId, faultPublishes.Count);
        }

        return new SettlementOutcome(CommitMessage: true, RollbackOuterTransaction: false);
    }

    private bool TryValidateFaultPublishes(
        string endpointName,
        string deliveryId,
        MessageEnvelope? parsedEnvelope,
        IReadOnlyList<DownstreamPublishItem> faultPublishes,
        out IReadOnlyList<string>[] resolvedFaultTypes)
    {
        resolvedFaultTypes = [];

        if (parsedEnvelope is null)
        {
            LogFaultPublishValidationRejected(_logger, endpointName, deliveryId, "Original delivery envelope could not be parsed.");
            return false;
        }

        if (DefaultMessageTypeNameFormatter.IsFaultEnvelope(parsedEnvelope))
        {
            LogFaultPublishValidationRejected(_logger, endpointName, deliveryId, "Fault-of-fault emission is prohibited.");
            return false;
        }

        if (!DefaultMessageTypeNameFormatter.TryDeriveAllowedFaultUrns(parsedEnvelope, out HashSet<string> allowedFaultUrns))
        {
            LogFaultPublishValidationRejected(_logger, endpointName, deliveryId, "Original envelope contains invalid message type URNs for fault derivation.");
            return false;
        }

        long aggregateBytes = 0;
        var resolved = new IReadOnlyList<string>[faultPublishes.Count];

        for (int i = 0; i < faultPublishes.Count; i++)
        {
            if (!TryValidateFaultPublishItem(
                    endpointName,
                    deliveryId,
                    faultPublishes[i],
                    allowedFaultUrns,
                    ref aggregateBytes,
                    out IReadOnlyList<string>? effectiveTypes))
            {
                return false;
            }

            resolved[i] = effectiveTypes!;
        }

        resolvedFaultTypes = resolved;
        return true;
    }

    private bool TryValidateFaultPublishItem(
        string endpointName,
        string deliveryId,
        DownstreamPublishItem item,
        HashSet<string> allowedFaultUrns,
        ref long aggregateBytes,
        out IReadOnlyList<string>? effectiveTypes)
    {
        effectiveTypes = null;
        int itemLength = item.EnvelopeJsonUtf8.Length;
        if (itemLength == 0 || itemLength > _options.MaxMessageSizeBytes)
        {
            LogFaultPublishValidationRejected(_logger, endpointName, deliveryId, $"Fault publish item size ({itemLength} bytes) exceeds allowed limit ({_options.MaxMessageSizeBytes} bytes).");
            return false;
        }

        aggregateBytes += itemLength;
        if (aggregateBytes > _options.MaxBatchPayloadBytes)
        {
            LogFaultPublishValidationRejected(_logger, endpointName, deliveryId, $"Aggregate fault publish size ({aggregateBytes} bytes) exceeds MaxBatchPayloadBytes ({_options.MaxBatchPayloadBytes} bytes).");
            return false;
        }

        MessageEnvelope faultEnvelope;
        try
        {
            faultEnvelope = _serializer.DeserializeEnvelope(item.EnvelopeJsonUtf8);
        }
        catch (Exception ex) when (ex is MessageSerializationException or MessageTooLargeException)
        {
            LogFaultPublishValidationRejected(_logger, endpointName, deliveryId, "Fault publish item failed MessageEnvelope deserialization.");
            return false;
        }

        if (!faultEnvelope.Headers.TryGetValue(ServiceBrokerHeaders.MessageKind, out string? kind)
            || !string.Equals(kind, ServiceBrokerHeaders.MessageKinds.Fault, StringComparison.OrdinalIgnoreCase))
        {
            LogFaultPublishValidationRejected(_logger, endpointName, deliveryId, "Fault publish envelope is missing sb-message-kind='fault' header.");
            return false;
        }

        if (!DefaultMessageTypeNameFormatter.IsFaultUrn(faultEnvelope.MessageType))
        {
            LogFaultPublishValidationRejected(_logger, endpointName, deliveryId, $"Fault publish primary MessageType '{faultEnvelope.MessageType}' is not a fault URN.");
            return false;
        }

        List<string> mergedTypes = MergeDistinctMessageTypes(item.MessageTypes, faultEnvelope);
        if (mergedTypes.Count == 0)
        {
            LogFaultPublishValidationRejected(_logger, endpointName, deliveryId, "Fault publish item contains no effective message type URNs.");
            return false;
        }

        for (int j = 0; j < mergedTypes.Count; j++)
        {
            if (!allowedFaultUrns.Contains(mergedTypes[j]))
            {
                LogFaultPublishValidationRejected(
                    _logger,
                    endpointName,
                    deliveryId,
                    $"Fault publish URN '{mergedTypes[j]}' is not derived from the original delivery's message types.");
                return false;
            }
        }

        effectiveTypes = mergedTypes;
        return true;
    }

    private static List<string> MergeDistinctMessageTypes(IReadOnlyList<string> protoMessageTypes, MessageEnvelope faultEnvelope)
    {
        var merged = new List<string>(protoMessageTypes.Count + faultEnvelope.MessageTypes.Count + 1);
        for (int i = 0; i < protoMessageTypes.Count; i++)
        {
            AddDistinctUrn(merged, protoMessageTypes[i]);
        }

        for (int i = 0; i < faultEnvelope.MessageTypes.Count; i++)
        {
            AddDistinctUrn(merged, faultEnvelope.MessageTypes[i]);
        }

        AddDistinctUrn(merged, faultEnvelope.MessageType);
        return merged;
    }

    private static void AddDistinctUrn(List<string> target, string? urn)
    {
        if (!string.IsNullOrWhiteSpace(urn) && !target.Contains(urn, StringComparer.Ordinal))
        {
            target.Add(urn);
        }
    }

    private IReadOnlyList<string>[] AuthorizeDownstreamAckOperations(BrokerPrincipal principal, DeliveryAckPayload ack)
    {
        for (int i = 0; i < ack.DownstreamSends.Count; i++)
        {
            DownstreamSendItem downstreamSend = ack.DownstreamSends[i];
            _authorizer.Authorize(principal, BrokerAclOperation.Send, downstreamSend.EndpointName);
        }

        IReadOnlyList<string>[] resolvedPublishTypes = ack.DownstreamPublishes.Count == 0
            ? []
            : new IReadOnlyList<string>[ack.DownstreamPublishes.Count];

        for (int i = 0; i < ack.DownstreamPublishes.Count; i++)
        {
            DownstreamPublishItem downstreamPublish = ack.DownstreamPublishes[i];
            IReadOnlyList<string> effectiveTypes = ResolveEffectiveMessageTypes(
                downstreamPublish.MessageTypes,
                downstreamPublish.EnvelopeJsonUtf8);
            _authorizer.AuthorizeAllMessageTypes(principal, BrokerAclOperation.Publish, effectiveTypes);
            resolvedPublishTypes[i] = effectiveTypes;
        }

        if (ack.DownstreamSchedules is { Count: > 0 })
        {
            for (int i = 0; i < ack.DownstreamSchedules.Count; i++)
            {
                DownstreamScheduleItem downstreamSchedule = ack.DownstreamSchedules[i];
                if (downstreamSchedule.OperationKind == ScheduledMessageOperationKind.Send)
                {
                    _authorizer.Authorize(principal, BrokerAclOperation.ScheduleSend, downstreamSchedule.EndpointName);
                }
                else
                {
                    IReadOnlyList<string> effectiveTypes = ResolveEffectiveMessageTypes(
                        downstreamSchedule.MessageTypes,
                        downstreamSchedule.EnvelopeJsonUtf8);
                    _authorizer.AuthorizeAllMessageTypes(principal, BrokerAclOperation.SchedulePublish, effectiveTypes);
                }
            }
        }

        return resolvedPublishTypes;
    }

    private IReadOnlyList<string> ResolveEffectiveMessageTypes(
        IReadOnlyList<string> messageTypes,
        ReadOnlyMemory<byte> envelopeJsonUtf8)
    {
        if (messageTypes.Count > 0)
        {
            return messageTypes;
        }

        MessageEnvelope? envelope = EndpointReceiveWorker.TryPeekEnvelope(_serializer, envelopeJsonUtf8);
        return envelope?.MessageTypes ?? [];
    }

    private SettlementOutcome ProcessExpiredOrAbandoned(
        EndpointTopologyModel endpoint,
        ReceivedBrokerMessage message,
        string deliveryId,
        SettlementKind settlementKind,
        CreditWindow creditWindow,
        bool suppressPoisonRecording)
    {
        creditWindow.TryReclaimOne();

        if (settlementKind == SettlementKind.LeaseExpired)
        {
            _pipelineState.IncrementLeaseExpiration();
            ServiceBrokerMetrics.RecordLeaseExpired(endpoint.MetricEndpointName);
            int leaseTimeoutSeconds = (int)_options.DeliveryLeaseTimeout.TotalSeconds;
            if (!suppressPoisonRecording)
            {
                _poisonGuard.RecordFailure(
                    message.ConversationHandle,
                    message.MessageSequenceNumber,
                    isDeadlock: false,
                    $"Delivery lease expired after {leaseTimeoutSeconds}s without client settlement.");
            }

            LogDeliveryLeaseExpired(_logger, endpoint.EndpointName, deliveryId, leaseTimeoutSeconds);
        }
        else if (!suppressPoisonRecording)
        {
            _poisonGuard.RecordFailure(
                message.ConversationHandle,
                message.MessageSequenceNumber,
                isDeadlock: false,
                "Client disconnected or aborted stream before settling delivery.");
        }

        return new SettlementOutcome(CommitMessage: false, RollbackOuterTransaction: true);
    }

    private async Task<bool> TryRollbackToSavepointOrRecordFailureAsync(
        IBrokerTransactionContext transaction,
        ReceivedBrokerMessage message,
        string savepointName,
        string failureReason,
        CancellationToken cancellationToken)
    {
        if (await transaction.TryRollbackToSavepointAsync(savepointName, cancellationToken).ConfigureAwait(false))
        {
            return true;
        }

        _poisonGuard.RecordFailure(message.ConversationHandle, message.MessageSequenceNumber, isDeadlock: false, failureReason);
        return false;
    }

    private async Task SendAndEndConversationIgnoringDialogErrorsAsync(
        IBrokerTransactionContext transaction,
        Guid conversationHandle,
        ReadOnlyMemory<byte> payloadBytes,
        ISet<Guid> endedHandles,
        CancellationToken cancellationToken)
    {
        try
        {
            await _transport.SendAsync(
                transaction,
                conversationHandle,
                _topologyStateProvider.CurrentModel.EnvelopeMessageTypeUri,
                payloadBytes,
                cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))
        {
            // Caller timed out or cancelled and already closed its side (DI); still close responder side cleanly below.
        }

        await _transport
            .TryEndConversationIgnoringDialogErrorsAsync(transaction, conversationHandle, cancellationToken)
            .ConfigureAwait(false);

        endedHandles.Add(conversationHandle);
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.DeliveryLeaseExpired,
        EventName = "DeliveryLeaseExpired",
        Level = LogLevel.Warning,
        Message = "Delivery '{DeliveryId}' on endpoint '{EndpointName}' exceeded its delivery lease ({LeaseTimeoutSeconds}s); rolling back SQL transaction for redelivery.")]
    private static partial void LogDeliveryLeaseExpired(ILogger logger, string endpointName, string deliveryId, int leaseTimeoutSeconds);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.PoisonMessageQuarantined,
        EventName = "PoisonMessageQuarantined",
        Level = LogLevel.Critical,
        Message = "PoisonMessageGuard quarantined message (Handle={ConversationHandle}, Seq={MessageSequenceNumber}) on endpoint '{EndpointName}' {QuarantineOutcome} after {RollbackCount} consecutive rollbacks.")]
    private static partial void LogPoisonMessageQuarantined(
        ILogger logger,
        string endpointName,
        Guid conversationHandle,
        long messageSequenceNumber,
        int rollbackCount,
        string quarantineOutcome);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.FaultEventPublished,
        EventName = "FaultEventPublished",
        Level = LogLevel.Information,
        Message = "Published {FaultCount} Fault<T> event(s) atomically with dead-letter settlement for delivery '{DeliveryId}' on endpoint '{EndpointName}'.")]
    private static partial void LogFaultEventPublished(ILogger logger, string endpointName, string deliveryId, int faultCount);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.FaultPublishValidationRejected,
        EventName = "FaultPublishValidationRejected",
        Level = LogLevel.Warning,
        Message = "Rejected DeliveryNack.fault_publishes for delivery '{DeliveryId}' on endpoint '{EndpointName}': {Reason}")]
    private static partial void LogFaultPublishValidationRejected(ILogger logger, string endpointName, string deliveryId, string reason);
}
