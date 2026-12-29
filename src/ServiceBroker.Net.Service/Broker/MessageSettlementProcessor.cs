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
        var plan = new BatchSettlementPlan();
        PreparePoisonQuarantine(endpoint, message, parsedEnvelope, rollbackCount, poisonReason, redeliveryAttempt, plan);
        await ExecuteBatchPlanAsync(transaction, plan, new HashSet<Guid>(), cancellationToken).ConfigureAwait(false);
    }

    public void PreparePoisonQuarantine(
        EndpointTopologyModel endpoint,
        ReceivedBrokerMessage message,
        MessageEnvelope? parsedEnvelope,
        int rollbackCount,
        string? poisonReason,
        int redeliveryAttempt,
        BatchSettlementPlan plan)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(plan);

        var poisonFault = new FaultMetadata(
            ExceptionType: typeof(InvalidOperationException).FullName!,
            Message: poisonReason ?? $"Message quarantined after {rollbackCount} consecutive outer rollbacks/client aborts.",
            StackTrace: null,
            RetryAttempts: rollbackCount,
            RedeliveryAttempts: redeliveryAttempt,
            HostName: Environment.MachineName);

        plan.OutgoingOperations.Add(new BatchSettlementPlan.PlannedOutgoingOperation(
            Kind: BatchSettlementPlan.PlannedOutgoingKind.PoisonQuarantine,
            TargetServiceUri: null,
            MessageTypes: null,
            PartitionKey: null,
            PayloadBytes: ReadOnlyMemory<byte>.Empty,
            ParsedEnvelope: parsedEnvelope,
            OwnerMessage: message,
            DeadLetterEndpoint: endpoint,
            ReceivedMessage: message,
            DeadLetterReason: DeadLetterReason.PoisonMessageQuarantined,
            Fault: poisonFault,
            PoisonRollbackCount: rollbackCount));

        plan.AddPostCommitCallback(
            () =>
            {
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
            },
            message);
    }

    public async Task<SettlementOutcome> ProcessSettlementAsync(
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
        var plan = new BatchSettlementPlan();
        SettlementOutcome outcome = await PrepareSettlementAsync(
            endpoint,
            transaction,
            message,
            parsedEnvelope,
            redeliveryAttempt,
            savepointName,
            deliveryId,
            expectsResponse,
            settlement,
            creditWindow,
            plan,
            cancellationToken,
            principal,
            suppressPoisonRecording).ConfigureAwait(false);

        if (outcome.CommitMessage && !outcome.RollbackOuterTransaction)
        {
            await ExecuteBatchPlanAsync(transaction, plan, endedHandles, cancellationToken).ConfigureAwait(false);
        }

        return outcome;
    }

    public Task<SettlementOutcome> PrepareSettlementAsync(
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
        BatchSettlementPlan plan,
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
        ArgumentNullException.ThrowIfNull(plan);

        BrokerPrincipal effectivePrincipal = principal ?? BrokerPrincipal.Anonymous;

        return settlement.Kind switch
        {
            SettlementKind.Ack when settlement.Ack is not null =>
                Task.FromResult(PrepareAck(message, settlement.Ack, effectivePrincipal, plan)),
            SettlementKind.Nack when settlement.Nack is not null =>
                PrepareNackAsync(
                    endpoint,
                    transaction,
                    message,
                    parsedEnvelope,
                    redeliveryAttempt,
                    savepointName,
                    expectsResponse,
                    settlement.Nack,
                    effectivePrincipal,
                    plan,
                    cancellationToken),
            _ => Task.FromResult(ProcessExpiredOrAbandoned(endpoint, message, deliveryId, settlement.Kind, creditWindow, suppressPoisonRecording)),
        };
    }

    public async Task ExecuteBatchPlanAsync(
        IBrokerTransactionContext transaction,
        BatchSettlementPlan plan,
        ISet<Guid> endedHandles,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(plan);
        ArgumentNullException.ThrowIfNull(endedHandles);

        // Phase 1: Non-pooled SQL operations (no shared dialog-pool locks).
        for (int i = 0; i < plan.DeferredSchedules.Count; i++)
        {
            BatchSettlementPlan.DeferredScheduleOperation schedule = plan.DeferredSchedules[i];
            plan.FailingOwnerMessage = schedule.OwnerMessage;
            await _scheduledMessageService
                .ScheduleOnTransactionAsync(transaction, schedule.Command, cancellationToken)
                .ConfigureAwait(false);
        }

        for (int i = 0; i < plan.DelayedRedeliveries.Count; i++)
        {
            BatchSettlementPlan.DelayedRedeliveryOperation retry = plan.DelayedRedeliveries[i];
            plan.FailingOwnerMessage = retry.OwnerMessage;
            await _delayedRetryScheduler
                .ScheduleAsync(
                    _topologyStateProvider.CurrentModel,
                    retry.Endpoint,
                    transaction,
                    retry.ParsedEnvelope,
                    retry.DelaySeconds,
                    retry.RetryAttempts,
                    cancellationToken)
                .ConfigureAwait(false);
        }

        for (int i = 0; i < plan.ConversationReplies.Count; i++)
        {
            BatchSettlementPlan.ConversationReplyOperation reply = plan.ConversationReplies[i];
            plan.FailingOwnerMessage = reply.OwnerMessage;
            await SendAndEndConversationIgnoringDialogErrorsAsync(
                transaction,
                reply.ConversationHandle,
                reply.PayloadBytes,
                endedHandles,
                cancellationToken).ConfigureAwait(false);
        }

        // Phase 2: Pooled-dialog SQL operations in canonical order preserving native multicast SENDs.
        if (plan.OutgoingOperations.Count > 0)
        {
            if (plan.IsSingleDirectPublishOnly)
            {
                BatchSettlementPlan.PlannedOutgoingOperation publish = plan.OutgoingOperations[0];
                plan.FailingOwnerMessage = publish.OwnerMessage;
                await _dispatcher
                    .PublishOnTransactionAsync(
                        transaction,
                        publish.MessageTypes ?? [],
                        publish.PayloadBytes,
                        publish.PartitionKey,
                        publish.ParsedEnvelope,
                        cancellationToken)
                    .ConfigureAwait(false);
            }
            else if (_dispatcher is ICanonicalTransactionDispatcher canonical)
            {
                var builder = new CanonicalSendBatchBuilder();
                for (int i = 0; i < plan.OutgoingOperations.Count; i++)
                {
                    BatchSettlementPlan.PlannedOutgoingOperation op = plan.OutgoingOperations[i];
                    plan.FailingOwnerMessage = op.OwnerMessage;
                    switch (op.Kind)
                    {
                        case BatchSettlementPlan.PlannedOutgoingKind.Send:
                            canonical.PlanSend(builder, op.TargetServiceUri!, op.PayloadBytes, op.PartitionKey, op.OwnerMessage);
                            break;

                        case BatchSettlementPlan.PlannedOutgoingKind.Publish:
                            await canonical
                                .PlanPublishOnTransactionAsync(
                                    builder,
                                    transaction,
                                    op.MessageTypes ?? [],
                                    op.PayloadBytes,
                                    op.PartitionKey,
                                    op.ParsedEnvelope,
                                    op.OwnerMessage,
                                    cancellationToken)
                                .ConfigureAwait(false);
                            break;

                        case BatchSettlementPlan.PlannedOutgoingKind.DeadLetter:
                        case BatchSettlementPlan.PlannedOutgoingKind.PoisonQuarantine:
                            CanonicalDialogSend? dlqSend = _deadLetterRouter.PrepareDeadLetterSend(
                                _topologyStateProvider.CurrentModel,
                                op.DeadLetterEndpoint!,
                                op.ReceivedMessage!,
                                op.ParsedEnvelope,
                                op.DeadLetterReason,
                                op.Fault!);
                            if (dlqSend is { } preparedDlq)
                            {
                                builder.AddSend(
                                    preparedDlq.TargetServiceUri,
                                    preparedDlq.SlotIndex,
                                    preparedDlq.MessageTypeUri,
                                    preparedDlq.PayloadBytes,
                                    preparedDlq.ContractUri,
                                    preparedDlq.OnSent,
                                    op.OwnerMessage,
                                    preparedDlq.SkipIfEndpointNotFound,
                                    preparedDlq.OnSkippedMissingEndpoint,
                                    preparedDlq.FallbackTargetServiceUri,
                                    preparedDlq.OnFallbackUsed);
                            }

                            break;
                    }
                }

                CanonicalExecutionStep[] steps = builder.BuildExecutionPlan();
                await canonical
                    .ExecuteCanonicalPlanAsync(
                        transaction,
                        steps,
                        owner => plan.FailingOwnerMessage = owner,
                        cancellationToken)
                    .ConfigureAwait(false);
                builder.InvokePostCommitCallbacks();
            }
            else
            {
                await ExecuteOutgoingOperationsFallbackAsync(transaction, plan, plan.OutgoingOperations, cancellationToken)
                    .ConfigureAwait(false);
            }
        }

        // Clear owner attribution before outer CommitAsync so commit-time errors are not blamed on the last message.
        plan.FailingOwnerMessage = null;
        plan.InvokePostCommitCallbacks();
    }

    internal static DeadLetterReason ResolveDeadLetterReason(int rawReason, bool hasParsedEnvelope)
    {
        if (rawReason > 0 && Enum.IsDefined(typeof(DeadLetterReason), rawReason))
        {
            return (DeadLetterReason)rawReason;
        }

        return hasParsedEnvelope ? DeadLetterReason.NonRetryableException : DeadLetterReason.DeserializationFailed;
    }

    private SettlementOutcome PrepareAck(
        ReceivedBrokerMessage message,
        DeliveryAckPayload ack,
        BrokerPrincipal principal,
        BatchSettlementPlan plan)
    {
        // Authorize ALL downstream operations BEFORE executing any SQL send, publish, or schedule
        // so a denied item never produces partial side effects.
        IReadOnlyList<string>[] resolvedPublishTypes = AuthorizeDownstreamAckOperations(principal, ack);

        for (int i = 0; i < ack.DownstreamSends.Count; i++)
        {
            DownstreamSendItem downstream = ack.DownstreamSends[i];
            string targetServiceUri = _topologyStateProvider.ResolveTargetServiceUri(downstream.EndpointName);
            string? partitionKey = string.IsNullOrEmpty(downstream.PartitionKey)
                ? null
                : downstream.PartitionKey;
            plan.OutgoingOperations.Add(new BatchSettlementPlan.PlannedOutgoingOperation(
                Kind: BatchSettlementPlan.PlannedOutgoingKind.Send,
                TargetServiceUri: targetServiceUri,
                MessageTypes: null,
                PartitionKey: partitionKey,
                PayloadBytes: downstream.EnvelopeJsonUtf8,
                ParsedEnvelope: null,
                OwnerMessage: message));
        }

        for (int i = 0; i < ack.DownstreamPublishes.Count; i++)
        {
            DownstreamPublishItem downstreamPublish = ack.DownstreamPublishes[i];
            string? partitionKey = string.IsNullOrEmpty(downstreamPublish.PartitionKey)
                ? null
                : downstreamPublish.PartitionKey;
            plan.OutgoingOperations.Add(new BatchSettlementPlan.PlannedOutgoingOperation(
                Kind: BatchSettlementPlan.PlannedOutgoingKind.Publish,
                TargetServiceUri: null,
                MessageTypes: resolvedPublishTypes[i],
                PartitionKey: partitionKey,
                PayloadBytes: downstreamPublish.EnvelopeJsonUtf8,
                ParsedEnvelope: downstreamPublish.Envelope,
                OwnerMessage: message));
        }

        if (ack.DownstreamSchedules is { Count: > 0 })
        {
            DateTimeOffset nowUtc = _timeProvider.GetUtcNow().ToUniversalTime();
            bool canPlanImmediate = _dispatcher is ICanonicalTransactionDispatcher;

            for (int i = 0; i < ack.DownstreamSchedules.Count; i++)
            {
                DownstreamScheduleItem downstreamSchedule = ack.DownstreamSchedules[i];
                var command = new ScheduleMessageCommand(
                    TokenId: downstreamSchedule.TokenId,
                    OperationKind: downstreamSchedule.OperationKind,
                    EndpointName: downstreamSchedule.EndpointName,
                    PartitionKey: downstreamSchedule.PartitionKey,
                    MessageTypes: downstreamSchedule.MessageTypes,
                    EnvelopeJsonUtf8: downstreamSchedule.EnvelopeJsonUtf8,
                    ScheduledEnqueueTimeUtc: downstreamSchedule.ScheduledEnqueueTimeUtc,
                    ParsedEnvelope: downstreamSchedule.Envelope);

                if (!canPlanImmediate)
                {
                    plan.DeferredSchedules.Add(new BatchSettlementPlan.DeferredScheduleOperation(command, message));
                    continue;
                }

                if (command.EnvelopeJsonUtf8.IsEmpty)
                {
                    throw new ServiceBrokerConfigurationException("Scheduled message envelope payload cannot be empty.");
                }

                if (command.EnvelopeJsonUtf8.Length > _options.MaxMessageSizeBytes)
                {
                    plan.DeferredSchedules.Add(new BatchSettlementPlan.DeferredScheduleOperation(command, message));
                    continue;
                }

                MessageEnvelope envelope = command.ParsedEnvelope ?? _serializer.DeserializeEnvelope(command.EnvelopeJsonUtf8);
                (string? validatedEndpoint, IReadOnlyList<string> resolvedMessageTypes, _) =
                    ScheduledMessageService.ValidateTarget(command, envelope);

                double totalSeconds = Math.Ceiling((command.ScheduledEnqueueTimeUtc.ToUniversalTime() - nowUtc).TotalSeconds);
                if (totalSeconds > int.MaxValue)
                {
                    throw new ServiceBrokerConfigurationException(
                        $"Scheduled delay exceeds the maximum supported SQL Server conversation timer timeout of {int.MaxValue} seconds.");
                }

                if (totalSeconds > 0)
                {
                    plan.DeferredSchedules.Add(new BatchSettlementPlan.DeferredScheduleOperation(command, message));
                    continue;
                }

                string? partitionKey = string.IsNullOrWhiteSpace(command.PartitionKey) ? null : command.PartitionKey;
                if (command.OperationKind == ScheduledMessageOperationKind.Send)
                {
                    string targetServiceUri = _topologyStateProvider.ResolveTargetServiceUri(validatedEndpoint!);
                    plan.OutgoingOperations.Add(new BatchSettlementPlan.PlannedOutgoingOperation(
                        Kind: BatchSettlementPlan.PlannedOutgoingKind.Send,
                        TargetServiceUri: targetServiceUri,
                        MessageTypes: null,
                        PartitionKey: partitionKey,
                        PayloadBytes: command.EnvelopeJsonUtf8,
                        ParsedEnvelope: envelope,
                        OwnerMessage: message));
                }
                else
                {
                    plan.OutgoingOperations.Add(new BatchSettlementPlan.PlannedOutgoingOperation(
                        Kind: BatchSettlementPlan.PlannedOutgoingKind.Publish,
                        TargetServiceUri: null,
                        MessageTypes: resolvedMessageTypes,
                        PartitionKey: partitionKey,
                        PayloadBytes: command.EnvelopeJsonUtf8,
                        ParsedEnvelope: envelope,
                        OwnerMessage: message));
                }
            }
        }

        // Atomic Request/Response reply + graceful END CONVERSATION (ADR-009, FR-030)
        if (ack.ResponseEnvelopeJsonUtf8.Length > 0)
        {
            plan.ConversationReplies.Add(new BatchSettlementPlan.ConversationReplyOperation(
                message.ConversationHandle,
                ack.ResponseEnvelopeJsonUtf8,
                message));
        }

        return new SettlementOutcome(CommitMessage: true, RollbackOuterTransaction: false);
    }

    private Task<SettlementOutcome> PrepareNackAsync(
        EndpointTopologyModel endpoint,
        IBrokerTransactionContext transaction,
        ReceivedBrokerMessage message,
        MessageEnvelope? parsedEnvelope,
        int redeliveryAttempt,
        string savepointName,
        bool expectsResponse,
        DeliveryNackPayload nack,
        BrokerPrincipal principal,
        BatchSettlementPlan plan,
        CancellationToken cancellationToken) => nack.Action switch
        {
            DeliveryNackAction.Discard =>
                Task.FromResult(new SettlementOutcome(CommitMessage: true, RollbackOuterTransaction: false)),
            DeliveryNackAction.RequestFault when expectsResponse =>
                PrepareRequestFaultAsync(endpoint, transaction, message, parsedEnvelope, savepointName, nack, plan, cancellationToken),
            DeliveryNackAction.DelayedRedelivery when parsedEnvelope is not null =>
                PrepareDelayedRedeliveryAsync(endpoint, transaction, message, parsedEnvelope, savepointName, nack, plan, cancellationToken),
            _ =>
                PrepareDeadLetterAsync(endpoint, transaction, message, parsedEnvelope, redeliveryAttempt, savepointName, nack, principal, plan, cancellationToken),
        };

    private async Task<SettlementOutcome> PrepareRequestFaultAsync(
        EndpointTopologyModel endpoint,
        IBrokerTransactionContext transaction,
        ReceivedBrokerMessage message,
        MessageEnvelope? parsedEnvelope,
        string savepointName,
        DeliveryNackPayload nack,
        BatchSettlementPlan plan,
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

        plan.ConversationReplies.Add(new BatchSettlementPlan.ConversationReplyOperation(
            message.ConversationHandle,
            faultBytes,
            message));

        return new SettlementOutcome(CommitMessage: true, RollbackOuterTransaction: false);
    }

    private async Task<SettlementOutcome> PrepareDelayedRedeliveryAsync(
        EndpointTopologyModel endpoint,
        IBrokerTransactionContext transaction,
        ReceivedBrokerMessage message,
        MessageEnvelope parsedEnvelope,
        string savepointName,
        DeliveryNackPayload nack,
        BatchSettlementPlan plan,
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

        plan.DelayedRedeliveries.Add(new BatchSettlementPlan.DelayedRedeliveryOperation(
            endpoint,
            parsedEnvelope,
            nack.DelaySeconds,
            nack.RetryAttempts,
            message));

        return new SettlementOutcome(CommitMessage: true, RollbackOuterTransaction: false);
    }

    private async Task<SettlementOutcome> PrepareDeadLetterAsync(
        EndpointTopologyModel endpoint,
        IBrokerTransactionContext transaction,
        ReceivedBrokerMessage message,
        MessageEnvelope? parsedEnvelope,
        int redeliveryAttempt,
        string savepointName,
        DeliveryNackPayload nack,
        BrokerPrincipal principal,
        BatchSettlementPlan plan,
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

        plan.OutgoingOperations.Add(new BatchSettlementPlan.PlannedOutgoingOperation(
            Kind: BatchSettlementPlan.PlannedOutgoingKind.DeadLetter,
            TargetServiceUri: null,
            MessageTypes: null,
            PartitionKey: null,
            PayloadBytes: ReadOnlyMemory<byte>.Empty,
            ParsedEnvelope: parsedEnvelope,
            OwnerMessage: message,
            DeadLetterEndpoint: endpoint,
            ReceivedMessage: message,
            DeadLetterReason: dlqReason,
            Fault: fault));

        if (faultPublishes is { Count: > 0 } && resolvedFaultTypes is not null)
        {
            int faultCount = faultPublishes.Count;
            for (int i = 0; i < faultCount; i++)
            {
                DownstreamPublishItem faultPublish = faultPublishes[i];
                string? partitionKey = string.IsNullOrEmpty(faultPublish.PartitionKey)
                    ? null
                    : faultPublish.PartitionKey;
                plan.OutgoingOperations.Add(new BatchSettlementPlan.PlannedOutgoingOperation(
                    Kind: BatchSettlementPlan.PlannedOutgoingKind.Publish,
                    TargetServiceUri: null,
                    MessageTypes: resolvedFaultTypes[i],
                    PartitionKey: partitionKey,
                    PayloadBytes: faultPublish.EnvelopeJsonUtf8,
                    ParsedEnvelope: faultPublish.Envelope,
                    OwnerMessage: message));
            }

            plan.AddPostCommitCallback(
                () =>
                {
                    ServiceBrokerMetrics.RecordFaultPublished(
                        endpoint.MetricEndpointName,
                        ServiceBrokerDiagnostics.Components.Service,
                        faultCount);
                    LogFaultEventPublished(_logger, endpoint.EndpointName, nack.DeliveryId, faultCount);
                },
                message);
        }

        return new SettlementOutcome(CommitMessage: true, RollbackOuterTransaction: false);
    }

    private async Task ExecuteOutgoingOperationsFallbackAsync(
        IBrokerTransactionContext transaction,
        BatchSettlementPlan plan,
        List<BatchSettlementPlan.PlannedOutgoingOperation> operations,
        CancellationToken cancellationToken)
    {
        var sends = new List<(BatchSettlementPlan.PlannedOutgoingOperation Op, int OriginalIndex)>();
        var nonSends = new List<BatchSettlementPlan.PlannedOutgoingOperation>();

        for (int i = 0; i < operations.Count; i++)
        {
            BatchSettlementPlan.PlannedOutgoingOperation op = operations[i];
            if (op.Kind == BatchSettlementPlan.PlannedOutgoingKind.Send)
            {
                sends.Add((op, i));
            }
            else
            {
                nonSends.Add(op);
            }
        }

        sends.Sort(static (left, right) =>
        {
            int targetComparison = StringComparer.OrdinalIgnoreCase.Compare(left.Op.TargetServiceUri, right.Op.TargetServiceUri);
            return targetComparison != 0
                ? targetComparison
                : left.OriginalIndex.CompareTo(right.OriginalIndex);
        });

        for (int i = 0; i < sends.Count; i++)
        {
            BatchSettlementPlan.PlannedOutgoingOperation op = sends[i].Op;
            plan.FailingOwnerMessage = op.OwnerMessage;
            await _dispatcher
                .SendOnTransactionAsync(transaction, op.TargetServiceUri!, op.PayloadBytes, op.PartitionKey, cancellationToken)
                .ConfigureAwait(false);
        }

        for (int i = 0; i < nonSends.Count; i++)
        {
            BatchSettlementPlan.PlannedOutgoingOperation op = nonSends[i];
            plan.FailingOwnerMessage = op.OwnerMessage;
            if (op.Kind == BatchSettlementPlan.PlannedOutgoingKind.Publish)
            {
                await _dispatcher
                    .PublishOnTransactionAsync(transaction, op.MessageTypes ?? [], op.PayloadBytes, op.PartitionKey, op.ParsedEnvelope, cancellationToken)
                    .ConfigureAwait(false);
            }
            else
            {
                await _deadLetterRouter
                    .SendToDeadLetterAsync(
                        _topologyStateProvider.CurrentModel,
                        op.DeadLetterEndpoint!,
                        transaction,
                        op.ReceivedMessage!,
                        op.ParsedEnvelope,
                        op.DeadLetterReason,
                        op.Fault!,
                        cancellationToken)
                    .ConfigureAwait(false);
            }
        }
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

        if (item.Envelope is not { } faultEnvelope)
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
                downstreamPublish.Envelope);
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
                        downstreamSchedule.Envelope);
                    _authorizer.AuthorizeAllMessageTypes(principal, BrokerAclOperation.SchedulePublish, effectiveTypes);
                }
            }
        }

        return resolvedPublishTypes;
    }

    private static IReadOnlyList<string> ResolveEffectiveMessageTypes(IReadOnlyList<string> messageTypes, MessageEnvelope? envelope) =>
        messageTypes.Count > 0 ? messageTypes : envelope?.MessageTypes ?? [];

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
