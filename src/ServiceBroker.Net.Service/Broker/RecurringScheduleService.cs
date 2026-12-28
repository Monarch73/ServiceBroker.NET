using System.Text.Json;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Native SQL Server <c>BEGIN CONVERSATION TIMER</c> implementation of <see cref="IRecurringScheduleService"/>.
/// Uses self-dialogs on <c>[sb].[q_scheduler]</c> targeting <c>'CURRENT DATABASE'</c>, same-dialog re-arm on timer wakeup,
/// two-transaction async cleanup for superseded/paused/deleted dialogs (eliminating AB-BA deadlocks),
/// strict <c>Grpc</c> vs <c>Manual</c> origin immutability, zero polling, and zero <c>WITH CLEANUP</c>.
/// </summary>
public sealed partial class RecurringScheduleService : IRecurringScheduleService
{
    private const string CurrentDatabaseBrokerInstance = "CURRENT DATABASE";
    private static readonly TimeSpan DialogCloseTimeout = TimeSpan.FromSeconds(5);

    private readonly ITopologyStateProvider _topologyStateProvider;
    private readonly IBrokerMessageDispatcher _dispatcher;
    private readonly IRecurringScheduleStore _store;
    private readonly IBrokerTransactionFactory _transactionFactory;
    private readonly IServiceBrokerTransport _transport;
    private readonly IMessageSerializer _serializer;
    private readonly SqlServerTransportOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<RecurringScheduleService>? _logger;

    /// <summary>
    /// Initializes a new instance of the <see cref="RecurringScheduleService"/> class.
    /// </summary>
    public RecurringScheduleService(
        ITopologyStateProvider topologyStateProvider,
        IBrokerMessageDispatcher dispatcher,
        IRecurringScheduleStore store,
        IBrokerTransactionFactory transactionFactory,
        IServiceBrokerTransport transport,
        IMessageSerializer serializer,
        IOptions<SqlServerTransportOptions> options,
        ILogger<RecurringScheduleService>? logger = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(topologyStateProvider);
        ArgumentNullException.ThrowIfNull(dispatcher);
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(transactionFactory);
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentNullException.ThrowIfNull(options);

        _topologyStateProvider = topologyStateProvider;
        _dispatcher = dispatcher;
        _store = store;
        _transactionFactory = transactionFactory;
        _transport = transport;
        _serializer = serializer;
        _options = options.Value;
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <inheritdoc />
    public async Task<RecurringScheduleUpsertOutcome> UpsertAsync(
        UpsertRecurringScheduleCommand command,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(command);
        ValidatedScheduleDefinition validated = ValidateUpsertCommand(command);

        await _topologyStateProvider.InitializeAsync(cancellationToken).ConfigureAwait(false);
        ITopologyModel model = _topologyStateProvider.CurrentModel;

        (RecurringScheduleUpsertOutcome outcome, Guid? oldHandle) =
            await _transactionFactory.ExecuteAutonomousAsync<(RecurringScheduleUpsertOutcome, Guid?)>(
                async (transaction, ct) =>
                {
                    DateTimeOffset nowUtc = _timeProvider.GetUtcNow().ToUniversalTime();
                    RecurringScheduleLockedRow? existing = await _store
                        .GetForUpsertLockedAsync(transaction, model.SchemaName, validated.ScheduleKey, ct)
                        .ConfigureAwait(false);

                    if (existing is not null
                        && existing.Origin == RecurringScheduleOrigin.Manual
                        && command.Origin == RecurringScheduleOrigin.Grpc)
                    {
                        throw new RecurringScheduleOriginConflictException(
                            validated.ScheduleKey,
                            existing.Origin,
                            command.Origin);
                    }

                    bool preservePaused = existing?.IsPaused ?? false;
                    Guid? newHandle = null;
                    DateTimeOffset? nextFireUtc = null;

                    if (!preservePaused)
                    {
                        nextFireUtc = validated.Cron.GetNextOccurrence(nowUtc, validated.TimeZone);
                        if (nextFireUtc is { } dueUtc)
                        {
                            newHandle = await BeginAndArmTimerDialogAsync(transaction, model, dueUtc, nowUtc, ct)
                                .ConfigureAwait(false);
                        }
                    }

                    var writeModel = new RecurringScheduleWriteModel(
                        validated.ScheduleKey,
                        newHandle,
                        command.Origin,
                        validated.Cron.RawExpression,
                        validated.TimeZoneId,
                        command.MisfirePolicy,
                        command.OperationKind,
                        validated.EndpointName,
                        validated.PartitionKey,
                        command.OperationKind == ScheduledMessageOperationKind.Publish ? validated.MessageTypes : null,
                        command.EnvelopeJsonUtf8,
                        command.TimeToLiveMs,
                        preservePaused,
                        nextFireUtc?.UtcDateTime,
                        nowUtc.UtcDateTime);

                    if (existing is null)
                    {
                        await _store.InsertAsync(transaction, model.SchemaName, writeModel, ct).ConfigureAwait(false);
                    }
                    else
                    {
                        await _store.UpdateDefinitionAsync(transaction, model.SchemaName, writeModel, ct).ConfigureAwait(false);
                    }

                    return (
                        new RecurringScheduleUpsertOutcome(validated.ScheduleKey, nextFireUtc, preservePaused),
                        existing?.ConversationHandle);
                },
                cancellationToken).ConfigureAwait(false);

        if (oldHandle is { } supersededHandle)
        {
            await TryCloseDialogBestEffortAsync(validated.ScheduleKey, supersededHandle).ConfigureAwait(false);
        }

        ServiceBrokerMetrics.RecordRecurringScheduleUpserted(ServiceBrokerDiagnostics.Components.Service);
        if (_logger is not null)
        {
            LogRecurringScheduleUpserted(
                _logger,
                validated.ScheduleKey,
                command.Origin,
                validated.MetricTarget,
                outcome.IsPaused,
                outcome.NextFireTimeUtc);
        }

        return outcome;
    }

    /// <inheritdoc />
    public async Task<RecurringScheduleRecord> CreateManualAsync(
        UpsertRecurringScheduleCommand command,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(command);
        UpsertRecurringScheduleCommand manualCommand = command with { Origin = RecurringScheduleOrigin.Manual };
        ValidatedScheduleDefinition validated = ValidateUpsertCommand(manualCommand);

        await _topologyStateProvider.InitializeAsync(cancellationToken).ConfigureAwait(false);
        ITopologyModel model = _topologyStateProvider.CurrentModel;

        RecurringScheduleRecord created = await _transactionFactory.ExecuteAutonomousAsync(
            async (transaction, ct) =>
            {
                DateTimeOffset nowUtc = _timeProvider.GetUtcNow().ToUniversalTime();
                RecurringScheduleLockedRow? existing = await _store
                    .GetForUpsertLockedAsync(transaction, model.SchemaName, validated.ScheduleKey, ct)
                    .ConfigureAwait(false);

                if (existing is not null)
                {
                    throw new RecurringScheduleAlreadyExistsException(validated.ScheduleKey, existing.Origin);
                }

                DateTimeOffset? nextFireUtc = validated.Cron.GetNextOccurrence(nowUtc, validated.TimeZone);
                Guid? newHandle = null;
                if (nextFireUtc is { } dueUtc)
                {
                    newHandle = await BeginAndArmTimerDialogAsync(transaction, model, dueUtc, nowUtc, ct)
                        .ConfigureAwait(false);
                }

                IReadOnlyList<string>? storedMessageTypes = manualCommand.OperationKind == ScheduledMessageOperationKind.Publish
                    ? validated.MessageTypes
                    : null;

                var writeModel = new RecurringScheduleWriteModel(
                    validated.ScheduleKey,
                    newHandle,
                    RecurringScheduleOrigin.Manual,
                    validated.Cron.RawExpression,
                    validated.TimeZoneId,
                    manualCommand.MisfirePolicy,
                    manualCommand.OperationKind,
                    validated.EndpointName,
                    validated.PartitionKey,
                    storedMessageTypes,
                    manualCommand.EnvelopeJsonUtf8,
                    manualCommand.TimeToLiveMs,
                    IsPaused: false,
                    nextFireUtc?.UtcDateTime,
                    nowUtc.UtcDateTime);

                await _store.InsertAsync(transaction, model.SchemaName, writeModel, ct).ConfigureAwait(false);

                return new RecurringScheduleRecord(
                    validated.ScheduleKey,
                    newHandle,
                    RecurringScheduleOrigin.Manual,
                    validated.Cron.RawExpression,
                    validated.TimeZoneId,
                    manualCommand.MisfirePolicy,
                    manualCommand.OperationKind,
                    validated.EndpointName,
                    validated.PartitionKey,
                    storedMessageTypes ?? [],
                    manualCommand.EnvelopeJsonUtf8,
                    manualCommand.TimeToLiveMs,
                    IsPaused: false,
                    nextFireUtc,
                    LastFireTimeUtc: null,
                    TotalFireCount: 0,
                    nowUtc,
                    nowUtc);
            },
            cancellationToken).ConfigureAwait(false);

        ServiceBrokerMetrics.RecordRecurringScheduleUpserted(ServiceBrokerDiagnostics.Components.Service);
        if (_logger is not null)
        {
            LogRecurringScheduleUpserted(
                _logger,
                created.ScheduleKey,
                RecurringScheduleOrigin.Manual,
                validated.MetricTarget,
                created.IsPaused,
                created.NextFireTimeUtc);
        }

        return created;
    }

    /// <inheritdoc />
    public async Task<RecurringScheduleRecord?> UpdateManualAsync(
        UpdateManualRecurringScheduleCommand command,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(command);

        string scheduleKey = RecurringScheduleKeyValidator.Validate(command.ScheduleKey);
        CronExpression cron = ParseCron(command.CronExpression);
        string timeZoneId = NormalizeTimeZoneId(command.TimeZoneId);
        TimeZoneInfo timeZone = CronExpression.ResolveTimeZone(timeZoneId);
        ValidateCommonOptions(command.MisfirePolicy, command.TimeToLiveMs);

        if (command.HasPayloadUpdate && (command.Payload is null || command.Payload.Value.ValueKind == JsonValueKind.Undefined))
        {
            throw new ServiceBrokerConfigurationException("Replacement payload cannot be null or undefined when HasPayloadUpdate is true.");
        }

        string? partitionKey = string.IsNullOrWhiteSpace(command.PartitionKey) ? null : command.PartitionKey;
        string? routingKey = command.HasRoutingKeyUpdate
            ? RoutingKeyValidator.ValidateOptionalRoutingKey(command.RoutingKey)
            : null;
        string? validatedEndpoint = command.OperationKind == ScheduledMessageOperationKind.Send
            ? SqlIdentifierValidator.ValidateEndpointName(command.EndpointName)
            : null;

        await _topologyStateProvider.InitializeAsync(cancellationToken).ConfigureAwait(false);
        ITopologyModel model = _topologyStateProvider.CurrentModel;

        (RecurringScheduleRecord? updated, Guid? oldHandle, string? metricTarget) =
            await _transactionFactory.ExecuteAutonomousAsync<(RecurringScheduleRecord?, Guid?, string?)>(
                async (transaction, ct) =>
                {
                    DateTimeOffset nowUtc = _timeProvider.GetUtcNow().ToUniversalTime();
                    RecurringScheduleLockedRow? existing = await _store
                        .GetForUpsertLockedAsync(transaction, model.SchemaName, scheduleKey, ct)
                        .ConfigureAwait(false);

                    if (existing is null)
                    {
                        return (null, null, null);
                    }

                    if (existing.Origin != RecurringScheduleOrigin.Manual)
                    {
                        throw new RecurringScheduleOriginConflictException(
                            scheduleKey,
                            existing.Origin,
                            RecurringScheduleOrigin.Manual);
                    }

                    MessageEnvelope existingTemplate = _serializer.DeserializeEnvelope(existing.EnvelopeJsonUtf8);
                    (ReadOnlyMemory<byte> updatedEnvelopeBytes, IReadOnlyList<string> resolvedMessageTypes, string targetLabel) =
                        BuildUpdatedManualEnvelope(model, command, existingTemplate, validatedEndpoint, partitionKey, routingKey);

                    bool preservePaused = existing.IsPaused;
                    Guid? newHandle = null;
                    DateTimeOffset? nextFireUtc = null;

                    if (!preservePaused)
                    {
                        nextFireUtc = cron.GetNextOccurrence(nowUtc, timeZone);
                        if (nextFireUtc is { } dueUtc)
                        {
                            newHandle = await BeginAndArmTimerDialogAsync(transaction, model, dueUtc, nowUtc, ct)
                                .ConfigureAwait(false);
                        }
                    }

                    IReadOnlyList<string>? storedMessageTypes = command.OperationKind == ScheduledMessageOperationKind.Publish
                        ? resolvedMessageTypes
                        : null;

                    var writeModel = new RecurringScheduleWriteModel(
                        scheduleKey,
                        newHandle,
                        existing.Origin,
                        cron.RawExpression,
                        timeZoneId,
                        command.MisfirePolicy,
                        command.OperationKind,
                        validatedEndpoint,
                        partitionKey,
                        storedMessageTypes,
                        updatedEnvelopeBytes,
                        command.TimeToLiveMs,
                        preservePaused,
                        nextFireUtc?.UtcDateTime,
                        nowUtc.UtcDateTime);

                    await _store.UpdateDefinitionAsync(transaction, model.SchemaName, writeModel, ct).ConfigureAwait(false);

                    var record = new RecurringScheduleRecord(
                        scheduleKey,
                        newHandle,
                        existing.Origin,
                        cron.RawExpression,
                        timeZoneId,
                        command.MisfirePolicy,
                        command.OperationKind,
                        validatedEndpoint,
                        partitionKey,
                        storedMessageTypes ?? [],
                        updatedEnvelopeBytes,
                        command.TimeToLiveMs,
                        preservePaused,
                        nextFireUtc,
                        existing.LastFireTimeUtc,
                        existing.TotalFireCount,
                        existing.CreatedAtUtc,
                        nowUtc);

                    return (record, existing.ConversationHandle, targetLabel);
                },
                cancellationToken).ConfigureAwait(false);

        if (updated is null)
        {
            return null;
        }

        if (oldHandle is { } supersededHandle)
        {
            await TryCloseDialogBestEffortAsync(scheduleKey, supersededHandle).ConfigureAwait(false);
        }

        ServiceBrokerMetrics.RecordRecurringScheduleUpserted(ServiceBrokerDiagnostics.Components.Service);
        if (_logger is not null)
        {
            LogRecurringScheduleUpserted(
                _logger,
                updated.ScheduleKey,
                updated.Origin,
                metricTarget ?? updated.ScheduleKey,
                updated.IsPaused,
                updated.NextFireTimeUtc);
        }

        return updated;
    }

    /// <inheritdoc />
    public async Task<RecurringScheduleActionOutcome> PauseAsync(
        string scheduleKey,
        CancellationToken cancellationToken = default)
    {
        string validKey = RecurringScheduleKeyValidator.Validate(scheduleKey);
        await _topologyStateProvider.InitializeAsync(cancellationToken).ConfigureAwait(false);
        ITopologyModel model = _topologyStateProvider.CurrentModel;

        (RecurringScheduleActionOutcome outcome, Guid? oldHandle) =
            await _transactionFactory.ExecuteAutonomousAsync<(RecurringScheduleActionOutcome, Guid?)>(
                async (transaction, ct) =>
                {
                    RecurringScheduleLockedRow? row = await _store
                        .TryLockByKeyAsync(transaction, model.SchemaName, validKey, ct)
                        .ConfigureAwait(false);

                    if (row is null)
                    {
                        return (new RecurringScheduleActionOutcome(validKey, Found: false, IsPaused: false, NextFireTimeUtc: null, Changed: false), null);
                    }

                    if (row.IsPaused)
                    {
                        return (new RecurringScheduleActionOutcome(validKey, Found: true, IsPaused: true, NextFireTimeUtc: null, Changed: false), null);
                    }

                    DateTimeOffset nowUtc = _timeProvider.GetUtcNow().ToUniversalTime();
                    await _store.SetPausedStateAsync(
                        transaction,
                        model.SchemaName,
                        validKey,
                        isPaused: true,
                        conversationHandle: null,
                        nextFireTimeUtc: null,
                        updatedAtUtc: nowUtc.UtcDateTime,
                        ct).ConfigureAwait(false);

                    return (
                        new RecurringScheduleActionOutcome(validKey, Found: true, IsPaused: true, NextFireTimeUtc: null, Changed: true),
                        row.ConversationHandle);
                },
                cancellationToken).ConfigureAwait(false);

        if (oldHandle is { } previousHandle)
        {
            await TryCloseDialogBestEffortAsync(validKey, previousHandle).ConfigureAwait(false);
        }

        if (outcome.Changed)
        {
            ServiceBrokerMetrics.RecordRecurringSchedulePaused(ServiceBrokerDiagnostics.Components.Service);
            if (_logger is not null)
            {
                LogRecurringSchedulePaused(_logger, validKey);
            }
        }

        return outcome;
    }

    /// <inheritdoc />
    public async Task<RecurringScheduleActionOutcome> ResumeAsync(
        string scheduleKey,
        CancellationToken cancellationToken = default)
    {
        string validKey = RecurringScheduleKeyValidator.Validate(scheduleKey);
        await _topologyStateProvider.InitializeAsync(cancellationToken).ConfigureAwait(false);
        ITopologyModel model = _topologyStateProvider.CurrentModel;

        RecurringScheduleActionOutcome outcome = await _transactionFactory.ExecuteAutonomousAsync(
            async (transaction, ct) =>
            {
                RecurringScheduleLockedRow? row = await _store
                    .TryLockByKeyAsync(transaction, model.SchemaName, validKey, ct)
                    .ConfigureAwait(false);

                if (row is null)
                {
                    return new RecurringScheduleActionOutcome(validKey, Found: false, IsPaused: false, NextFireTimeUtc: null, Changed: false);
                }

                if (!row.IsPaused)
                {
                    return new RecurringScheduleActionOutcome(validKey, Found: true, IsPaused: false, row.NextFireTimeUtc, Changed: false);
                }

                CronExpression cron = CronExpression.Parse(row.CronExpression);
                TimeZoneInfo timeZone = CronExpression.ResolveTimeZone(row.TimeZoneId);
                DateTimeOffset nowUtc = _timeProvider.GetUtcNow().ToUniversalTime();
                DateTimeOffset? nextFireUtc = cron.GetNextOccurrence(nowUtc, timeZone);

                Guid? newHandle = null;
                if (nextFireUtc is { } dueUtc)
                {
                    newHandle = await BeginAndArmTimerDialogAsync(transaction, model, dueUtc, nowUtc, ct)
                        .ConfigureAwait(false);
                }

                await _store.SetPausedStateAsync(
                    transaction,
                    model.SchemaName,
                    validKey,
                    isPaused: false,
                    newHandle,
                    nextFireUtc?.UtcDateTime,
                    nowUtc.UtcDateTime,
                    ct).ConfigureAwait(false);

                return new RecurringScheduleActionOutcome(validKey, Found: true, IsPaused: false, nextFireUtc, Changed: true);
            },
            cancellationToken).ConfigureAwait(false);

        if (outcome.Changed)
        {
            ServiceBrokerMetrics.RecordRecurringScheduleResumed(ServiceBrokerDiagnostics.Components.Service);
            if (_logger is not null)
            {
                LogRecurringScheduleResumed(_logger, validKey, outcome.NextFireTimeUtc);
            }
        }

        return outcome;
    }

    /// <inheritdoc />
    public async Task<RecurringScheduleTriggerOutcome> TriggerNowAsync(
        string scheduleKey,
        CancellationToken cancellationToken = default)
    {
        string validKey = RecurringScheduleKeyValidator.Validate(scheduleKey);
        await _topologyStateProvider.InitializeAsync(cancellationToken).ConfigureAwait(false);
        ITopologyModel model = _topologyStateProvider.CurrentModel;

        (RecurringScheduleTriggerOutcome outcome, string? metricTarget) =
            await _transactionFactory.ExecuteAutonomousAsync<(RecurringScheduleTriggerOutcome, string?)>(
                async (transaction, ct) =>
                {
                    RecurringScheduleLockedRow? row = await _store
                        .TryLockByKeyAsync(transaction, model.SchemaName, validKey, ct)
                        .ConfigureAwait(false);

                    if (row is null)
                    {
                        return (new RecurringScheduleTriggerOutcome(validKey, Found: false, MessageId: null, TriggeredAtUtc: null), null);
                    }

                    DateTimeOffset nowUtc = _timeProvider.GetUtcNow().ToUniversalTime();
                    MessageEnvelope template = _serializer.DeserializeEnvelope(row.EnvelopeJsonUtf8);
                    (Guid messageId, MessageEnvelope builtEnvelope, ReadOnlyMemory<byte> envelopeBytes) = RecurringEnvelopeBuilder.Build(
                        template,
                        row.ScheduleKey,
                        row.OperationKind,
                        row.PartitionKey,
                        row.TimeToLiveMs,
                        nowUtc,
                        _serializer);

                    string targetLabel = await DispatchRowAsync(transaction, row, template, builtEnvelope, envelopeBytes, ct)
                        .ConfigureAwait(false);

                    await _store.RecordFireAndRearmAsync(
                        transaction,
                        model.SchemaName,
                        row.ScheduleKey,
                        row.ConversationHandle,
                        row.NextFireTimeUtc?.UtcDateTime,
                        nowUtc.UtcDateTime,
                        incrementFireCount: true,
                        nowUtc.UtcDateTime,
                        ct).ConfigureAwait(false);

                    return (new RecurringScheduleTriggerOutcome(validKey, Found: true, messageId, nowUtc), targetLabel);
                },
                cancellationToken).ConfigureAwait(false);

        if (outcome.Found)
        {
            ServiceBrokerMetrics.RecordRecurringScheduleFired(
                metricTarget ?? ServiceBrokerServiceDefaults.UnknownMessageType,
                ServiceBrokerDiagnostics.RecurringTriggerKinds.Manual);
            if (_logger is not null)
            {
                LogRecurringScheduleTriggered(_logger, validKey, outcome.MessageId!.Value, metricTarget ?? ServiceBrokerServiceDefaults.UnknownMessageType);
            }
        }

        return outcome;
    }

    /// <inheritdoc />
    public async Task<bool> DeleteAsync(
        string scheduleKey,
        CancellationToken cancellationToken = default)
    {
        string validKey = RecurringScheduleKeyValidator.Validate(scheduleKey);
        await _topologyStateProvider.InitializeAsync(cancellationToken).ConfigureAwait(false);
        ITopologyModel model = _topologyStateProvider.CurrentModel;

        (bool deleted, Guid? oldHandle) = await _transactionFactory.ExecuteAutonomousAsync(
            (transaction, ct) => _store.DeleteAsync(transaction, model.SchemaName, validKey, ct),
            cancellationToken).ConfigureAwait(false);

        if (!deleted)
        {
            return false;
        }

        if (oldHandle is { } previousHandle)
        {
            await TryCloseDialogBestEffortAsync(validKey, previousHandle).ConfigureAwait(false);
        }

        ServiceBrokerMetrics.RecordRecurringScheduleDeleted(ServiceBrokerDiagnostics.Components.Service);
        if (_logger is not null)
        {
            LogRecurringScheduleDeleted(_logger, validKey);
        }

        return true;
    }

    /// <inheritdoc />
    public async Task<bool> ProcessDialogTimerAsync(
        IBrokerTransactionContext transaction,
        string schemaName,
        Guid timerHandle,
        List<Action> postCommitActions,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentException.ThrowIfNullOrWhiteSpace(schemaName);
        ArgumentNullException.ThrowIfNull(postCommitActions);

        RecurringScheduleLockedRow? row = await _store
            .TryLockByConversationHandleAsync(transaction, schemaName, timerHandle, cancellationToken)
            .ConfigureAwait(false);

        if (row is null || row.IsPaused)
        {
            return false;
        }

        DateTimeOffset nowUtc = _timeProvider.GetUtcNow().ToUniversalTime();

        // Handle early wakeups caused by int.MaxValue timer clamping without firing prematurely.
        if (row.NextFireTimeUtc is { } expectedUtc && nowUtc < expectedUtc)
        {
            int remainingSeconds = ComputeClampedTimerSeconds(expectedUtc, nowUtc);
            await _transport
                .BeginConversationTimerAsync(transaction, timerHandle, remainingSeconds, cancellationToken)
                .ConfigureAwait(false);
            return true;
        }

        CronExpression cron = CronExpression.Parse(row.CronExpression);
        TimeZoneInfo timeZone = CronExpression.ResolveTimeZone(row.TimeZoneId);
        bool isMisfire = row.NextFireTimeUtc is { } due && (nowUtc - due) > _options.RecurringMisfireGracePeriod;
        DateTimeOffset referenceAfter = row.NextFireTimeUtc is { } dueRef && dueRef > nowUtc ? dueRef : nowUtc;
        DateTimeOffset? nextFireUtc = cron.GetNextOccurrence(referenceAfter, timeZone);

        if (isMisfire && row.MisfirePolicy == RecurringMisfirePolicy.SkipMissed)
        {
            await _store.RecordFireAndRearmAsync(
                transaction,
                schemaName,
                row.ScheduleKey,
                nextFireUtc.HasValue ? timerHandle : null,
                nextFireUtc?.UtcDateTime,
                lastFireTimeUtc: null,
                incrementFireCount: false,
                nowUtc.UtcDateTime,
                cancellationToken).ConfigureAwait(false);

            if (nextFireUtc is { } nextDue)
            {
                int skipDelaySeconds = ComputeClampedTimerSeconds(nextDue, nowUtc);
                await _transport
                    .BeginConversationTimerAsync(transaction, timerHandle, skipDelaySeconds, cancellationToken)
                    .ConfigureAwait(false);
            }

            string skipTarget = ResolveMetricTarget(row);
            DateTimeOffset? missedDueUtc = row.NextFireTimeUtc;
            postCommitActions.Add(() =>
            {
                ServiceBrokerMetrics.RecordRecurringScheduleMisfireSkipped(skipTarget);
                if (_logger is not null)
                {
                    LogRecurringScheduleMisfireSkipped(_logger, row.ScheduleKey, skipTarget, missedDueUtc, nextFireUtc);
                }
            });

            return nextFireUtc.HasValue;
        }

        string metricTarget;
        Guid messageId = Guid.Empty;
        bool dispatched = false;
        try
        {
            MessageEnvelope template = _serializer.DeserializeEnvelope(row.EnvelopeJsonUtf8);
            (messageId, MessageEnvelope builtEnvelope, ReadOnlyMemory<byte> envelopeBytes) = RecurringEnvelopeBuilder.Build(
                template,
                row.ScheduleKey,
                row.OperationKind,
                row.PartitionKey,
                row.TimeToLiveMs,
                nowUtc,
                _serializer);

            metricTarget = await DispatchRowAsync(transaction, row, template, builtEnvelope, envelopeBytes, cancellationToken)
                .ConfigureAwait(false);
            dispatched = true;
        }
        catch (Exception ex) when (ScheduledDispatchFailureClassifier.IsPermanentDispatchException(ex))
        {
            string failedTarget = ResolveMetricTarget(row);
            await _store.RecordFireAndRearmAsync(
                transaction,
                schemaName,
                row.ScheduleKey,
                nextFireUtc.HasValue ? timerHandle : null,
                nextFireUtc?.UtcDateTime,
                lastFireTimeUtc: null,
                incrementFireCount: false,
                nowUtc.UtcDateTime,
                cancellationToken).ConfigureAwait(false);

            if (nextFireUtc is { } failedRearmDue)
            {
                int failedRearmSeconds = ComputeClampedTimerSeconds(failedRearmDue, nowUtc);
                await _transport
                    .BeginConversationTimerAsync(transaction, timerHandle, failedRearmSeconds, cancellationToken)
                    .ConfigureAwait(false);
            }

            postCommitActions.Add(() =>
            {
                if (_logger is not null)
                {
                    LogRecurringScheduleDispatchFailed(_logger, row.ScheduleKey, failedTarget, nextFireUtc, ex);
                }
            });

            return nextFireUtc.HasValue;
        }

        await _store.RecordFireAndRearmAsync(
            transaction,
            schemaName,
            row.ScheduleKey,
            nextFireUtc.HasValue ? timerHandle : null,
            nextFireUtc?.UtcDateTime,
            nowUtc.UtcDateTime,
            incrementFireCount: dispatched,
            nowUtc.UtcDateTime,
            cancellationToken).ConfigureAwait(false);

        if (nextFireUtc is { } rearmDue)
        {
            int rearmSeconds = ComputeClampedTimerSeconds(rearmDue, nowUtc);
            await _transport
                .BeginConversationTimerAsync(transaction, timerHandle, rearmSeconds, cancellationToken)
                .ConfigureAwait(false);
        }

        string triggerKind = isMisfire
            ? ServiceBrokerDiagnostics.RecurringTriggerKinds.MisfireCatchup
            : ServiceBrokerDiagnostics.RecurringTriggerKinds.Timer;

        postCommitActions.Add(() =>
        {
            ServiceBrokerMetrics.RecordRecurringScheduleFired(metricTarget, triggerKind);
            if (_logger is not null)
            {
                LogRecurringScheduleFired(_logger, row.ScheduleKey, messageId, metricTarget, triggerKind, nextFireUtc);
            }
        });

        return nextFireUtc.HasValue;
    }

    /// <inheritdoc />
    public async Task<int> ReconcileOrphanedTimersAsync(CancellationToken cancellationToken = default)
    {
        await _topologyStateProvider.InitializeAsync(cancellationToken).ConfigureAwait(false);
        ITopologyModel model = _topologyStateProvider.CurrentModel;

        IReadOnlyList<string> orphanKeys = await _store
            .ListActiveKeysWithNullHandleAsync(model.SchemaName, cancellationToken)
            .ConfigureAwait(false);

        int reconciledCount = 0;
        foreach (string scheduleKey in orphanKeys)
        {
            cancellationToken.ThrowIfCancellationRequested();

            bool armed = await _transactionFactory.ExecuteAutonomousAsync(
                async (transaction, ct) =>
                {
                    RecurringScheduleLockedRow? row = await _store
                        .TryLockByKeyAsync(transaction, model.SchemaName, scheduleKey, ct)
                        .ConfigureAwait(false);

                    if (row is null || row.IsPaused || row.ConversationHandle.HasValue)
                    {
                        return false;
                    }

                    CronExpression cron = CronExpression.Parse(row.CronExpression);
                    TimeZoneInfo timeZone = CronExpression.ResolveTimeZone(row.TimeZoneId);
                    DateTimeOffset nowUtc = _timeProvider.GetUtcNow().ToUniversalTime();
                    DateTimeOffset? nextFireUtc = cron.GetNextOccurrence(nowUtc, timeZone);

                    if (nextFireUtc is not { } dueUtc)
                    {
                        return false;
                    }

                    Guid newHandle = await BeginAndArmTimerDialogAsync(transaction, model, dueUtc, nowUtc, ct)
                        .ConfigureAwait(false);

                    await _store.SetPausedStateAsync(
                        transaction,
                        model.SchemaName,
                        row.ScheduleKey,
                        isPaused: false,
                        newHandle,
                        dueUtc.UtcDateTime,
                        nowUtc.UtcDateTime,
                        ct).ConfigureAwait(false);

                    return true;
                },
                cancellationToken).ConfigureAwait(false);

            if (armed)
            {
                reconciledCount++;
            }
        }

        if (reconciledCount > 0 && _logger is not null)
        {
            LogRecurringScheduleOrphanTimersReconciled(_logger, reconciledCount);
        }

        return reconciledCount;
    }

    internal static int ComputeClampedTimerSeconds(DateTimeOffset dueUtc, DateTimeOffset nowUtc)
    {
        double rawSeconds = Math.Ceiling((dueUtc - nowUtc).TotalSeconds);
        if (rawSeconds <= 1)
        {
            return 1;
        }

        return rawSeconds >= int.MaxValue ? int.MaxValue : (int)rawSeconds;
    }

    private ValidatedScheduleDefinition ValidateUpsertCommand(UpsertRecurringScheduleCommand command)
    {
        string scheduleKey = RecurringScheduleKeyValidator.Validate(command.ScheduleKey);
        CronExpression cron = ParseCron(command.CronExpression);
        string timeZoneId = NormalizeTimeZoneId(command.TimeZoneId);
        TimeZoneInfo timeZone = CronExpression.ResolveTimeZone(timeZoneId);
        ValidateCommonOptions(command.MisfirePolicy, command.TimeToLiveMs);

        if (command.EnvelopeJsonUtf8.IsEmpty)
        {
            throw new ServiceBrokerConfigurationException("Recurring schedule envelope payload cannot be empty.");
        }

        if (command.EnvelopeJsonUtf8.Length > _options.MaxMessageSizeBytes)
        {
            throw new MessageTooLargeException(command.EnvelopeJsonUtf8.Length, _options.MaxMessageSizeBytes);
        }

        MessageEnvelope envelope = _serializer.DeserializeEnvelope(command.EnvelopeJsonUtf8);
        (string? validatedEndpoint, IReadOnlyList<string> resolvedMessageTypes, string metricTarget) =
            ValidateTarget(command.OperationKind, command.EndpointName, command.MessageTypes, envelope);

        string? partitionKey = string.IsNullOrWhiteSpace(command.PartitionKey) ? null : command.PartitionKey;
        return new ValidatedScheduleDefinition(
            scheduleKey,
            cron,
            timeZoneId,
            timeZone,
            validatedEndpoint,
            partitionKey,
            resolvedMessageTypes,
            metricTarget);
    }

    private static CronExpression ParseCron(string? cronExpression)
    {
        if (string.IsNullOrWhiteSpace(cronExpression))
        {
            throw new ServiceBrokerConfigurationException("CRON expression cannot be null, empty, or whitespace.");
        }

        try
        {
            return CronExpression.Parse(cronExpression);
        }
        catch (FormatException ex)
        {
            throw new ServiceBrokerConfigurationException($"Invalid CRON expression '{cronExpression}': {ex.Message}", ex);
        }
    }

    private static string NormalizeTimeZoneId(string? timeZoneId) =>
        string.IsNullOrWhiteSpace(timeZoneId)
            ? RecurringScheduleOptions.DefaultTimeZoneId
            : timeZoneId.Trim();

    private static void ValidateCommonOptions(RecurringMisfirePolicy misfirePolicy, long? timeToLiveMs)
    {
        if (!Enum.IsDefined(misfirePolicy))
        {
            throw new ServiceBrokerConfigurationException($"Unsupported RecurringMisfirePolicy value '{misfirePolicy}'.");
        }

        if (timeToLiveMs is < 0)
        {
            throw new ServiceBrokerConfigurationException("Recurring schedule TimeToLiveMs must be non-negative.");
        }
    }

    private static (string? EndpointName, IReadOnlyList<string> MessageTypes, string MetricTarget) ValidateTarget(
        ScheduledMessageOperationKind operationKind,
        string? endpointName,
        IReadOnlyList<string> commandMessageTypes,
        MessageEnvelope envelope)
    {
        switch (operationKind)
        {
            case ScheduledMessageOperationKind.Send:
                string validEndpoint = SqlIdentifierValidator.ValidateEndpointName(endpointName);
                return (validEndpoint, [], validEndpoint);

            case ScheduledMessageOperationKind.Publish:
                IReadOnlyList<string> resolvedTypes = commandMessageTypes.Count > 0
                    ? commandMessageTypes
                    : envelope.MessageTypes;
                if (resolvedTypes.Count == 0)
                {
                    throw new ServiceBrokerConfigurationException("Recurring publish requires at least one message type URN.");
                }

                return (null, resolvedTypes, resolvedTypes[0]);

            default:
                throw new ServiceBrokerConfigurationException(
                    $"Unsupported scheduled operation kind '{operationKind}'.");
        }
    }

    private (ReadOnlyMemory<byte> EnvelopeBytes, IReadOnlyList<string> MessageTypes, string MetricTarget) BuildUpdatedManualEnvelope(
        ITopologyModel model,
        UpdateManualRecurringScheduleCommand command,
        MessageEnvelope existingTemplate,
        string? validatedEndpoint,
        string? partitionKey,
        string? routingKey)
    {
        string primaryMessageType = !string.IsNullOrWhiteSpace(command.MessageType)
            ? command.MessageType.Trim()
            : existingTemplate.MessageType;

        IReadOnlyList<string> messageTypes;
        if (command.MessageTypes.Count > 0)
        {
            messageTypes = command.MessageTypes;
        }
        else if (existingTemplate.MessageTypes.Count > 0)
        {
            messageTypes = existingTemplate.MessageTypes;
        }
        else if (!string.IsNullOrWhiteSpace(primaryMessageType))
        {
            messageTypes = [primaryMessageType];
        }
        else
        {
            messageTypes = [];
        }

        if (command.OperationKind == ScheduledMessageOperationKind.Publish && messageTypes.Count == 0)
        {
            throw new ServiceBrokerConfigurationException("Recurring publish requires at least one message type URN.");
        }

        if (command.OperationKind != ScheduledMessageOperationKind.Send
            && command.OperationKind != ScheduledMessageOperationKind.Publish)
        {
            throw new ServiceBrokerConfigurationException(
                $"Unsupported scheduled operation kind '{command.OperationKind}'.");
        }

        var updatedHeaders = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        IReadOnlyDictionary<string, string>? sourceHeaders = command.HasHeadersUpdate
            ? command.Headers
            : existingTemplate.Headers;

        if (sourceHeaders is not null)
        {
            foreach (KeyValuePair<string, string> entry in sourceHeaders)
            {
                updatedHeaders[entry.Key] = entry.Value;
            }
        }

        updatedHeaders[ServiceBrokerHeaders.MessageKind] = command.OperationKind == ScheduledMessageOperationKind.Send
            ? ServiceBrokerHeaders.MessageKinds.Command
            : ServiceBrokerHeaders.MessageKinds.Event;

        if (!string.IsNullOrWhiteSpace(partitionKey))
        {
            updatedHeaders[ServiceBrokerHeaders.PartitionKey] = partitionKey;
        }
        else
        {
            updatedHeaders.Remove(ServiceBrokerHeaders.PartitionKey);
        }

        string? effectiveRoutingKey = command.HasRoutingKeyUpdate
            ? routingKey
            : SubscriptionRouteMatcher.ResolveEffectiveRoutingKey(explicitRoutingKey: null, existingTemplate);

        if (effectiveRoutingKey is not null)
        {
            updatedHeaders[ServiceBrokerHeaders.RoutingKey] = effectiveRoutingKey;
        }
        else
        {
            updatedHeaders.Remove(ServiceBrokerHeaders.RoutingKey);
        }

        string? destinationService = command.OperationKind == ScheduledMessageOperationKind.Send && validatedEndpoint is not null
            ? TopologyModel.FormatEndpointServiceUri(model.ServicePrefix, validatedEndpoint)
            : null;

        JsonElement payload = command.HasPayloadUpdate
            ? command.Payload!.Value.Clone()
            : existingTemplate.Payload.Clone();

        MessageEnvelope updatedEnvelope = existingTemplate with
        {
            MessageType = primaryMessageType,
            MessageTypes = messageTypes,
            DestinationService = destinationService,
            Headers = updatedHeaders,
            Payload = payload,
            RoutingKey = effectiveRoutingKey,
        };

        ReadOnlyMemory<byte> serialized = _serializer.SerializeEnvelope(updatedEnvelope);
        if (serialized.Length > _options.MaxMessageSizeBytes)
        {
            throw new MessageTooLargeException(serialized.Length, _options.MaxMessageSizeBytes);
        }

        string metricTarget = command.OperationKind == ScheduledMessageOperationKind.Send
            ? validatedEndpoint!
            : messageTypes[0];

        return (serialized, messageTypes, metricTarget);
    }

    private async Task<Guid> BeginAndArmTimerDialogAsync(
        IBrokerTransactionContext transaction,
        ITopologyModel model,
        DateTimeOffset dueUtc,
        DateTimeOffset nowUtc,
        CancellationToken cancellationToken)
    {
        Guid timerHandle = await _transport.BeginDialogAsync(
            transaction,
            model.SchedulerServiceUri,
            model.SchedulerServiceUri,
            model.SchedulerContractUri,
            brokerInstanceSpecifier: CurrentDatabaseBrokerInstance,
            cancellationToken: cancellationToken).ConfigureAwait(false);

        int delaySeconds = ComputeClampedTimerSeconds(dueUtc, nowUtc);
        await _transport.BeginConversationTimerAsync(
            transaction,
            timerHandle,
            delaySeconds,
            cancellationToken).ConfigureAwait(false);

        return timerHandle;
    }

    private async Task<string> DispatchRowAsync(
        IBrokerTransactionContext transaction,
        RecurringScheduleLockedRow row,
        MessageEnvelope template,
        MessageEnvelope builtEnvelope,
        ReadOnlyMemory<byte> envelopeBytes,
        CancellationToken cancellationToken)
    {
        if (row.OperationKind == ScheduledMessageOperationKind.Send)
        {
            if (string.IsNullOrWhiteSpace(row.TargetEndpoint))
            {
                throw new ServiceBrokerConfigurationException(
                    $"Persisted recurring Send schedule '{row.ScheduleKey}' is missing a target endpoint.");
            }

            string targetServiceUri = _topologyStateProvider.ResolveTargetServiceUri(row.TargetEndpoint);
            await _dispatcher.SendOnTransactionAsync(
                transaction,
                targetServiceUri,
                envelopeBytes,
                row.PartitionKey,
                cancellationToken).ConfigureAwait(false);
            return row.TargetEndpoint;
        }

        IReadOnlyList<string> messageTypes = row.MessageTypes.Count > 0
            ? row.MessageTypes
            : template.MessageTypes;

        await _dispatcher.PublishOnTransactionAsync(
            transaction,
            messageTypes,
            envelopeBytes,
            row.PartitionKey,
            builtEnvelope,
            cancellationToken: cancellationToken).ConfigureAwait(false);

        return messageTypes.Count > 0
            ? messageTypes[0]
            : ServiceBrokerServiceDefaults.UnknownMessageType;
    }

    private static string ResolveMetricTarget(RecurringScheduleLockedRow row)
    {
        if (row.OperationKind == ScheduledMessageOperationKind.Send && !string.IsNullOrWhiteSpace(row.TargetEndpoint))
        {
            return row.TargetEndpoint;
        }

        return row.MessageTypes.Count > 0
            ? row.MessageTypes[0]
            : ServiceBrokerServiceDefaults.UnknownMessageType;
    }

    private async Task TryCloseDialogBestEffortAsync(string scheduleKey, Guid handle)
    {
        using var closeCts = new CancellationTokenSource(DialogCloseTimeout, _timeProvider);
        try
        {
            await _transactionFactory.ExecuteAutonomousAsync(
                (transaction, ct) => _transport.TryEndConversationIgnoringDialogErrorsAsync(transaction, handle, ct),
                closeCts.Token).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            if (_logger is not null)
            {
                LogRecurringScheduleDialogCloseFailed(_logger, scheduleKey, handle, ex);
            }
        }
    }

    private sealed record ValidatedScheduleDefinition(
        string ScheduleKey,
        CronExpression Cron,
        string TimeZoneId,
        TimeZoneInfo TimeZone,
        string? EndpointName,
        string? PartitionKey,
        IReadOnlyList<string> MessageTypes,
        string MetricTarget);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.RecurringScheduleUpserted,
        EventName = "RecurringScheduleUpserted",
        Level = LogLevel.Information,
        Message = "Upserted recurring schedule '{ScheduleKey}' (Origin={Origin}, Target='{Target}', IsPaused={IsPaused}, NextFireTimeUtc={NextFireTimeUtc:O}).")]
    private static partial void LogRecurringScheduleUpserted(
        ILogger logger,
        string scheduleKey,
        RecurringScheduleOrigin origin,
        string target,
        bool isPaused,
        DateTimeOffset? nextFireTimeUtc);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.RecurringScheduleFired,
        EventName = "RecurringScheduleFired",
        Level = LogLevel.Information,
        Message = "Fired recurring schedule '{ScheduleKey}' (MessageId={MessageId}, Target='{Target}', TriggerKind={TriggerKind}, NextFireTimeUtc={NextFireTimeUtc:O}).")]
    private static partial void LogRecurringScheduleFired(
        ILogger logger,
        string scheduleKey,
        Guid messageId,
        string target,
        string triggerKind,
        DateTimeOffset? nextFireTimeUtc);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.RecurringScheduleMisfireSkipped,
        EventName = "RecurringScheduleMisfireSkipped",
        Level = LogLevel.Warning,
        Message = "Skipped misfired recurring schedule '{ScheduleKey}' (Target='{Target}', MissedDueUtc={MissedDueUtc:O}, NextFireTimeUtc={NextFireTimeUtc:O}).")]
    private static partial void LogRecurringScheduleMisfireSkipped(
        ILogger logger,
        string scheduleKey,
        string target,
        DateTimeOffset? missedDueUtc,
        DateTimeOffset? nextFireTimeUtc);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.RecurringSchedulePaused,
        EventName = "RecurringSchedulePaused",
        Level = LogLevel.Information,
        Message = "Paused recurring schedule '{ScheduleKey}'.")]
    private static partial void LogRecurringSchedulePaused(ILogger logger, string scheduleKey);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.RecurringScheduleResumed,
        EventName = "RecurringScheduleResumed",
        Level = LogLevel.Information,
        Message = "Resumed recurring schedule '{ScheduleKey}' (NextFireTimeUtc={NextFireTimeUtc:O}).")]
    private static partial void LogRecurringScheduleResumed(
        ILogger logger,
        string scheduleKey,
        DateTimeOffset? nextFireTimeUtc);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.RecurringScheduleTriggered,
        EventName = "RecurringScheduleTriggered",
        Level = LogLevel.Information,
        Message = "Manually triggered recurring schedule '{ScheduleKey}' (MessageId={MessageId}, Target='{Target}').")]
    private static partial void LogRecurringScheduleTriggered(
        ILogger logger,
        string scheduleKey,
        Guid messageId,
        string target);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.RecurringScheduleDeleted,
        EventName = "RecurringScheduleDeleted",
        Level = LogLevel.Information,
        Message = "Deleted recurring schedule '{ScheduleKey}'.")]
    private static partial void LogRecurringScheduleDeleted(ILogger logger, string scheduleKey);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.RecurringScheduleDialogCloseFailed,
        EventName = "RecurringScheduleDialogCloseFailed",
        Level = LogLevel.Warning,
        Message = "Best-effort dialog close failed for recurring schedule '{ScheduleKey}' (ConversationHandle={ConversationHandle}); ScheduledMessageWorker will clean up when the timer fires.")]
    private static partial void LogRecurringScheduleDialogCloseFailed(
        ILogger logger,
        string scheduleKey,
        Guid conversationHandle,
        Exception exception);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.RecurringScheduleOrphanTimersReconciled,
        EventName = "RecurringScheduleOrphanTimersReconciled",
        Level = LogLevel.Information,
        Message = "Reconciled and re-armed {ReconciledCount} orphaned recurring schedule timer(s).")]
    private static partial void LogRecurringScheduleOrphanTimersReconciled(ILogger logger, int reconciledCount);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.RecurringScheduleDispatchFailed,
        EventName = "RecurringScheduleDispatchFailed",
        Level = LogLevel.Error,
        Message = "Recurring schedule '{ScheduleKey}' (Target='{Target}') failed permanently on this firing and was skipped to avoid poisoning q_scheduler (NextFireTimeUtc={NextFireTimeUtc:O}).")]
    private static partial void LogRecurringScheduleDispatchFailed(
        ILogger logger,
        string scheduleKey,
        string target,
        DateTimeOffset? nextFireTimeUtc,
        Exception exception);
}
