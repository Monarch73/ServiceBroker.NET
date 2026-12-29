using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Native SQL Server <c>BEGIN CONVERSATION TIMER</c> implementation of <see cref="IScheduledMessageService"/>.
/// Uses self-dialogs on <c>[sb].[q_scheduler]</c> targeting <c>'CURRENT DATABASE'</c> with zero table polling
/// and zero <c>WITH CLEANUP</c>.
/// </summary>
public sealed partial class ScheduledMessageService : IScheduledMessageService
{
    private const string CurrentDatabaseBrokerInstance = "CURRENT DATABASE";
    private static readonly TimeSpan CancelDialogCloseTimeout = TimeSpan.FromSeconds(5);

    private readonly ITopologyStateProvider _topologyStateProvider;
    private readonly IBrokerMessageDispatcher _dispatcher;
    private readonly IScheduledMessageStore _store;
    private readonly IBrokerTransactionFactory _transactionFactory;
    private readonly IServiceBrokerTransport _transport;
    private readonly IMessageSerializer _serializer;
    private readonly SqlServerTransportOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<ScheduledMessageService>? _logger;

    /// <summary>
    /// Initializes a new instance of the <see cref="ScheduledMessageService"/> class.
    /// </summary>
    public ScheduledMessageService(
        ITopologyStateProvider topologyStateProvider,
        IBrokerMessageDispatcher dispatcher,
        IScheduledMessageStore store,
        IBrokerTransactionFactory transactionFactory,
        IServiceBrokerTransport transport,
        IMessageSerializer serializer,
        IOptions<SqlServerTransportOptions> options,
        ILogger<ScheduledMessageService>? logger = null,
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
    public async Task<ScheduledMessageResult> ScheduleAsync(
        ScheduleMessageCommand command,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(command);
        await _topologyStateProvider.InitializeAsync(cancellationToken).ConfigureAwait(false);

        return await _transactionFactory.ExecuteAutonomousAsync(
            (transaction, ct) => ScheduleOnTransactionAsync(transaction, command, ct),
            cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task<ScheduledMessageResult> ScheduleOnTransactionAsync(
        IBrokerTransactionContext transaction,
        ScheduleMessageCommand command,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(command);

        if (command.EnvelopeJsonUtf8.IsEmpty)
        {
            throw new ServiceBrokerConfigurationException("Scheduled message envelope payload cannot be empty.");
        }

        if (command.EnvelopeJsonUtf8.Length > _options.MaxMessageSizeBytes)
        {
            throw new MessageTooLargeException(command.EnvelopeJsonUtf8.Length, _options.MaxMessageSizeBytes);
        }

        MessageEnvelope envelope = command.ParsedEnvelope ?? _serializer.DeserializeEnvelope(command.EnvelopeJsonUtf8);
        (string? validatedEndpoint, IReadOnlyList<string> resolvedMessageTypes, string metricTarget) =
            ValidateTarget(command, envelope);

        Guid tokenId = command.TokenId == Guid.Empty ? Guid.CreateVersion7() : command.TokenId;
        string? partitionKey = string.IsNullOrWhiteSpace(command.PartitionKey) ? null : command.PartitionKey;
        DateTimeOffset nowUtc = _timeProvider.GetUtcNow().ToUniversalTime();
        DateTimeOffset scheduledUtc = command.ScheduledEnqueueTimeUtc.ToUniversalTime();
        double totalSeconds = Math.Ceiling((scheduledUtc - nowUtc).TotalSeconds);

        if (totalSeconds > int.MaxValue)
        {
            throw new ServiceBrokerConfigurationException(
                $"Scheduled delay exceeds the maximum supported SQL Server conversation timer timeout of {int.MaxValue} seconds.");
        }

        if (totalSeconds <= 0)
        {
            await DispatchImmediatelyAsync(
                transaction,
                command.OperationKind,
                validatedEndpoint,
                resolvedMessageTypes,
                command.EnvelopeJsonUtf8,
                partitionKey,
                envelope,
                cancellationToken).ConfigureAwait(false);

            return new ScheduledMessageResult(tokenId, envelope.MessageId, scheduledUtc, DispatchedImmediately: true);
        }

        int delaySeconds = (int)totalSeconds;
        ITopologyModel model = _topologyStateProvider.CurrentModel;

        Guid timerHandle = await _transport.BeginDialogAsync(
            transaction,
            model.SchedulerServiceUri,
            model.SchedulerServiceUri,
            model.SchedulerContractUri,
            brokerInstanceSpecifier: CurrentDatabaseBrokerInstance,
            cancellationToken: cancellationToken).ConfigureAwait(false);

        await _store.InsertAsync(
            transaction,
            model.SchemaName,
            tokenId,
            timerHandle,
            command.OperationKind,
            validatedEndpoint,
            partitionKey,
            command.OperationKind == ScheduledMessageOperationKind.Publish ? resolvedMessageTypes : null,
            command.EnvelopeJsonUtf8,
            scheduledUtc.UtcDateTime,
            nowUtc.UtcDateTime,
            cancellationToken).ConfigureAwait(false);

        await _transport.BeginConversationTimerAsync(
            transaction,
            timerHandle,
            delaySeconds,
            cancellationToken).ConfigureAwait(false);

        ServiceBrokerMetrics.RecordMessageScheduled(metricTarget, ServiceBrokerDiagnostics.Components.Service);
        if (_logger is not null)
        {
            LogMessageScheduled(_logger, tokenId, envelope.MessageId, metricTarget, delaySeconds, scheduledUtc);
        }

        return new ScheduledMessageResult(tokenId, envelope.MessageId, scheduledUtc, DispatchedImmediately: false);
    }

    /// <inheritdoc />
    public async Task<bool> CancelAsync(Guid tokenId, CancellationToken cancellationToken = default)
    {
        if (tokenId == Guid.Empty)
        {
            return false;
        }

        await _topologyStateProvider.InitializeAsync(cancellationToken).ConfigureAwait(false);
        ITopologyModel model = _topologyStateProvider.CurrentModel;

        // Two separate autonomous transactions avoid AB-BA deadlocks against ScheduledMessageWorker
        // (worker locks Dialog -> [sb].[ScheduledMessages]; cancel must never hold both simultaneously).
        Guid? conversationHandle = await _transactionFactory.ExecuteAutonomousAsync(
            (transaction, ct) => _store.CancelAsync(
                transaction,
                model.SchemaName,
                tokenId,
                _options.DeleteCompletedScheduledMessages,
                ct),
            cancellationToken).ConfigureAwait(false);

        if (conversationHandle is not { } handle)
        {
            return false;
        }

        // Best-effort bounded dialog close unlinked from caller's cancellation token.
        // If closing fails or times out, ScheduledMessageWorker remains the cleanup fallback when the timer fires.
        await TryCloseCancelledDialogAsync(tokenId, handle).ConfigureAwait(false);

        ServiceBrokerMetrics.RecordScheduledMessageCancelled(ServiceBrokerDiagnostics.Components.Service);
        if (_logger is not null)
        {
            LogScheduledMessageCancelled(_logger, tokenId);
        }

        return true;
    }

    internal static (string? EndpointName, IReadOnlyList<string> MessageTypes, string MetricTarget) ValidateTarget(
        ScheduleMessageCommand command,
        MessageEnvelope envelope)
    {
        switch (command.OperationKind)
        {
            case ScheduledMessageOperationKind.Send:
                string endpointName = SqlIdentifierValidator.ValidateEndpointName(command.EndpointName);
                return (endpointName, [], endpointName);

            case ScheduledMessageOperationKind.Publish:
                IReadOnlyList<string> messageTypes = command.MessageTypes.Count > 0
                    ? command.MessageTypes
                    : envelope.MessageTypes;
                if (messageTypes.Count == 0)
                {
                    throw new ServiceBrokerConfigurationException("Scheduled publish requires at least one message type URN.");
                }

                return (null, messageTypes, messageTypes[0]);

            default:
                throw new ServiceBrokerConfigurationException(
                    $"Unsupported scheduled operation kind '{command.OperationKind}'.");
        }
    }

    private Task DispatchImmediatelyAsync(
        IBrokerTransactionContext transaction,
        ScheduledMessageOperationKind operationKind,
        string? endpointName,
        IReadOnlyList<string> messageTypes,
        ReadOnlyMemory<byte> envelopeJsonUtf8,
        string? partitionKey,
        MessageEnvelope envelope,
        CancellationToken cancellationToken)
    {
        if (operationKind == ScheduledMessageOperationKind.Send)
        {
            if (string.IsNullOrWhiteSpace(endpointName))
            {
                throw new ServiceBrokerConfigurationException("Scheduled send requires a non-empty target endpoint name.");
            }

            string targetServiceUri = _topologyStateProvider.ResolveTargetServiceUri(endpointName);
            return _dispatcher.SendOnTransactionAsync(
                transaction,
                targetServiceUri,
                envelopeJsonUtf8,
                partitionKey,
                cancellationToken);
        }

        return _dispatcher.PublishOnTransactionAsync(
            transaction,
            messageTypes,
            envelopeJsonUtf8,
            partitionKey,
            envelope,
            cancellationToken);
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.MessageScheduled,
        EventName = "MessageScheduled",
        Level = LogLevel.Information,
        Message = "Scheduled message {MessageId} (TokenId={TokenId}) for target '{Target}' in {DelaySeconds}s (due {ScheduledEnqueueTimeUtc:O}).")]
    private static partial void LogMessageScheduled(
        ILogger logger,
        Guid tokenId,
        Guid messageId,
        string target,
        int delaySeconds,
        DateTimeOffset scheduledEnqueueTimeUtc);

    private async Task TryCloseCancelledDialogAsync(Guid tokenId, Guid handle)
    {
        using var closeCts = new CancellationTokenSource(CancelDialogCloseTimeout, _timeProvider);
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
                LogScheduledMessageCancelDialogCloseFailed(_logger, tokenId, handle, ex);
            }
        }
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.ScheduledMessageCancelled,
        EventName = "ScheduledMessageCancelled",
        Level = LogLevel.Information,
        Message = "Cancelled pending scheduled message (TokenId={TokenId}).")]
    private static partial void LogScheduledMessageCancelled(ILogger logger, Guid tokenId);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.ScheduledMessageCancelDialogCloseFailed,
        EventName = "ScheduledMessageCancelDialogCloseFailed",
        Level = LogLevel.Warning,
        Message = "Best-effort dialog close failed after cancelling scheduled message (TokenId={TokenId}, ConversationHandle={ConversationHandle}); ScheduledMessageWorker will clean up when the timer fires.")]
    private static partial void LogScheduledMessageCancelDialogCloseFailed(
        ILogger logger,
        Guid tokenId,
        Guid conversationHandle,
        Exception exception);
}
