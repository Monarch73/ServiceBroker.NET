using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Shared outgoing message pipeline unifying ambient correlation propagation, filter execution,
/// Producer <see cref="Activity"/> lifecycle, envelope creation, and size enforcement across
/// <c>OutgoingMessageDispatcher</c>, <c>BrokerSendEndpoint</c>, <c>ClientConsumeContext&lt;T&gt;</c>,
/// <c>BufferedSendEndpoint</c>, and <c>ClientRequestClient&lt;T&gt;</c>.
/// </summary>
internal sealed class OutgoingMessagePipeline
{
    internal const string ScheduleSendShortCircuitMessage =
        "An ISendFilter short-circuited ScheduleSendAsync without invoking next().";
    internal const string SchedulePublishShortCircuitMessage =
        "An IPublishFilter short-circuited SchedulePublishAsync without invoking next().";

    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ClientConfigurationSnapshot _config;
    private readonly MessageTypeRegistry _registry;
    private readonly IMessageSerializer _serializer;
    private readonly TimeProvider _timeProvider;

    public OutgoingMessagePipeline(
        IServiceScopeFactory scopeFactory,
        ClientConfigurationSnapshot config,
        MessageTypeRegistry registry,
        IMessageSerializer serializer,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(scopeFactory);
        ArgumentNullException.ThrowIfNull(config);
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(serializer);

        _scopeFactory = scopeFactory;
        _config = config;
        _registry = registry;
        _serializer = serializer;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    internal TimeProvider TimeProvider => _timeProvider;

    public static void ApplyAmbientCorrelation(SendContext target, ConsumeContext? ambient)
    {
        ArgumentNullException.ThrowIfNull(target);
        if (ambient is null)
        {
            return;
        }

        target.CorrelationId = ambient.CorrelationId ?? ambient.MessageId;
        target.CausationId = ambient.MessageId;
        target.ConversationId = ambient.ConversationId;
    }

    public Task ExecuteSingleAsync<TMessage, TState>(
        TMessage message,
        SendContext sendContext,
        in OutgoingDispatchSpec spec,
        TState state,
        Func<PreparedOutgoingMessage, TState, CancellationToken, Task> dispatchTerminal,
        CancellationToken cancellationToken)
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(sendContext);
        ArgumentNullException.ThrowIfNull(dispatchTerminal);

        return ExecuteSingleCoreAsync(message, sendContext, spec, state, dispatchTerminal, cancellationToken);
    }

    public async Task<TResult> ExecuteSingleWithResultAsync<TMessage, TState, TResult>(
        TMessage message,
        SendContext sendContext,
        OutgoingDispatchSpec spec,
        TState state,
        Func<PreparedOutgoingMessage, TState, CancellationToken, Task<TResult>> dispatchTerminal,
        string shortCircuitErrorMessage,
        CancellationToken cancellationToken)
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(sendContext);
        ArgumentNullException.ThrowIfNull(dispatchTerminal);
        ArgumentException.ThrowIfNullOrWhiteSpace(shortCircuitErrorMessage);

        var holder = new ResultTerminalHolder<TResult>();

        await ExecuteSingleCoreAsync(
            message,
            sendContext,
            spec,
            (State: state, DispatchTerminal: dispatchTerminal, Holder: holder),
            static async (prepared, terminalState, ct) =>
            {
                TResult result = await terminalState.DispatchTerminal(prepared, terminalState.State, ct)
                    .ConfigureAwait(false);
                terminalState.Holder.Value = result;
                terminalState.Holder.Executed = true;
            },
            cancellationToken).ConfigureAwait(false);

        if (!holder.Executed)
        {
            throw new InvalidOperationException(shortCircuitErrorMessage);
        }

        return holder.Value!;
    }

    public Task ExecuteBatchAsync<TMessage, TState>(
        IEnumerable<TMessage> messages,
        Func<TMessage, SendContext> createContext,
        in OutgoingDispatchSpec spec,
        TState state,
        Func<IReadOnlyList<OutgoingTransportMessage>, IReadOnlyList<string>, TState, CancellationToken, Task> sendBatchTransportAsync,
        CancellationToken cancellationToken)
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(sendBatchTransportAsync);

        return ExecuteBatchWithScheduleAsync(
            messages,
            createContext,
            spec,
            (State: state, Callback: sendBatchTransportAsync),
            static (items, wrapper, ct) =>
            {
                var outgoing = new OutgoingTransportMessage[items.Count];
                var messageTypes = new string[items.Count];
                for (int i = 0; i < items.Count; i++)
                {
                    outgoing[i] = items[i].TransportMessage;
                    messageTypes[i] = items[i].EnvelopeMessageType;
                }

                return wrapper.Callback(outgoing, messageTypes, wrapper.State, ct);
            },
            cancellationToken);
    }

    public Task ExecuteBatchWithScheduleAsync<TMessage, TState>(
        IEnumerable<TMessage> messages,
        Func<TMessage, SendContext> createContext,
        in OutgoingDispatchSpec spec,
        TState state,
        Func<IReadOnlyList<PreparedBatchItem>, TState, CancellationToken, Task> sendBatchTransportAsync,
        CancellationToken cancellationToken)
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(messages);
        ArgumentNullException.ThrowIfNull(createContext);
        ArgumentException.ThrowIfNullOrWhiteSpace(spec.OperationType);
        if (spec.Kind == OutgoingDispatchKind.Send)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(spec.ExplicitDestination);
        }

        ArgumentNullException.ThrowIfNull(sendBatchTransportAsync);

        return ExecuteBatchCoreAsync(messages, createContext, spec, state, sendBatchTransportAsync, cancellationToken);
    }

    private async Task ExecuteBatchCoreAsync<TMessage, TState>(
        IEnumerable<TMessage> messages,
        Func<TMessage, SendContext> createContext,
        OutgoingDispatchSpec spec,
        TState state,
        Func<IReadOnlyList<PreparedBatchItem>, TState, CancellationToken, Task> sendBatchTransportAsync,
        CancellationToken cancellationToken)
        where TMessage : class
    {
        string endpointName = spec.Kind == OutgoingDispatchKind.Publish
            ? string.Empty
            : spec.ExplicitDestination ?? string.Empty;

        var items = new List<PreparedBatchItem>();
        long totalBytes = 0;

        Activity? batchActivity = null;
        FilterExecutionScope? filterScope = null;
        IServiceProvider? resolvedServiceProvider = null;

        try
        {
            IReadOnlyList<Type> filterTypes = spec.Kind == OutgoingDispatchKind.Publish
                ? _config.GlobalPublishFilterTypes
                : _config.GlobalSendFilterTypes;

            foreach (TMessage message in messages)
            {
                ArgumentNullException.ThrowIfNull(message);

                if (resolvedServiceProvider is null)
                {
                    FilterExecutionScope entered = FilterExecutionScope.Enter(spec.ActiveScopeProvider, _scopeFactory);
                    filterScope = entered;
                    resolvedServiceProvider = entered.ServiceProvider;
                    batchActivity = StartBatchActivity(message, spec, endpointName);
                }

                SendContext sendContext = createContext(message);

                await ExecuteFiltersAsync(
                    spec.Kind,
                    resolvedServiceProvider,
                    filterTypes,
                    sendContext,
                    (ctx, _) =>
                    {
                        (OutgoingTransportMessage transportMessage, string envelopeMessageType, int serializedLength) =
                            SerializeBatchItem(message, ctx, spec.Kind, endpointName, totalBytes);
                        totalBytes += serializedLength;
                        items.Add(new PreparedBatchItem(transportMessage, envelopeMessageType, ctx.ScheduledEnqueueTime));
                        return Task.CompletedTask;
                    },
                    cancellationToken).ConfigureAwait(false);
            }

            if (items.Count > 0)
            {
                batchActivity?.SetTag(ServiceBrokerDiagnostics.Tags.MessagingMessageBodySize, totalBytes);
                batchActivity?.SetTag(ServiceBrokerDiagnostics.Tags.MessagingBatchMessageCount, items.Count);
                await sendBatchTransportAsync(items, state, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            ServiceBrokerDiagnostics.RecordException(batchActivity, ex);
            throw;
        }
        finally
        {
            if (filterScope is { } scope)
            {
                await scope.DisposeAsync().ConfigureAwait(false);
            }

            batchActivity?.Dispose();
        }
    }

    private Activity? StartBatchActivity<TMessage>(
        TMessage firstMessage,
        OutgoingDispatchSpec spec,
        string endpointName)
        where TMessage : class
    {
        Type batchContractType = typeof(TMessage) == typeof(object)
            ? firstMessage.GetType()
            : typeof(TMessage);
        RegisteredMessageType batchReg = _registry.Register(batchContractType);
        string batchDestination = spec.Kind == OutgoingDispatchKind.Publish ? batchReg.PrimaryUrn : endpointName;
        return ServiceBrokerDiagnostics.StartClientProduceActivity(
            spec.OperationType,
            batchDestination,
            Guid.CreateVersion7(),
            batchReg.PrimaryUrn);
    }

    private (OutgoingTransportMessage TransportMessage, string EnvelopeMessageType, int SerializedLength) SerializeBatchItem<TMessage>(
        TMessage message,
        SendContext sendContext,
        OutgoingDispatchKind kind,
        string endpointName,
        long currentTotalBytes)
        where TMessage : class
    {
        MessageEnvelope envelope = EnvelopeFactory.Create(
            message,
            _registry,
            _serializer,
            _config.Options.ApplicationName,
            destinationService: null,
            sendContext,
            _timeProvider);

        ReadOnlyMemory<byte> bytes = _serializer.SerializeEnvelope(envelope);
        long updatedTotalBytes = currentTotalBytes + bytes.Length;
        if (updatedTotalBytes > _config.Options.MaxBatchPayloadBytes)
        {
            throw new MessageTooLargeException(
                updatedTotalBytes > int.MaxValue ? int.MaxValue : (int)updatedTotalBytes,
                _config.Options.MaxBatchPayloadBytes);
        }

        var transportMessage = new OutgoingTransportMessage(
            kind == OutgoingDispatchKind.Publish ? string.Empty : endpointName,
            sendContext.PartitionKey,
            envelope.MessageTypes,
            bytes);
        return (transportMessage, envelope.MessageType, bytes.Length);
    }

    private async Task ExecuteSingleCoreAsync<TMessage, TState>(
        TMessage message,
        SendContext sendContext,
        OutgoingDispatchSpec spec,
        TState state,
        Func<PreparedOutgoingMessage, TState, CancellationToken, Task> dispatchTerminal,
        CancellationToken cancellationToken)
        where TMessage : class
    {
        await using FilterExecutionScope filterScope = FilterExecutionScope.Enter(spec.ActiveScopeProvider, _scopeFactory);
        IReadOnlyList<Type> filterTypes = spec.Kind == OutgoingDispatchKind.Publish
            ? _config.GlobalPublishFilterTypes
            : _config.GlobalSendFilterTypes;

        await ExecuteFiltersAsync(
            spec.Kind,
            filterScope.ServiceProvider,
            filterTypes,
            sendContext,
            async (ctx, ct) =>
            {
                RegisteredMessageType reg = _registry.Register(message.GetType());
                using Activity? activity = spec.StartProduceActivity
                    ? ServiceBrokerDiagnostics.StartClientProduceActivity(
                        spec.OperationType,
                        spec.ExplicitDestination ?? reg.PrimaryUrn,
                        ctx.MessageId,
                        reg.PrimaryUrn,
                        ctx.CorrelationId,
                        ctx.ConversationId)
                    : null;

                try
                {
                    MessageEnvelope envelope = EnvelopeFactory.Create(
                        message,
                        _registry,
                        _serializer,
                        _config.Options.ApplicationName,
                        destinationService: spec.DestinationService,
                        ctx,
                        _timeProvider,
                        messageKind: spec.MessageKind,
                        resolvedMessageType: reg);

                    ReadOnlyMemory<byte> bytes = _serializer.SerializeEnvelope(envelope);
                    activity?.SetTag(ServiceBrokerDiagnostics.Tags.MessagingMessageBodySize, bytes.Length);
                    var prepared = new PreparedOutgoingMessage(envelope, bytes, reg, ctx);
                    await dispatchTerminal(prepared, state, ct).ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not OutOfMemoryException)
                {
                    ServiceBrokerDiagnostics.RecordException(activity, ex);
                    throw;
                }
            },
            cancellationToken).ConfigureAwait(false);
    }

    private static Task ExecuteFiltersAsync(
        OutgoingDispatchKind kind,
        IServiceProvider serviceProvider,
        IReadOnlyList<Type> filterTypes,
        SendContext context,
        Func<SendContext, CancellationToken, Task> terminal,
        CancellationToken cancellationToken) =>
        kind == OutgoingDispatchKind.Publish
            ? FilterPipelineExecutor.ExecutePublishFiltersAsync(serviceProvider, filterTypes, context, terminal, cancellationToken)
            : FilterPipelineExecutor.ExecuteSendFiltersAsync(serviceProvider, filterTypes, context, terminal, cancellationToken);

    private sealed class ResultTerminalHolder<TResult>
    {
        public TResult? Value { get; set; }
        public bool Executed { get; set; }
    }
}
