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
/// <c>OutgoingMessageDispatcher</c>, <c>GrpcSendEndpoint</c>, <c>ClientConsumeContext&lt;T&gt;</c>,
/// <c>BufferedSendEndpoint</c>, and <c>ClientRequestClient&lt;T&gt;</c>.
/// </summary>
internal static class OutgoingMessagePipeline
{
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

    public static async Task ExecuteSingleAsync<TMessage>(
        TMessage message,
        SendContext sendContext,
        bool isPublish,
        string operationType,
        string? explicitDestination,
        string? destinationService,
        string? messageKind,
        bool startProduceActivity,
        IServiceProvider? activeScopeProvider,
        IServiceScopeFactory? scopeFactory,
        ClientConfigurationSnapshot config,
        MessageTypeRegistry registry,
        IMessageSerializer serializer,
        TimeProvider timeProvider,
        Func<MessageEnvelope, ReadOnlyMemory<byte>, RegisteredMessageType, SendContext, CancellationToken, Task> dispatchTerminal,
        CancellationToken cancellationToken)
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(sendContext);
        ArgumentNullException.ThrowIfNull(dispatchTerminal);

        await using FilterExecutionScope filterScope = EnterScope(activeScopeProvider, scopeFactory);
        IReadOnlyList<Type> filterTypes = isPublish
            ? config.GlobalPublishFilterTypes
            : config.GlobalSendFilterTypes;

        await ExecuteFiltersAsync(
            isPublish,
            filterScope.ServiceProvider,
            filterTypes,
            sendContext,
            async (ctx, ct) =>
            {
                RegisteredMessageType reg = registry.Register(message.GetType());
                using Activity? activity = startProduceActivity
                    ? ServiceBrokerDiagnostics.StartClientProduceActivity(
                        operationType,
                        explicitDestination ?? reg.PrimaryUrn,
                        ctx.MessageId,
                        reg.PrimaryUrn,
                        ctx.CorrelationId,
                        ctx.ConversationId)
                    : null;

                try
                {
                    MessageEnvelope envelope = EnvelopeFactory.Create(
                        message,
                        registry,
                        serializer,
                        config.Options.ApplicationName,
                        destinationService: destinationService,
                        ctx,
                        timeProvider,
                        messageKind: messageKind,
                        resolvedMessageType: reg);

                    ReadOnlyMemory<byte> bytes = serializer.SerializeEnvelope(envelope);
                    activity?.SetTag(ServiceBrokerDiagnostics.Tags.MessagingMessageBodySize, bytes.Length);
                    await dispatchTerminal(envelope, bytes, reg, ctx, ct).ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not OutOfMemoryException)
                {
                    ServiceBrokerDiagnostics.RecordException(activity, ex);
                    throw;
                }
            },
            cancellationToken).ConfigureAwait(false);
    }

    public static async Task ExecuteBatchAsync<TMessage>(
        IEnumerable<TMessage> messages,
        Func<TMessage, SendContext> createContext,
        bool isPublish,
        string operationType,
        string endpointName,
        IServiceProvider? activeScopeProvider,
        IServiceScopeFactory scopeFactory,
        ClientConfigurationSnapshot config,
        MessageTypeRegistry registry,
        IMessageSerializer serializer,
        TimeProvider timeProvider,
        Func<IReadOnlyList<OutgoingTransportMessage>, IReadOnlyList<string>, CancellationToken, Task> sendBatchTransportAsync,
        CancellationToken cancellationToken)
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(messages);
        ArgumentNullException.ThrowIfNull(createContext);
        ArgumentNullException.ThrowIfNull(sendBatchTransportAsync);

        var outgoing = new List<OutgoingTransportMessage>();
        var envelopeMessageTypes = new List<string>();
        long totalBytes = 0;

        Activity? batchActivity = null;
        FilterExecutionScope? filterScope = null;
        IServiceProvider? resolvedServiceProvider = null;

        try
        {
            IReadOnlyList<Type> filterTypes = isPublish
                ? config.GlobalPublishFilterTypes
                : config.GlobalSendFilterTypes;

            foreach (TMessage message in messages)
            {
                ArgumentNullException.ThrowIfNull(message);

                if (resolvedServiceProvider is null)
                {
                    FilterExecutionScope entered = FilterExecutionScope.Enter(activeScopeProvider, scopeFactory);
                    filterScope = entered;
                    resolvedServiceProvider = entered.ServiceProvider;

                    Type batchContractType = typeof(TMessage) == typeof(object)
                        ? message.GetType()
                        : typeof(TMessage);
                    RegisteredMessageType batchReg = registry.Register(batchContractType);
                    string batchDestination = isPublish ? batchReg.PrimaryUrn : endpointName;
                    batchActivity = ServiceBrokerDiagnostics.StartClientProduceActivity(
                        operationType,
                        batchDestination,
                        Guid.CreateVersion7(),
                        batchReg.PrimaryUrn);
                }

                SendContext sendContext = createContext(message);

                await ExecuteFiltersAsync(
                    isPublish,
                    resolvedServiceProvider,
                    filterTypes,
                    sendContext,
                    (ctx, _) =>
                    {
                        MessageEnvelope envelope = EnvelopeFactory.Create(
                            message,
                            registry,
                            serializer,
                            config.Options.ApplicationName,
                            destinationService: null,
                            ctx,
                            timeProvider);

                        ReadOnlyMemory<byte> bytes = serializer.SerializeEnvelope(envelope);
                        totalBytes += bytes.Length;
                        if (totalBytes > config.Options.MaxBatchPayloadBytes)
                        {
                            throw new MessageTooLargeException(
                                totalBytes > int.MaxValue ? int.MaxValue : (int)totalBytes,
                                config.Options.MaxBatchPayloadBytes);
                        }

                        outgoing.Add(new OutgoingTransportMessage(
                            isPublish ? string.Empty : endpointName,
                            ctx.PartitionKey,
                            envelope.MessageTypes,
                            bytes));
                        envelopeMessageTypes.Add(envelope.MessageType);
                        return Task.CompletedTask;
                    },
                    cancellationToken).ConfigureAwait(false);
            }

            if (outgoing.Count > 0)
            {
                batchActivity?.SetTag(ServiceBrokerDiagnostics.Tags.MessagingMessageBodySize, totalBytes);
                batchActivity?.SetTag(ServiceBrokerDiagnostics.Tags.MessagingBatchMessageCount, outgoing.Count);
                await sendBatchTransportAsync(outgoing, envelopeMessageTypes, cancellationToken).ConfigureAwait(false);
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

    private static FilterExecutionScope EnterScope(IServiceProvider? activeScopeProvider, IServiceScopeFactory? scopeFactory)
    {
        if (activeScopeProvider is not null)
        {
            return new FilterExecutionScope(activeScopeProvider, ownedScope: null);
        }

        ArgumentNullException.ThrowIfNull(scopeFactory);
        return FilterExecutionScope.Enter(activeScopeProvider: null, scopeFactory);
    }

    private static Task ExecuteFiltersAsync(
        bool isPublish,
        IServiceProvider serviceProvider,
        IReadOnlyList<Type> filterTypes,
        SendContext context,
        Func<SendContext, CancellationToken, Task> terminal,
        CancellationToken cancellationToken) =>
        isPublish
            ? FilterPipelineExecutor.ExecutePublishFiltersAsync(serviceProvider, filterTypes, context, terminal, cancellationToken)
            : FilterPipelineExecutor.ExecuteSendFiltersAsync(serviceProvider, filterTypes, context, terminal, cancellationToken);
}
