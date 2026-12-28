using System.Collections.Concurrent;
using System.Reflection;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Resilience;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Builds sanitized, trace-linked <see cref="Fault{TMessage}"/> outgoing publish payloads for terminal
/// <see cref="DeadLetterReason"/> failures while enforcing client-side fault-of-fault suppression.
/// </summary>
internal sealed partial class FaultEventFactory
{
    private const int MaxExceptionDepth = 16;

    private delegate Task<IReadOnlyList<OutgoingTransportMessage>?> BuildFaultDelegate(
        FaultEventFactory factory,
        string endpointName,
        MessageEnvelope envelope,
        object payload,
        Exception exception,
        CancellationToken cancellationToken);

    private static readonly ConcurrentDictionary<Type, BuildFaultDelegate> BuildDelegateCache = new();

    private static readonly MethodInfo BuildFaultTypedMethod =
        typeof(FaultEventFactory).GetMethod(nameof(BuildFaultTypedAsync), BindingFlags.Instance | BindingFlags.NonPublic)!;

    private readonly ClientConfigurationSnapshot _config;
    private readonly MessageTypeRegistry _registry;
    private readonly IMessageSerializer _serializer;
    private readonly ILogger<FaultEventFactory> _logger;
    private readonly TimeProvider _timeProvider;
    private readonly BrokerObserverHub? _observerHub;

    public FaultEventFactory(
        ClientConfigurationSnapshot config,
        MessageTypeRegistry registry,
        IMessageSerializer serializer,
        ILogger<FaultEventFactory> logger,
        TimeProvider? timeProvider = null,
        BrokerObserverHub? observerHub = null)
    {
        ArgumentNullException.ThrowIfNull(config);
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentNullException.ThrowIfNull(logger);

        _config = config;
        _registry = registry;
        _serializer = serializer;
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _observerHub = observerHub;
    }

    /// <summary>
    /// Attempts to build a single <see cref="Fault{TMessage}"/> outgoing publish payload for a terminal consumer failure.
    /// Returns <see langword="null"/> when fault-of-fault suppression triggers, payload is unavailable,
    /// or serialization/size limits fail (after logging and notifying publish observers).
    /// </summary>
    public Task<IReadOnlyList<OutgoingTransportMessage>?> TryCreateFaultPublishesAsync(
        string endpointName,
        MessageEnvelope envelope,
        object? payload,
        Type? payloadType,
        Exception exception,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        ArgumentNullException.ThrowIfNull(envelope);
        ArgumentNullException.ThrowIfNull(exception);

        if (ShouldSuppressFaultOfFault(envelope, payload, payloadType))
        {
            LogFaultOfFaultSuppressed(_logger, endpointName, envelope.MessageId, envelope.MessageType);
            return Task.FromResult<IReadOnlyList<OutgoingTransportMessage>?>(null);
        }

        if (payload is null || payloadType is null)
        {
            return Task.FromResult<IReadOnlyList<OutgoingTransportMessage>?>(null);
        }

        BuildFaultDelegate builder = BuildDelegateCache.GetOrAdd(
            payloadType,
            static type => BuildFaultTypedMethod.MakeGenericMethod(type).CreateDelegate<BuildFaultDelegate>());

        return builder(this, endpointName, envelope, payload, exception, cancellationToken);
    }

    private static bool ShouldSuppressFaultOfFault(MessageEnvelope envelope, object? payload, Type? payloadType)
    {
        // Layer 2: CLR type check
        if (payload is Fault || (payloadType is not null && DefaultMessageTypeNameFormatter.IsFaultMessageType(payloadType)))
        {
            return true;
        }

        // Layers 3 & 4: Wire URN hierarchy and sb-message-kind="fault" header checks
        return DefaultMessageTypeNameFormatter.IsFaultEnvelope(envelope);
    }

    private async Task<IReadOnlyList<OutgoingTransportMessage>?> BuildFaultTypedAsync<TMessage>(
        string endpointName,
        MessageEnvelope originalEnvelope,
        object payload,
        Exception exception,
        CancellationToken cancellationToken)
        where TMessage : class
    {
        Guid faultId = Guid.CreateVersion7();
        DateTimeOffset now = _timeProvider.GetUtcNow();
        IReadOnlyList<string> faultedMessageTypes = originalEnvelope.MessageTypes.Count > 0
            ? originalEnvelope.MessageTypes
            : [originalEnvelope.MessageType];

        var faultEvent = new Fault<TMessage>
        {
            FaultId = faultId,
            FaultedMessageId = originalEnvelope.MessageId,
            Timestamp = now,
            FaultedMessageTypes = faultedMessageTypes,
            Exceptions = FlattenExceptions(exception, _config.Options.IncludeStackTraceInDeadLetters),
            Host = new FaultHostInfo(
                Environment.MachineName,
                _config.Options.ApplicationName,
                _config.Options.ClientInstanceId,
                endpointName),
            Message = (TMessage)payload,
        };

        string? partitionKey = originalEnvelope.Headers.TryGetValue(ServiceBrokerHeaders.PartitionKey, out string? pk)
            && !string.IsNullOrWhiteSpace(pk)
                ? pk
                : null;

        var publishContext = new PublishContext<Fault<TMessage>>(faultEvent)
        {
            MessageId = faultId,
            CorrelationId = originalEnvelope.CorrelationId ?? originalEnvelope.MessageId,
            CausationId = originalEnvelope.MessageId,
            ConversationId = originalEnvelope.ConversationId,
            PartitionKey = partitionKey,
        };

        if (_observerHub is { HasPublishObservers: true } preHub)
        {
            await preHub.PrePublishAsync(publishContext, cancellationToken).ConfigureAwait(false);
        }

        try
        {
            IReadOnlyList<string> faultMessageTypes = DefaultMessageTypeNameFormatter.DeriveFaultMessageTypes(faultedMessageTypes);
            string faultPrimaryUrn = faultMessageTypes[0];
            RegisteredMessageType registration = _registry.Register<Fault<TMessage>>();

            var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                [ServiceBrokerHeaders.MessageKind] = ServiceBrokerHeaders.MessageKinds.Fault,
                [ServiceBrokerHeaders.OriginalMessageId] = originalEnvelope.MessageId.ToString("D"),
                [ServiceBrokerHeaders.OriginalEndpoint] = endpointName,
            };

            if (partitionKey is not null)
            {
                headers[ServiceBrokerHeaders.PartitionKey] = partitionKey;
            }

            if (AlternateRoutingHops.ExtractPropagatedHops(originalEnvelope.Headers) is { } alternateHops)
            {
                headers[ServiceBrokerHeaders.AlternateHops] = alternateHops;
            }

            if (originalEnvelope.Headers.TryGetValue(ServiceBrokerHeaders.TraceParent, out string? traceParent)
                && !string.IsNullOrWhiteSpace(traceParent))
            {
                headers[ServiceBrokerHeaders.TraceParent] = traceParent;
                if (originalEnvelope.Headers.TryGetValue(ServiceBrokerHeaders.TraceState, out string? traceState)
                    && !string.IsNullOrWhiteSpace(traceState))
                {
                    headers[ServiceBrokerHeaders.TraceState] = traceState;
                }
            }
            else
            {
                ServiceBrokerDiagnostics.InjectTraceContext(headers);
            }

            // Attach reserved sb-* headers directly on the envelope so user header validation remains intact.
            var faultEnvelope = new MessageEnvelope
            {
                EnvelopeVersion = MessageEnvelope.CurrentVersion,
                MessageId = faultId,
                MessageType = faultPrimaryUrn,
                MessageTypes = faultMessageTypes,
                SchemaVersion = registration.SchemaVersion,
                CorrelationId = publishContext.CorrelationId,
                CausationId = publishContext.CausationId,
                ConversationId = publishContext.ConversationId,
                SentAt = now,
                SourceService = _config.Options.ApplicationName,
                ContentType = _serializer.ContentType,
                Headers = headers,
                Payload = _serializer.SerializePayload(faultEvent, typeof(Fault<TMessage>)),
            };

            ReadOnlyMemory<byte> bytes = _serializer.SerializeEnvelope(faultEnvelope);
            if (bytes.Length > _config.Options.MaxMessageSizeBytes)
            {
                throw new MessageTooLargeException(bytes.Length, _config.Options.MaxMessageSizeBytes);
            }

            if (_observerHub is { HasPublishObservers: true } postHub)
            {
                await postHub.PostPublishAsync(publishContext, cancellationToken).ConfigureAwait(false);
            }

            return
            [
                new OutgoingTransportMessage(
                    EndpointName: string.Empty,
                    PartitionKey: partitionKey,
                    MessageTypes: faultMessageTypes,
                    EnvelopeJsonUtf8: bytes),
            ];
        }
        catch (Exception ex) when (ex is MessageTooLargeException or MessageSerializationException or ServiceBrokerConfigurationException)
        {
            LogFaultEventBuildFailed(
                _logger,
                endpointName,
                originalEnvelope.MessageId,
                ex.GetType().Name,
                SensitiveDataRedactor.ScrubSecrets(ex.Message));

            if (_observerHub is { HasPublishObservers: true } faultHub)
            {
                await faultHub.PublishFaultAsync(publishContext, ex, cancellationToken).ConfigureAwait(false);
            }

            return null;
        }
    }

    private static List<FaultExceptionInfo> FlattenExceptions(Exception root, bool includeStackTrace)
    {
        var results = new List<FaultExceptionInfo>();
        var visited = new HashSet<Exception>(ReferenceEqualityComparer.Instance);
        var stack = new Stack<(Exception Exception, int Depth)>();
        stack.Push((root, 0));

        while (stack.Count > 0)
        {
            (Exception current, int depth) = stack.Pop();
            if (!visited.Add(current))
            {
                continue;
            }

            string? stackTrace = includeStackTrace && current.StackTrace is not null
                ? SensitiveDataRedactor.ScrubSecrets(current.StackTrace)
                : null;

            results.Add(new FaultExceptionInfo(
                ExceptionType: current.GetType().FullName ?? current.GetType().Name,
                Message: DeliverySettlementFactory.FormatFaultMessage(current.Message),
                StackTrace: stackTrace,
                Source: current.Source));

            if (depth + 1 >= MaxExceptionDepth)
            {
                continue;
            }

            if (current is AggregateException aggregate && aggregate.InnerExceptions.Count > 0)
            {
                for (int i = aggregate.InnerExceptions.Count - 1; i >= 0; i--)
                {
                    stack.Push((aggregate.InnerExceptions[i], depth + 1));
                }
            }
            else if (current.InnerException is { } inner)
            {
                stack.Push((inner, depth + 1));
            }
        }

        return results;
    }

    [LoggerMessage(
        EventId = ClientLogEventIds.FaultEventBuildFailed,
        EventName = "FaultEventBuildFailed",
        Level = LogLevel.Warning,
        Message = "Failed to build Fault<T> event for message {MessageId} on endpoint '{EndpointName}' ({ExceptionType}: {ExceptionMessage}); continuing with dead-letter settlement.")]
    private static partial void LogFaultEventBuildFailed(
        ILogger logger,
        string endpointName,
        Guid messageId,
        string exceptionType,
        string exceptionMessage);

    [LoggerMessage(
        EventId = ClientLogEventIds.FaultOfFaultSuppressed,
        EventName = "FaultOfFaultSuppressed",
        Level = LogLevel.Debug,
        Message = "Suppressed Fault<Fault<T>> emission for fault message {MessageId} of type '{MessageType}' on endpoint '{EndpointName}'.")]
    private static partial void LogFaultOfFaultSuppressed(
        ILogger logger,
        string endpointName,
        Guid messageId,
        string messageType);
}
