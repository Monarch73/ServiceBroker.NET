using System.Globalization;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

internal static class EnvelopeFactory
{
    public static MessageEnvelope Create<TMessage>(
        TMessage message,
        MessageTypeRegistry registry,
        IMessageSerializer serializer,
        string sourceService,
        string? destinationService,
        SendContext context,
        TimeProvider timeProvider,
        string? messageKind = null,
        RegisteredMessageType? resolvedMessageType = null,
        string? alternateHops = null) where TMessage : class
    {
        RegisteredMessageType reg = resolvedMessageType ?? registry.Register(message.GetType());
        DateTimeOffset now = timeProvider.GetUtcNow();
        Guid messageId = context.MessageId != Guid.Empty ? context.MessageId : Guid.CreateVersion7();

        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (KeyValuePair<string, string> kvp in context.Headers)
        {
            if (string.IsNullOrWhiteSpace(kvp.Key))
            {
                throw new ServiceBrokerConfigurationException("Message header keys must be non-empty.");
            }

            if (kvp.Key.StartsWith(ServiceBrokerHeaders.ReservedPrefix, StringComparison.OrdinalIgnoreCase))
            {
                throw new ServiceBrokerConfigurationException(
                    $"Header '{kvp.Key}' uses the reserved '{ServiceBrokerHeaders.ReservedPrefix}' prefix and cannot be set by user code (SPEC-05 Section 4).");
            }

            headers[kvp.Key] = kvp.Value;
        }

        string? routingKey = RoutingKeyValidator.ValidateOptionalRoutingKey(context.RoutingKey);
        if (routingKey is not null)
        {
            headers[ServiceBrokerHeaders.RoutingKey] = routingKey;
        }

        if (!string.IsNullOrWhiteSpace(alternateHops))
        {
            headers[ServiceBrokerHeaders.AlternateHops] = alternateHops;
        }

        if (!string.IsNullOrWhiteSpace(messageKind))
        {
            headers[ServiceBrokerHeaders.MessageKind] = messageKind;
        }

        if (!string.IsNullOrWhiteSpace(context.PartitionKey))
        {
            headers[ServiceBrokerHeaders.PartitionKey] = context.PartitionKey;
        }

        if (!headers.ContainsKey(ServiceBrokerHeaders.TraceParent))
        {
            ServiceBrokerDiagnostics.InjectTraceContext(headers);
        }

        DateTimeOffset effectiveEnqueueTime = context.ScheduledEnqueueTime is { } scheduled && scheduled.ToUniversalTime() > now
            ? scheduled.ToUniversalTime()
            : now;

        if (effectiveEnqueueTime > now)
        {
            headers[ServiceBrokerHeaders.ScheduledEnqueueTime] = effectiveEnqueueTime.ToString("O", CultureInfo.InvariantCulture);
        }

        return new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = messageId,
            MessageType = reg.PrimaryUrn,
            MessageTypes = reg.MessageTypes,
            SchemaVersion = reg.SchemaVersion,
            CorrelationId = context.CorrelationId ?? messageId,
            CausationId = context.CausationId,
            ConversationId = context.ConversationId,
            SentAt = now,
            ExpiresAt = context.TimeToLive is { } ttl ? effectiveEnqueueTime.Add(ttl) : null,
            SourceService = sourceService,
            DestinationService = destinationService,
            RoutingKey = routingKey,
            ContentType = serializer.ContentType,
            Headers = headers,
            Payload = serializer.SerializePayload(message, message.GetType()),
        };
    }
}
