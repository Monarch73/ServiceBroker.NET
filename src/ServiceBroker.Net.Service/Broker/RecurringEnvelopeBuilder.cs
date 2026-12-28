using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Builds fresh per-firing <see cref="MessageEnvelope"/> payloads from a persisted recurring schedule template,
/// assigning a fresh UUIDv7 identifier, fresh timestamps, bounded TTL expiration, and recurring metadata headers.
/// </summary>
internal static class RecurringEnvelopeBuilder
{
    /// <summary>
    /// Clones <paramref name="template"/> for a single recurring firing and serializes it to UTF-8 JSON bytes.
    /// </summary>
    public static (Guid MessageId, MessageEnvelope Envelope, ReadOnlyMemory<byte> EnvelopeJsonUtf8) Build(
        MessageEnvelope template,
        string scheduleKey,
        ScheduledMessageOperationKind operationKind,
        string? partitionKey,
        long? timeToLiveMs,
        DateTimeOffset fireTimeUtc,
        IMessageSerializer serializer)
    {
        ArgumentNullException.ThrowIfNull(template);
        ArgumentException.ThrowIfNullOrWhiteSpace(scheduleKey);
        ArgumentNullException.ThrowIfNull(serializer);

        DateTimeOffset normalizedFireUtc = fireTimeUtc.ToUniversalTime();
        Guid newMessageId = Guid.CreateVersion7();
        DateTimeOffset? expiresAt = timeToLiveMs is > 0
            ? normalizedFireUtc.AddMilliseconds(timeToLiveMs.Value)
            : null;

        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (template.Headers is not null)
        {
            foreach (KeyValuePair<string, string> entry in template.Headers)
            {
                headers[entry.Key] = entry.Value;
            }
        }

        // Never replay stale template trace headers across recurring firings.
        headers.Remove(ServiceBrokerHeaders.TraceParent);
        headers.Remove(ServiceBrokerHeaders.TraceState);
        ServiceBrokerDiagnostics.InjectTraceContext(headers);

        headers[ServiceBrokerHeaders.RecurringScheduleKey] = scheduleKey;
        headers[ServiceBrokerHeaders.RecurringFireTimeUtc] = normalizedFireUtc.ToString("O");
        headers[ServiceBrokerHeaders.MessageKind] = operationKind == ScheduledMessageOperationKind.Send
            ? ServiceBrokerHeaders.MessageKinds.Command
            : ServiceBrokerHeaders.MessageKinds.Event;

        if (!string.IsNullOrWhiteSpace(partitionKey))
        {
            headers[ServiceBrokerHeaders.PartitionKey] = partitionKey;
        }
        else
        {
            headers.Remove(ServiceBrokerHeaders.PartitionKey);
        }

        MessageEnvelope envelope = template with
        {
            MessageId = newMessageId,
            CorrelationId = newMessageId,
            CausationId = null,
            ConversationId = null,
            SentAt = normalizedFireUtc,
            ExpiresAt = expiresAt,
            Headers = headers,
        };

        // Updating a schedule can replace its headers, which must not hide the template's routing key from consumers.
        if (!string.IsNullOrEmpty(template.RoutingKey))
        {
            envelope = EnvelopeRoutingKeyReconciler.ApplyRoutingKey(envelope, template.RoutingKey);
        }

        return (newMessageId, envelope, serializer.SerializeEnvelope(envelope));
    }
}
