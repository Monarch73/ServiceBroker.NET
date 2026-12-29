using ServiceBroker.Net.Outbox;

namespace ServiceBroker.Net.EntityFrameworkCore.Runtime;

internal static class OutboxDeliveryBatcher
{
    public static IReadOnlyList<IReadOnlyList<OutboxMessageRecord>> BuildChunks(
        IReadOnlyList<OutboxMessageRecord> messages,
        int maxBatchPayloadBytes)
    {
        ArgumentNullException.ThrowIfNull(messages);

        if (messages.Count == 0)
        {
            return [];
        }

        IReadOnlyList<OutboxMessageRecord> ordered = EnsureSortedBySequence(messages);
        int effectiveMaxBytes = maxBatchPayloadBytes <= 0 ? int.MaxValue : maxBatchPayloadBytes;

        var chunks = new List<IReadOnlyList<OutboxMessageRecord>>();
        var currentChunk = new List<OutboxMessageRecord>();
        OutboxOperationKind currentKind = ordered[0].OperationKind;
        string currentEndpoint = ordered[0].EndpointName;
        long currentBytes = 0;

        for (int i = 0; i < ordered.Count; i++)
        {
            OutboxMessageRecord message = ordered[i];
            int messageBytes = message.EnvelopeJsonUtf8.Length;
            bool isScheduled = message.ScheduledEnqueueTimeUtc is not null;

            if (isScheduled)
            {
                if (currentChunk.Count > 0)
                {
                    chunks.Add(currentChunk);
                    currentChunk = [];
                    currentBytes = 0;
                }

                chunks.Add([message]);
                if (i + 1 < ordered.Count)
                {
                    currentKind = ordered[i + 1].OperationKind;
                    currentEndpoint = ordered[i + 1].EndpointName;
                }

                continue;
            }

            bool differentSendEndpoint = message.OperationKind == OutboxOperationKind.Send
                && currentKind == OutboxOperationKind.Send
                && !string.Equals(message.EndpointName, currentEndpoint, StringComparison.OrdinalIgnoreCase);

            bool mustStartNewChunk = currentChunk.Count > 0
                && (message.OperationKind != currentKind
                    || differentSendEndpoint
                    || currentBytes + messageBytes > effectiveMaxBytes);

            if (mustStartNewChunk)
            {
                chunks.Add(currentChunk);
                currentChunk = [];
                currentKind = message.OperationKind;
                currentEndpoint = message.EndpointName;
                currentBytes = 0;
            }
            else if (currentChunk.Count == 0)
            {
                currentKind = message.OperationKind;
                currentEndpoint = message.EndpointName;
            }

            currentChunk.Add(message);
            currentBytes += messageBytes;
        }

        if (currentChunk.Count > 0)
        {
            chunks.Add(currentChunk);
        }

        return chunks;
    }

    private static IReadOnlyList<OutboxMessageRecord> EnsureSortedBySequence(IReadOnlyList<OutboxMessageRecord> messages)
    {
        for (int i = 1; i < messages.Count; i++)
        {
            if (messages[i].SequenceNumber < messages[i - 1].SequenceNumber)
            {
                var copy = new OutboxMessageRecord[messages.Count];
                for (int j = 0; j < messages.Count; j++)
                {
                    copy[j] = messages[j];
                }

                Array.Sort(copy, static (left, right) => left.SequenceNumber.CompareTo(right.SequenceNumber));
                return copy;
            }
        }

        return messages;
    }
}
