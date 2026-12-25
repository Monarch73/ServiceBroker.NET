using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Management;

/// <summary>
/// Pure, validated filter matcher for selective dead-letter queue Peek, Replay, and Purge operations.
/// All supplied attribute filters are combined with logical <c>AND</c>.
/// </summary>
public sealed class DeadLetterEntryFilter
{
    private readonly HashSet<Guid>? _messageIds;
    private readonly HashSet<DeadLetterQueueEntryKey>? _queueEntryKeys;

    private DeadLetterEntryFilter(
        HashSet<Guid>? messageIds,
        HashSet<DeadLetterQueueEntryKey>? queueEntryKeys,
        string? messageType,
        DeadLetterReason? reason,
        DateTimeOffset? olderThanUtc,
        DateTimeOffset? newerThanUtc,
        string? originalEndpoint)
    {
        _messageIds = messageIds;
        _queueEntryKeys = queueEntryKeys;
        MessageType = messageType;
        Reason = reason;
        OlderThanUtc = olderThanUtc;
        NewerThanUtc = newerThanUtc;
        OriginalEndpoint = originalEndpoint;
    }

    /// <summary>Gets the normalized trimmed <c>MessageType</c> filter, if any.</summary>
    public string? MessageType { get; }

    /// <summary>Gets the validated <see cref="DeadLetterReason"/> filter, if any.</summary>
    public DeadLetterReason? Reason { get; }

    /// <summary>Gets the inclusive upper timestamp bound (<c>DeadLetteredAt &lt;= OlderThanUtc</c>), if any.</summary>
    public DateTimeOffset? OlderThanUtc { get; }

    /// <summary>Gets the inclusive lower timestamp bound (<c>DeadLetteredAt &gt;= NewerThanUtc</c>), if any.</summary>
    public DateTimeOffset? NewerThanUtc { get; }

    /// <summary>Gets the validated lowercase <c>OriginalEndpoint</c> filter, if any.</summary>
    public string? OriginalEndpoint { get; }

    /// <summary>Gets a value indicating whether any explicit selection or attribute filter is active.</summary>
    public bool HasAnyFilter =>
        _messageIds is not null
        || _queueEntryKeys is not null
        || MessageType is not null
        || Reason.HasValue
        || OlderThanUtc.HasValue
        || NewerThanUtc.HasValue
        || OriginalEndpoint is not null;

    /// <summary>
    /// Gets a value indicating whether exact queue-entry key selection is active without <c>MessageIds</c>,
    /// allowing scan loops to terminate early once every unique key has been visited.
    /// </summary>
    public bool HasExactQueueKeySelection => _queueEntryKeys is not null && _messageIds is null;

    /// <summary>Gets the count of distinct requested <see cref="DeadLetterQueueEntryKey"/> entries.</summary>
    public int ExactQueueKeyCount => _queueEntryKeys?.Count ?? 0;

    /// <summary>
    /// Creates a validated filter for DLQ peek operations.
    /// </summary>
    public static DeadLetterEntryFilter CreateForPeek(DeadLetterPeekQuery? query)
    {
        if (query is null)
        {
            return new DeadLetterEntryFilter(
                messageIds: null,
                queueEntryKeys: null,
                messageType: null,
                reason: null,
                olderThanUtc: null,
                newerThanUtc: null,
                originalEndpoint: null);
        }

        return CreateCore(
            messageIds: null,
            queueEntryKeys: null,
            query.MessageType,
            query.Reason,
            query.OlderThanUtc,
            query.NewerThanUtc,
            query.OriginalEndpoint);
    }

    /// <summary>
    /// Creates a validated filter for selective DLQ replay operations.
    /// </summary>
    public static DeadLetterEntryFilter CreateForReplay(DeadLetterReplayRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);

        return CreateCore(
            request.MessageIds,
            queueEntryKeys: null,
            request.MessageType,
            request.Reason,
            request.OlderThanUtc,
            request.NewerThanUtc,
            request.OriginalEndpoint);
    }

    /// <summary>
    /// Creates a validated filter for selective DLQ purge operations.
    /// </summary>
    public static DeadLetterEntryFilter CreateForPurge(DeadLetterPurgeRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);

        return CreateCore(
            request.MessageIds,
            request.QueueEntryKeys,
            request.MessageType,
            request.Reason,
            request.OlderThanUtc,
            request.NewerThanUtc,
            request.OriginalEndpoint);
    }

    /// <summary>
    /// Returns <see langword="true"/> when <paramref name="key"/> is contained in the explicit <c>QueueEntryKeys</c> selection.
    /// </summary>
    public bool ContainsQueueEntryKey(DeadLetterQueueEntryKey key)
    {
        ArgumentNullException.ThrowIfNull(key);
        return _queueEntryKeys?.Contains(key) == true;
    }

    /// <summary>
    /// Evaluates whether a dead-letter entry matches the peek attribute filters.
    /// </summary>
    public bool MatchesPeek(DeadLetterEnvelope? dlqEnvelope, string dlqEndpointName) =>
        MatchesAttributes(dlqEnvelope, dlqEndpointName);

    /// <summary>
    /// Evaluates whether a dead-letter entry is eligible for replay under this filter.
    /// Corrupt/unparseable entries (<c>OriginalEnvelope == null</c>) never match replay.
    /// </summary>
    public bool MatchesReplay(DeadLetterEnvelope? dlqEnvelope, string dlqEndpointName)
    {
        if (dlqEnvelope?.OriginalEnvelope is null)
        {
            return false;
        }

        if (_messageIds is not null && !_messageIds.Contains(dlqEnvelope.OriginalEnvelope.MessageId))
        {
            return false;
        }

        return MatchesAttributes(dlqEnvelope, dlqEndpointName);
    }

    /// <summary>
    /// Evaluates whether a dead-letter entry matches the purge filter.
    /// When both <c>MessageIds</c> and <c>QueueEntryKeys</c> are supplied, they combine with <c>OR</c>,
    /// and the combined selection predicate is then <c>AND</c>-ed with all attribute filters.
    /// </summary>
    public bool MatchesPurge(
        DeadLetterQueueEntryKey entryKey,
        DeadLetterEnvelope? dlqEnvelope,
        string dlqEndpointName)
    {
        ArgumentNullException.ThrowIfNull(entryKey);

        if (_messageIds is not null || _queueEntryKeys is not null)
        {
            bool idMatched = _messageIds is not null
                && dlqEnvelope?.OriginalEnvelope is not null
                && _messageIds.Contains(dlqEnvelope.OriginalEnvelope.MessageId);
            bool keyMatched = _queueEntryKeys is not null && _queueEntryKeys.Contains(entryKey);

            if (!idMatched && !keyMatched)
            {
                return false;
            }
        }

        return MatchesAttributes(dlqEnvelope, dlqEndpointName);
    }

    private static DeadLetterEntryFilter CreateCore(
        IReadOnlyList<Guid>? messageIds,
        IReadOnlyList<DeadLetterQueueEntryKey>? queueEntryKeys,
        string? messageType,
        DeadLetterReason? reason,
        DateTimeOffset? olderThanUtc,
        DateTimeOffset? newerThanUtc,
        string? originalEndpoint)
    {
        HashSet<Guid>? validatedIds = ValidateMessageIds(messageIds);
        HashSet<DeadLetterQueueEntryKey>? validatedKeys = ValidateQueueEntryKeys(queueEntryKeys);

        if (reason.HasValue && !Enum.IsDefined(reason.Value))
        {
            throw new ManagementOperationValidationException(
                $"Invalid DeadLetterReason value '{reason.Value}'.");
        }

        if (newerThanUtc.HasValue && olderThanUtc.HasValue && newerThanUtc.Value > olderThanUtc.Value)
        {
            throw new ManagementOperationValidationException(
                "NewerThanUtc must be less than or equal to OlderThanUtc.");
        }

        string? normalizedMessageType = string.IsNullOrWhiteSpace(messageType)
            ? null
            : messageType.Trim();

        string? validatedOriginalEndpoint = null;
        if (originalEndpoint is not null)
        {
            string trimmedEndpoint = originalEndpoint.Trim();
            try
            {
                validatedOriginalEndpoint = SqlIdentifierValidator.ValidateEndpointName(trimmedEndpoint);
            }
            catch (ServiceBrokerConfigurationException ex)
            {
                throw new ManagementOperationValidationException(ex.Message);
            }
        }

        return new DeadLetterEntryFilter(
            validatedIds,
            validatedKeys,
            normalizedMessageType,
            reason,
            olderThanUtc,
            newerThanUtc,
            validatedOriginalEndpoint);
    }

    private static HashSet<Guid>? ValidateMessageIds(IReadOnlyList<Guid>? messageIds)
    {
        if (messageIds is null || messageIds.Count == 0)
        {
            return null;
        }

        var set = new HashSet<Guid>(messageIds.Count);
        foreach (Guid id in messageIds)
        {
            if (id == Guid.Empty)
            {
                throw new ManagementOperationValidationException("MessageIds must not contain Guid.Empty.");
            }

            set.Add(id);
        }

        return set;
    }

    private static HashSet<DeadLetterQueueEntryKey>? ValidateQueueEntryKeys(
        IReadOnlyList<DeadLetterQueueEntryKey>? queueEntryKeys)
    {
        if (queueEntryKeys is null || queueEntryKeys.Count == 0)
        {
            return null;
        }

        var set = new HashSet<DeadLetterQueueEntryKey>(queueEntryKeys.Count);
        foreach (DeadLetterQueueEntryKey key in queueEntryKeys)
        {
            if (key is null)
            {
                throw new ManagementOperationValidationException("QueueEntryKeys must not contain null entries.");
            }

            if (key.ConversationHandle == Guid.Empty)
            {
                throw new ManagementOperationValidationException(
                    "QueueEntryKeys ConversationHandle must not be Guid.Empty.");
            }

            if (key.MessageSequenceNumber < 0)
            {
                throw new ManagementOperationValidationException(
                    "QueueEntryKeys MessageSequenceNumber must be non-negative.");
            }

            set.Add(key);
        }

        return set;
    }

    private bool MatchesAttributes(DeadLetterEnvelope? dlqEnvelope, string dlqEndpointName)
    {
        if (MessageType is not null && !MatchesMessageType(dlqEnvelope))
        {
            return false;
        }

        if (Reason.HasValue)
        {
            DeadLetterReason effectiveReason = dlqEnvelope?.Reason ?? DeadLetterReason.DeserializationFailed;
            if (effectiveReason != Reason.Value)
            {
                return false;
            }
        }

        if (OlderThanUtc.HasValue && (dlqEnvelope is null || dlqEnvelope.DeadLetteredAt > OlderThanUtc.Value))
        {
            return false;
        }

        if (NewerThanUtc.HasValue && (dlqEnvelope is null || dlqEnvelope.DeadLetteredAt < NewerThanUtc.Value))
        {
            return false;
        }

        if (OriginalEndpoint is not null)
        {
            string effectiveEndpoint = !string.IsNullOrWhiteSpace(dlqEnvelope?.OriginalEndpoint)
                ? dlqEnvelope.OriginalEndpoint
                : dlqEndpointName;

            if (!string.Equals(effectiveEndpoint, OriginalEndpoint, StringComparison.OrdinalIgnoreCase))
            {
                return false;
            }
        }

        return true;
    }

    private bool MatchesMessageType(DeadLetterEnvelope? dlqEnvelope)
    {
        MessageEnvelope? original = dlqEnvelope?.OriginalEnvelope;
        if (original is null)
        {
            return false;
        }

        if (string.Equals(original.MessageType, MessageType, StringComparison.OrdinalIgnoreCase))
        {
            return true;
        }

        if (original.MessageTypes is { Count: > 0 } types)
        {
            for (int i = 0; i < types.Count; i++)
            {
                if (string.Equals(types[i], MessageType, StringComparison.OrdinalIgnoreCase))
                {
                    return true;
                }
            }
        }

        return false;
    }
}
