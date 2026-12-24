using Microsoft.EntityFrameworkCore;
using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.Outbox;

namespace ServiceBroker.Net.EntityFrameworkCore.Runtime;

/// <summary>
/// <see cref="IBrokerOutgoingSink"/> translating pre-serialized outgoing envelopes into
/// <see cref="OutboxMessageRecord"/> entries and enqueueing them in <see cref="IOutboxMessageBuffer"/>.
/// </summary>
/// <typeparam name="TDbContext">The application <see cref="DbContext"/> type.</typeparam>
public sealed class EfCoreBrokerOutgoingSink<TDbContext> : IBrokerOutgoingSink
    where TDbContext : DbContext
{
    private readonly IOutboxMessageBuffer _buffer;
    private readonly Guid? _outboxId;
    private readonly Guid? _inboxMessageId;
    private readonly string? _inboxEndpointName;
    private int _capturedCount;

    /// <summary>
    /// Initializes a new instance of the <see cref="EfCoreBrokerOutgoingSink{TDbContext}"/> class.
    /// </summary>
    /// <param name="buffer">The scoped outbox message buffer.</param>
    /// <param name="outboxId">Optional Bus Outbox unit-of-work identifier.</param>
    /// <param name="inboxMessageId">Optional source incoming message identifier when capturing inside a consumer inbox.</param>
    /// <param name="inboxEndpointName">Optional source receive endpoint name when capturing inside a consumer inbox.</param>
    public EfCoreBrokerOutgoingSink(
        IOutboxMessageBuffer buffer,
        Guid? outboxId = null,
        Guid? inboxMessageId = null,
        string? inboxEndpointName = null)
    {
        ArgumentNullException.ThrowIfNull(buffer);

        _buffer = buffer;
        _outboxId = outboxId;
        _inboxMessageId = inboxMessageId;
        _inboxEndpointName = inboxEndpointName;
    }

    /// <summary>
    /// Gets the number of outgoing envelopes captured by this sink instance.
    /// </summary>
    public int CapturedCount => Volatile.Read(ref _capturedCount);

    /// <inheritdoc />
    public async ValueTask CaptureAsync(PreparedOutgoingEnvelope envelope, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(envelope);

        OutboxOperationKind operationKind = envelope.OperationKind switch
        {
            BrokerOutgoingOperationKind.Send => OutboxOperationKind.Send,
            BrokerOutgoingOperationKind.Publish => OutboxOperationKind.Publish,
            _ => throw new ArgumentOutOfRangeException(
                nameof(envelope),
                envelope.OperationKind,
                $"Unsupported outgoing operation kind '{envelope.OperationKind}'."),
        };

        var record = new OutboxMessageRecord(
            SequenceNumber: 0,
            MessageId: envelope.MessageId,
            OutboxId: _outboxId,
            InboxMessageId: _inboxMessageId,
            InboxEndpointName: _inboxEndpointName,
            OperationKind: operationKind,
            EndpointName: envelope.EndpointName,
            PartitionKey: envelope.PartitionKey,
            PrimaryMessageType: envelope.PrimaryMessageType,
            MessageTypes: envelope.MessageTypes,
            EnvelopeJsonUtf8: envelope.EnvelopeJsonUtf8,
            CreatedAtUtc: envelope.CreatedAtUtc.ToUniversalTime(),
            TraceParent: envelope.TraceParent,
            TraceState: envelope.TraceState,
            ScheduleTokenId: envelope.ScheduleTokenId,
            ScheduledEnqueueTimeUtc: envelope.ScheduledEnqueueTimeUtc?.ToUniversalTime());

        await _buffer.EnqueueAsync(record, cancellationToken).ConfigureAwait(false);
        Interlocked.Increment(ref _capturedCount);
    }

    /// <inheritdoc />
    public bool TryRemoveScheduled(Guid tokenId) => _buffer.TryRemoveScheduled(tokenId);
}
