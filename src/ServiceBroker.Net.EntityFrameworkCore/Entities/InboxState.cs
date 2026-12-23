namespace ServiceBroker.Net.EntityFrameworkCore.Entities;

/// <summary>
/// EF Core persistence entity tracking processed incoming messages per receive endpoint for consumer deduplication.
/// Timestamp columns use UTC <see cref="DateTime"/> values for native cross-provider LINQ translation.
/// </summary>
public sealed class InboxState
{
    /// <summary>Gets or sets the storage-assigned primary key.</summary>
    public long Id { get; set; }

    /// <summary>Gets or sets the unique incoming message identifier.</summary>
    public Guid MessageId { get; set; }

    /// <summary>Gets or sets the receive endpoint name scoped to this deduplication record.</summary>
    public string EndpointName { get; set; } = string.Empty;

    /// <summary>Gets or sets the UTC timestamp when the message was first received.</summary>
    public DateTime ReceivedAtUtc { get; set; }

    /// <summary>Gets or sets the UTC timestamp when consumer execution committed, or <see langword="null"/> while in progress.</summary>
    public DateTime? ProcessedAtUtc { get; set; }

    /// <summary>Gets or sets the optional lock identifier held during processing.</summary>
    public Guid? LockId { get; set; }

    /// <summary>Gets or sets the optimistic concurrency token updated on state transitions.</summary>
    public Guid ConcurrencyToken { get; set; }
}
