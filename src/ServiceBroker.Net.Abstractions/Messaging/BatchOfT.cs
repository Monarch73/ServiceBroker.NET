using System.Collections;

namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Represents an immutable, ordered batch of consumed messages delivered together to <c>IConsumer&lt;Batch&lt;TMessage&gt;&gt;</c>.
/// </summary>
/// <typeparam name="TMessage">The deserialized payload contract type of each message in the batch.</typeparam>
public sealed class Batch<TMessage> : IReadOnlyList<ConsumeContext<TMessage>>
    where TMessage : class
{
    private readonly ConsumeContext<TMessage>[] _items;

    /// <summary>
    /// Initializes a new instance of the <see cref="Batch{TMessage}"/> class.
    /// </summary>
    /// <param name="items">The non-empty ordered sequence of consumed message contexts in this batch.</param>
    /// <param name="firstMessageReceived">The UTC timestamp when the first message in this batch was received.</param>
    /// <param name="lastMessageReceived">The UTC timestamp when the last message in this batch was received.</param>
    /// <param name="mode">The reason this batch was flushed for consumer execution.</param>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="items"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">Thrown when <paramref name="items"/> is empty or contains a <see langword="null"/> element.</exception>
    public Batch(
        IReadOnlyList<ConsumeContext<TMessage>> items,
        DateTimeOffset firstMessageReceived,
        DateTimeOffset lastMessageReceived,
        BatchCompletionMode mode)
    {
        ArgumentNullException.ThrowIfNull(items);

        if (items.Count == 0)
        {
            throw new ArgumentException("A batch must contain at least one message.", nameof(items));
        }

        ConsumeContext<TMessage>[] copy = new ConsumeContext<TMessage>[items.Count];
        for (int i = 0; i < items.Count; i++)
        {
            copy[i] = items[i]
                ?? throw new ArgumentException($"Batch item at index {i} must not be null.", nameof(items));
        }

        _items = copy;
        FirstMessageReceived = firstMessageReceived;
        LastMessageReceived = lastMessageReceived;
        Mode = mode;
    }

    /// <summary>Gets the UTC timestamp when the first message in this batch was received.</summary>
    public DateTimeOffset FirstMessageReceived { get; }

    /// <summary>Gets the UTC timestamp when the last message in this batch was received.</summary>
    public DateTimeOffset LastMessageReceived { get; }

    /// <summary>Gets the reason this batch was flushed for consumer execution.</summary>
    public BatchCompletionMode Mode { get; }

    /// <summary>Gets the number of messages in this batch.</summary>
    public int Count => _items.Length;

    /// <summary>Gets the message context at the specified zero-based <paramref name="index"/>.</summary>
    /// <param name="index">The zero-based index of the message context to retrieve.</param>
    /// <returns>The <see cref="ConsumeContext{TMessage}"/> at <paramref name="index"/>.</returns>
    public ConsumeContext<TMessage> this[int index] => _items[index];

    /// <summary>Returns an enumerator that iterates through the message contexts in arrival order.</summary>
    /// <returns>An enumerator over the batch items.</returns>
    public IEnumerator<ConsumeContext<TMessage>> GetEnumerator() =>
        ((IEnumerable<ConsumeContext<TMessage>>)_items).GetEnumerator();

    /// <inheritdoc />
    IEnumerator IEnumerable.GetEnumerator() => _items.GetEnumerator();
}
