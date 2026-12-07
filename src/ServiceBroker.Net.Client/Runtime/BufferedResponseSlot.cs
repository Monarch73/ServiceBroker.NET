namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Holds a single buffered Request/Response reply envelope for atomic transmission inside <c>DeliveryAck</c>.
/// </summary>
internal sealed class BufferedResponseSlot
{
    public ReadOnlyMemory<byte>? EnvelopeBytes { get; private set; }

    public void Set(ReadOnlyMemory<byte> bytes)
    {
        if (EnvelopeBytes.HasValue)
        {
            throw new InvalidOperationException("RespondAsync has already been called for this request delivery.");
        }

        EnvelopeBytes = bytes;
    }

    public void Clear() => EnvelopeBytes = null;
}
