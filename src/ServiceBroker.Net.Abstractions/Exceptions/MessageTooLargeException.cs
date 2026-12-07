namespace ServiceBroker.Net.Exceptions;

/// <summary>
/// Exception thrown when a serialized message exceeds the configured <c>MaxMessageSizeBytes</c> limit.
/// </summary>
public sealed class MessageTooLargeException : ServiceBrokerException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="MessageTooLargeException"/> class.
    /// </summary>
    /// <param name="actualSizeBytes">The actual serialized message size in bytes.</param>
    /// <param name="maxAllowedBytes">The configured maximum allowed size in bytes.</param>
    public MessageTooLargeException(int actualSizeBytes, int maxAllowedBytes)
        : base($"Serialized message size ({actualSizeBytes} bytes) exceeds MaxMessageSizeBytes ({maxAllowedBytes} bytes).")
    {
        ActualSizeBytes = actualSizeBytes;
        MaxAllowedBytes = maxAllowedBytes;
    }

    /// <summary>
    /// Gets the actual serialized message size in bytes.
    /// </summary>
    public int ActualSizeBytes { get; }

    /// <summary>
    /// Gets the maximum allowed message size in bytes.
    /// </summary>
    public int MaxAllowedBytes { get; }
}
