namespace ServiceBroker.Net.Exceptions;

/// <summary>
/// Exception thrown at startup when two distinct CLR types map to the same logical URN message type identifier.
/// </summary>
public sealed class DuplicateMessageTypeException : ServiceBrokerException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="DuplicateMessageTypeException"/> class.
    /// </summary>
    /// <param name="messageTypeUrn">The conflicting logical message type URN.</param>
    /// <param name="firstType">The first registered CLR type.</param>
    /// <param name="secondType">The conflicting second CLR type.</param>
    public DuplicateMessageTypeException(string messageTypeUrn, Type firstType, Type secondType)
        : base($"Logical message type '{messageTypeUrn}' is mapped to both '{firstType?.FullName}' and '{secondType?.FullName}'.")
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(messageTypeUrn);
        ArgumentNullException.ThrowIfNull(firstType);
        ArgumentNullException.ThrowIfNull(secondType);

        MessageTypeUrn = messageTypeUrn;
        FirstType = firstType;
        SecondType = secondType;
    }

    /// <summary>
    /// Gets the conflicting logical message type URN.
    /// </summary>
    public string MessageTypeUrn { get; }

    /// <summary>
    /// Gets the first CLR type bound to <see cref="MessageTypeUrn"/>.
    /// </summary>
    public Type FirstType { get; }

    /// <summary>
    /// Gets the second CLR type that conflicted with <see cref="FirstType"/>.
    /// </summary>
    public Type SecondType { get; }
}
