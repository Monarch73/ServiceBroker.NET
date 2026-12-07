namespace ServiceBroker.Net.Protocol;

/// <summary>
/// Formats logical URN message type identifiers for CLR message contracts without emitting assembly names (<c>FR-002</c>).
/// </summary>
public interface IMessageTypeNameFormatter
{
    /// <summary>
    /// Formats a stable, CLR-independent logical URN identifier for <paramref name="messageType"/>.
    /// </summary>
    /// <param name="messageType">The message contract CLR type.</param>
    /// <returns>The validated logical URN string.</returns>
    string FormatMessageType(Type messageType);
}
