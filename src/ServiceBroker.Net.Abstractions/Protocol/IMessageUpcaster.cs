using System.Text.Json.Nodes;

namespace ServiceBroker.Net.Protocol;

/// <summary>
/// Transforms an older JSON message payload version into a newer contract schema prior to deserialization (<c>FR-005</c>).
/// </summary>
public interface IMessageUpcaster
{
    /// <summary>
    /// Gets the logical URN message type accepted by this upcaster (e.g., <c>urn:message:orders:order-submitted:v1</c>).
    /// </summary>
    string SourceMessageType { get; }

    /// <summary>
    /// Gets the logical URN message type produced by this upcaster (e.g., <c>urn:message:orders:order-submitted:v2</c>).
    /// </summary>
    string TargetMessageType { get; }

    /// <summary>
    /// Transforms the JSON payload node from <see cref="SourceMessageType"/> to <see cref="TargetMessageType"/>.
    /// </summary>
    /// <param name="payload">The incoming JSON payload node.</param>
    /// <param name="headers">Read-only envelope headers for contextual upcasting.</param>
    /// <returns>The transformed JSON payload node.</returns>
    JsonNode Upcast(JsonNode payload, IReadOnlyDictionary<string, string> headers);
}
