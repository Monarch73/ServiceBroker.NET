using System.Text.Json;
using System.Text.Json.Nodes;
using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Protocol;

/// <summary>
/// Executes chained <see cref="IMessageUpcaster"/> transformations to evolve older message versions
/// into newer logical contracts prior to deserialization (<c>FR-005</c>).
/// </summary>
public sealed class MessageUpcasterPipeline
{
    private const int MaxUpcastHops = 16;
    private readonly Dictionary<string, IMessageUpcaster> _upcasters;

    /// <summary>
    /// Initializes a new instance of the <see cref="MessageUpcasterPipeline"/> class.
    /// </summary>
    /// <param name="upcasters">Registered upcaster instances.</param>
    public MessageUpcasterPipeline(IEnumerable<IMessageUpcaster> upcasters)
    {
        ArgumentNullException.ThrowIfNull(upcasters);
        _upcasters = new Dictionary<string, IMessageUpcaster>(StringComparer.Ordinal);

        foreach (IMessageUpcaster upcaster in upcasters)
        {
            ArgumentNullException.ThrowIfNull(upcaster);
            DefaultMessageTypeNameFormatter.ValidateUrn(upcaster.SourceMessageType);
            DefaultMessageTypeNameFormatter.ValidateUrn(upcaster.TargetMessageType);

            if (string.Equals(upcaster.SourceMessageType, upcaster.TargetMessageType, StringComparison.Ordinal))
            {
                throw new ServiceBrokerConfigurationException(
                    $"Message upcaster source and target URN cannot be identical ('{upcaster.SourceMessageType}').");
            }

            if (!_upcasters.TryAdd(upcaster.SourceMessageType, upcaster))
            {
                throw new ServiceBrokerConfigurationException(
                    $"Duplicate IMessageUpcaster registered for source message type '{upcaster.SourceMessageType}'.");
            }
        }
    }

    /// <summary>
    /// Applies all matching upcasters in sequence to <paramref name="envelope"/> until no further upcaster matches.
    /// </summary>
    /// <param name="envelope">The incoming envelope.</param>
    /// <returns>Either the original envelope (if no upcaster matched) or an upcast envelope with updated type and payload.</returns>
    public MessageEnvelope UpcastIfNeeded(MessageEnvelope envelope)
    {
        ArgumentNullException.ThrowIfNull(envelope);

        if (_upcasters.Count == 0 || !_upcasters.ContainsKey(envelope.MessageType))
        {
            return envelope;
        }

        string currentType = envelope.MessageType;
        JsonNode? currentNode = JsonNode.Parse(envelope.Payload.GetRawText())
            ?? throw new MessageSerializationException("Unable to parse envelope payload into JsonNode for upcasting.");

        var visited = new HashSet<string>(StringComparer.Ordinal) { currentType };
        int hops = 0;

        while (_upcasters.TryGetValue(currentType, out IMessageUpcaster? upcaster))
        {
            if (++hops > MaxUpcastHops || !visited.Add(upcaster.TargetMessageType))
            {
                throw new MessageSerializationException(
                    $"Detected cyclic or excessive upcaster chain starting at '{envelope.MessageType}' (stopped at '{upcaster.TargetMessageType}').");
            }

            try
            {
                currentNode = upcaster.Upcast(currentNode, envelope.Headers)
                    ?? throw new MessageSerializationException(
                        $"Upcaster '{upcaster.GetType().Name}' returned null JsonNode for '{currentType}'.");
            }
            catch (Exception ex) when (ex is not OutOfMemoryException and not MessageSerializationException)
            {
                throw new MessageSerializationException(
                    $"Upcaster '{upcaster.GetType().Name}' failed for '{currentType}': {ex.Message}",
                    ex);
            }
            currentType = upcaster.TargetMessageType;
        }

        using JsonDocument doc = JsonDocument.Parse(currentNode.ToJsonString());
        JsonElement upcastPayload = doc.RootElement.Clone();

        List<string> updatedTypes = [currentType];
        foreach (string existingType in envelope.MessageTypes)
        {
            if (!string.Equals(existingType, envelope.MessageType, StringComparison.Ordinal)
                && !updatedTypes.Contains(existingType, StringComparer.Ordinal))
            {
                updatedTypes.Add(existingType);
            }
        }

        int targetSchemaVersion = DefaultMessageTypeNameFormatter.TryParseVersionFromUrn(currentType, out int parsedVersion)
            ? parsedVersion
            : envelope.SchemaVersion + hops;

        return envelope with
        {
            MessageType = currentType,
            MessageTypes = updatedTypes,
            SchemaVersion = targetSchemaVersion,
            Payload = upcastPayload,
        };
    }
}
