using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization;

namespace ServiceBroker.Net.Protocol;

/// <summary>
/// Default <see cref="IMessageSerializer"/> using <c>System.Text.Json</c> (UTF-8 without BOM, camelCase,
/// <see cref="JsonUnmappedMemberHandling.Skip"/>, camelCase <see cref="JsonStringEnumConverter"/> per <c>OQ-05</c>,
/// <c>MaxDepth = 64</c>, <c>MaxMessageSizeBytes = 4 MiB</c>, and header limits per <c>SPEC-05</c> &amp; <c>SPEC-10</c>).
/// </summary>
public sealed class SystemTextJsonMessageSerializer : IMessageSerializer
{
    /// <summary>
    /// Default UTF-8 JSON content type.
    /// </summary>
    public const string DefaultContentType = "application/json; charset=utf-8";

    /// <summary>
    /// Default maximum serialized message size (4 MiB).
    /// </summary>
    public const int DefaultMaxMessageSizeBytes = 4 * 1024 * 1024;

    /// <summary>
    /// Default maximum number of envelope headers (<c>SPEC-10</c> Section 4.3).
    /// </summary>
    public const int DefaultMaxHeaderCount = 64;

    /// <summary>
    /// Default maximum character length of a single header value (<c>SPEC-10</c> Section 4.3).
    /// </summary>
    public const int DefaultMaxHeaderValueLength = 4_096;

    private const int MaxHeaderKeyLength = 256;

    private readonly JsonSerializerOptions _options;
    private readonly int _maxMessageSizeBytes;
    private readonly int _maxHeaderCount;
    private readonly int _maxHeaderValueLength;

    /// <summary>
    /// Initializes a new instance of the <see cref="SystemTextJsonMessageSerializer"/> class.
    /// </summary>
    /// <param name="configureOptions">Optional callback to customize <see cref="JsonSerializerOptions"/>.</param>
    /// <param name="maxMessageSizeBytes">Maximum allowed serialized message size in bytes (default 4 MiB).</param>
    /// <param name="maxHeaderCount">Maximum allowed header entries per envelope (default 64).</param>
    /// <param name="maxHeaderValueLength">Maximum allowed length per header value (default 4096).</param>
    public SystemTextJsonMessageSerializer(
        Action<JsonSerializerOptions>? configureOptions = null,
        int maxMessageSizeBytes = DefaultMaxMessageSizeBytes,
        int maxHeaderCount = DefaultMaxHeaderCount,
        int maxHeaderValueLength = DefaultMaxHeaderValueLength)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(maxMessageSizeBytes, 0);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(maxHeaderCount, 0);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(maxHeaderValueLength, 0);

        _options = CreateDefaultJsonSerializerOptions();
        configureOptions?.Invoke(_options);

        _maxMessageSizeBytes = maxMessageSizeBytes;
        _maxHeaderCount = maxHeaderCount;
        _maxHeaderValueLength = maxHeaderValueLength;
    }

    /// <inheritdoc />
    public string ContentType => DefaultContentType;

    /// <summary>
    /// Creates a new <see cref="JsonSerializerOptions"/> instance configured with ServiceBroker.NET v2.0 protocol defaults.
    /// </summary>
    /// <returns>A configured <see cref="JsonSerializerOptions"/> instance.</returns>
    public static JsonSerializerOptions CreateDefaultJsonSerializerOptions()
    {
        var options = new JsonSerializerOptions
        {
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
            PropertyNameCaseInsensitive = true,
            DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
            UnmappedMemberHandling = JsonUnmappedMemberHandling.Skip,
            NumberHandling = JsonNumberHandling.Strict,
            MaxDepth = 64,
        };
        options.Converters.Add(new JsonStringEnumConverter(JsonNamingPolicy.CamelCase));
        return options;
    }

    /// <inheritdoc />
    public ReadOnlyMemory<byte> SerializeEnvelope(MessageEnvelope envelope)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        ValidateEnvelope(envelope);

        byte[] bytes;
        try
        {
            bytes = JsonSerializer.SerializeToUtf8Bytes(envelope, _options);
        }
        catch (Exception ex) when (ex is JsonException or NotSupportedException)
        {
            throw new MessageSerializationException($"Failed to serialize MessageEnvelope '{envelope.MessageId}'.", ex);
        }

        if (bytes.Length > _maxMessageSizeBytes)
        {
            throw new MessageTooLargeException(bytes.Length, _maxMessageSizeBytes);
        }

        return bytes;
    }

    /// <inheritdoc />
    public MessageEnvelope DeserializeEnvelope(ReadOnlyMemory<byte> body)
    {
        if (body.IsEmpty)
        {
            throw new MessageSerializationException("Message body cannot be empty.");
        }

        if (body.Length > _maxMessageSizeBytes)
        {
            throw new MessageTooLargeException(body.Length, _maxMessageSizeBytes);
        }

        MessageEnvelope? envelope;
        try
        {
            envelope = JsonSerializer.Deserialize<MessageEnvelope>(body.Span, _options);
        }
        catch (JsonException ex)
        {
            throw new MessageSerializationException("Failed to deserialize UTF-8 JSON MessageEnvelope.", ex);
        }

        if (envelope is null)
        {
            throw new MessageSerializationException("Deserialized MessageEnvelope was null.");
        }

        // Normalize Headers dictionary to case-insensitive lookup in .NET per SPEC-05 Section 2.2
        if (envelope.Headers is not Dictionary<string, string> dict || dict.Comparer != StringComparer.OrdinalIgnoreCase)
        {
            var normalizedHeaders = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            if (envelope.Headers is not null)
            {
                foreach (KeyValuePair<string, string> kvp in envelope.Headers)
                {
                    normalizedHeaders[kvp.Key] = kvp.Value;
                }
            }

            envelope = envelope with { Headers = normalizedHeaders };
        }

        // Default messageTypes to [messageType] when omitted per SPEC-05 Section 2.2
        if (envelope.MessageTypes is null || envelope.MessageTypes.Count == 0)
        {
            envelope = envelope with { MessageTypes = [envelope.MessageType] };
        }

        ValidateEnvelope(envelope);
        return envelope;
    }

    /// <inheritdoc />
    public JsonElement SerializePayload(object message, Type messageType)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(messageType);

        try
        {
            return JsonSerializer.SerializeToElement(message, messageType, _options);
        }
        catch (Exception ex) when (ex is JsonException or NotSupportedException)
        {
            throw new MessageSerializationException($"Failed to serialize message payload of type '{messageType.Name}'.", ex);
        }
    }

    /// <inheritdoc />
    public object DeserializePayload(JsonElement payload, Type targetType)
    {
        ArgumentNullException.ThrowIfNull(targetType);

        if (payload.ValueKind is JsonValueKind.Undefined or JsonValueKind.Null)
        {
            throw new MessageSerializationException($"Payload for target type '{targetType.Name}' is null or undefined.");
        }

        try
        {
            object? deserialized = payload.Deserialize(targetType, _options);
            return deserialized ?? throw new MessageSerializationException(
                $"Deserialized payload for target type '{targetType.Name}' was null.");
        }
        catch (JsonException ex)
        {
            throw new MessageSerializationException(
                $"Failed to deserialize JSON payload into type '{targetType.Name}'.",
                ex);
        }
    }

    /// <summary>
    /// Helper that builds a canonical <see cref="MessageEnvelope"/> from a strongly typed message, registry, and context.
    /// </summary>
    /// <typeparam name="TMessage">The strongly typed message contract.</typeparam>
    /// <param name="message">The payload instance.</param>
    /// <param name="registry">The message type registry resolving URN identifiers.</param>
    /// <param name="sourceService">The originating application or service name.</param>
    /// <param name="destinationService">Optional target Service Broker service URI.</param>
    /// <param name="context">Optional outgoing <see cref="SendContext"/> carrying headers, correlation, TTL, and partition key.</param>
    /// <param name="timeProvider">Optional <see cref="TimeProvider"/> (defaults to <see cref="TimeProvider.System"/>).</param>
    /// <returns>The constructed <see cref="MessageEnvelope"/>.</returns>
    public MessageEnvelope CreateEnvelope<TMessage>(
        TMessage message,
        MessageTypeRegistry registry,
        string sourceService,
        string? destinationService = null,
        SendContext? context = null,
        TimeProvider? timeProvider = null)
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentException.ThrowIfNullOrWhiteSpace(sourceService);

        RegisteredMessageType reg = registry.Register(message.GetType());
        DateTimeOffset now = (timeProvider ?? TimeProvider.System).GetUtcNow();
        Guid messageId = context?.MessageId is { } id && id != Guid.Empty ? id : Guid.CreateVersion7();

        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (context is not null)
        {
            foreach (KeyValuePair<string, string> kvp in context.Headers)
            {
                if (string.IsNullOrWhiteSpace(kvp.Key))
                {
                    throw new ServiceBrokerConfigurationException("Message header keys must be non-empty.");
                }

                if (kvp.Key.StartsWith("sb-", StringComparison.OrdinalIgnoreCase))
                {
                    throw new ServiceBrokerConfigurationException(
                        $"Header '{kvp.Key}' uses the reserved 'sb-' prefix and cannot be set by user code (SPEC-05 Section 4).");
                }

                headers[kvp.Key] = kvp.Value;
            }

            if (!string.IsNullOrWhiteSpace(context.PartitionKey))
            {
                headers[ServiceBrokerHeaders.PartitionKey] = context.PartitionKey;
            }
        }

        DateTimeOffset? expiresAt = context?.TimeToLive is { } ttl ? now.Add(ttl) : null;

        return new MessageEnvelope
        {
            EnvelopeVersion = "1.0",
            MessageId = messageId,
            MessageType = reg.PrimaryUrn,
            MessageTypes = reg.MessageTypes,
            SchemaVersion = reg.SchemaVersion,
            CorrelationId = context?.CorrelationId ?? messageId,
            CausationId = context?.CausationId,
            ConversationId = context?.ConversationId,
            SentAt = now,
            ExpiresAt = expiresAt,
            SourceService = sourceService,
            DestinationService = destinationService,
            ContentType = ContentType,
            Headers = headers,
            Payload = SerializePayload(message, message.GetType()),
        };
    }

    private void ValidateEnvelope(MessageEnvelope envelope)
    {
        if (string.IsNullOrWhiteSpace(envelope.EnvelopeVersion)
            || envelope.EnvelopeVersion.Length > 32
            || !envelope.EnvelopeVersion.StartsWith("1.", StringComparison.Ordinal))
        {
            throw new MessageSerializationException(
                $"Unsupported MessageEnvelope.EnvelopeVersion '{envelope.EnvelopeVersion}'.");
        }

        if (envelope.MessageId == Guid.Empty)
        {
            throw new MessageSerializationException("MessageEnvelope.MessageId is required and cannot be Guid.Empty.");
        }

        if (string.IsNullOrWhiteSpace(envelope.MessageType))
        {
            throw new MessageSerializationException("MessageEnvelope.MessageType is required.");
        }

        try
        {
            DefaultMessageTypeNameFormatter.ValidateUrn(envelope.MessageType, requireCanonicalMessageFormat: false);
        }
        catch (ServiceBrokerConfigurationException ex)
        {
            throw new MessageSerializationException(ex.Message, ex);
        }

        if (string.IsNullOrWhiteSpace(envelope.SourceService))
        {
            throw new MessageSerializationException("MessageEnvelope.SourceService is required.");
        }

        if (envelope.SentAt == default)
        {
            throw new MessageSerializationException("MessageEnvelope.SentAt is required.");
        }

        if (envelope.Payload.ValueKind is JsonValueKind.Undefined or JsonValueKind.Null)
        {
            throw new MessageSerializationException("MessageEnvelope.Payload is required and cannot be null or undefined.");
        }

        if (envelope.Headers is not null)
        {
            if (envelope.Headers.Count > _maxHeaderCount)
            {
                throw new MessageSerializationException(
                    $"MessageEnvelope contains {envelope.Headers.Count} headers, exceeding maximum allowed {_maxHeaderCount}.");
            }

            foreach (KeyValuePair<string, string> kvp in envelope.Headers)
            {
                if (string.IsNullOrWhiteSpace(kvp.Key))
                {
                    throw new MessageSerializationException("MessageEnvelope header keys must be non-empty.");
                }

                if (kvp.Key.Length > MaxHeaderKeyLength)
                {
                    throw new MessageSerializationException(
                        $"Header key length ({kvp.Key.Length}) exceeds maximum allowed {MaxHeaderKeyLength} characters.");
                }

                if (kvp.Value is not null && kvp.Value.Length > _maxHeaderValueLength)
                {
                    throw new MessageSerializationException(
                        $"Header '{kvp.Key}' length ({kvp.Value.Length}) exceeds maximum allowed {_maxHeaderValueLength} characters.");
                }
            }
        }
    }
}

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
