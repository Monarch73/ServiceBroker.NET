using System.Globalization;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Testing.Transport;

internal sealed class InMemoryEnvelopeCodec
{
    private const int DefaultSchemaVersion = 1;
    private const string DefaultRequestFaultMessage = "The remote consumer failed to process the request.";
    private static readonly string DefaultExceptionType = typeof(InvalidOperationException).FullName!;

    private readonly IMessageSerializer _serializer;

    public InMemoryEnvelopeCodec(IMessageSerializer serializer)
    {
        ArgumentNullException.ThrowIfNull(serializer);
        _serializer = serializer;
    }

    public MessageEnvelope? TryDeserialize(ReadOnlyMemory<byte> envelopeJsonUtf8) =>
        InMemoryEnvelopeDeserializer.TryDeserializeEnvelope(_serializer, envelopeJsonUtf8);

    public ReadOnlyMemory<byte> Serialize(MessageEnvelope envelope)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        return _serializer.SerializeEnvelope(envelope);
    }

    public ReadOnlyMemory<byte> BuildRequestFaultEnvelopeBytes(
        Guid requestMessageId,
        string sourceService,
        MessageEnvelope? requestEnvelope,
        DateTimeOffset now,
        string? exceptionType,
        string? faultMessage,
        string? errorCode)
    {
        string normalizedExceptionType = string.IsNullOrWhiteSpace(exceptionType) ? DefaultExceptionType : exceptionType;
        string normalizedMessage = SanitizeAndTruncate(
            string.IsNullOrWhiteSpace(faultMessage) ? DefaultRequestFaultMessage : faultMessage);
        string? normalizedErrorCode = string.IsNullOrWhiteSpace(errorCode) ? null : errorCode;

        var faultPayload = new RequestFaultPayload(
            requestMessageId,
            now,
            normalizedExceptionType,
            normalizedMessage,
            normalizedErrorCode);

        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
        {
            [ServiceBrokerHeaders.MessageKind] = ServiceBrokerHeaders.MessageKinds.Fault,
            [ServiceBrokerHeaders.FaultExceptionType] = normalizedExceptionType,
            [ServiceBrokerHeaders.FaultMessage] = normalizedMessage,
        };

        var faultEnvelope = new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = Guid.CreateVersion7(),
            MessageType = RequestFaultPayload.MessageTypeUrn,
            MessageTypes = [RequestFaultPayload.MessageTypeUrn],
            SchemaVersion = DefaultSchemaVersion,
            CorrelationId = requestEnvelope?.CorrelationId ?? requestMessageId,
            CausationId = requestMessageId,
            ConversationId = requestEnvelope?.ConversationId,
            SentAt = now,
            SourceService = sourceService,
            DestinationService = requestEnvelope?.ResponseService,
            ContentType = _serializer.ContentType,
            Headers = headers,
            Payload = _serializer.SerializePayload(faultPayload, typeof(RequestFaultPayload)),
        };

        return _serializer.SerializeEnvelope(faultEnvelope);
    }

    public static FaultMetadata CreateFaultMetadata(
        string? exceptionType,
        string? faultMessage,
        string fallbackMessage,
        string? stackTrace,
        int retryAttempts,
        int redeliveryAttempts) =>
        new(
            ExceptionType: string.IsNullOrWhiteSpace(exceptionType) ? DefaultExceptionType : exceptionType,
            Message: SanitizeAndTruncate(string.IsNullOrWhiteSpace(faultMessage) ? fallbackMessage : faultMessage),
            StackTrace: string.IsNullOrWhiteSpace(stackTrace) ? null : SensitiveDataRedactor.ScrubSecrets(stackTrace),
            RetryAttempts: retryAttempts,
            RedeliveryAttempts: redeliveryAttempts,
            HostName: Environment.MachineName);

    public static MessageEnvelope EnrichEnvelopeWithFaultHeaders(
        MessageEnvelope envelope,
        string endpointName,
        FaultMetadata fault,
        DateTimeOffset deadLetteredAt)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        ArgumentNullException.ThrowIfNull(fault);

        var headers = new Dictionary<string, string>(envelope.Headers, StringComparer.OrdinalIgnoreCase)
        {
            [ServiceBrokerHeaders.OriginalEndpoint] = endpointName,
            [ServiceBrokerHeaders.OriginalMessageId] = envelope.MessageId.ToString("D"),
            [ServiceBrokerHeaders.FaultExceptionType] = fault.ExceptionType,
            [ServiceBrokerHeaders.FaultMessage] = fault.Message,
            [ServiceBrokerHeaders.FaultTimestamp] = deadLetteredAt.ToString("O", CultureInfo.InvariantCulture),
            [ServiceBrokerHeaders.FaultHost] = fault.HostName,
            [ServiceBrokerHeaders.RetryCount] = fault.RetryAttempts.ToString(CultureInfo.InvariantCulture),
            [ServiceBrokerHeaders.RedeliveryCount] = fault.RedeliveryAttempts.ToString(CultureInfo.InvariantCulture),
        };

        if (!string.IsNullOrWhiteSpace(fault.StackTrace))
        {
            headers[ServiceBrokerHeaders.FaultStackTrace] = fault.StackTrace;
        }

        return envelope with { Headers = headers };
    }

    public static string? NormalizePartitionKey(string? partitionKey) =>
        string.IsNullOrWhiteSpace(partitionKey) ? null : partitionKey;

    public static string? ExtractPartitionKey(MessageEnvelope? envelope)
    {
        if (envelope?.Headers is null)
        {
            return null;
        }

        return envelope.Headers.TryGetValue(ServiceBrokerHeaders.PartitionKey, out string? key)
            && !string.IsNullOrWhiteSpace(key)
            ? key
            : null;
    }

    public static int ParseRedeliveryCount(MessageEnvelope? envelope)
    {
        if (envelope?.Headers is null)
        {
            return 0;
        }

        return envelope.Headers.TryGetValue(ServiceBrokerHeaders.RedeliveryCount, out string? raw)
            && int.TryParse(raw, NumberStyles.Integer, CultureInfo.InvariantCulture, out int count)
            && count > 0
            ? count
            : 0;
    }

    public static string SanitizeAndTruncate(string rawMessage)
    {
        string scrubbed = SensitiveDataRedactor.ScrubSecrets(rawMessage);
        return scrubbed.Length > FaultMetadata.MaxFaultMessageLength
            ? scrubbed[..FaultMetadata.MaxFaultMessageLength]
            : scrubbed;
    }
}
