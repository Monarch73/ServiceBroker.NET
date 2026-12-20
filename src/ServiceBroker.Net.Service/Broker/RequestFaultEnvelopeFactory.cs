using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Builds sanitized, truncated Request/Response fault envelopes shared by <see cref="MessageSettlementProcessor"/>
/// and <see cref="Grpc.BrokerGrpcService"/>.
/// </summary>
internal static class RequestFaultEnvelopeFactory
{
    private const string DefaultFaultMessage = "The remote consumer failed to process the request.";
    private const int DefaultSchemaVersion = 1;
    private static readonly string DefaultExceptionType = typeof(InvalidOperationException).FullName!;

    public static string ScrubAndTruncateFaultMessage(string rawMessage)
    {
        string scrubbedMessage = SensitiveDataRedactor.ScrubSecrets(rawMessage);
        return scrubbedMessage.Length > FaultMetadata.MaxFaultMessageLength
            ? scrubbedMessage[..FaultMetadata.MaxFaultMessageLength]
            : scrubbedMessage;
    }

    public static ReadOnlyMemory<byte> CreateBytes(
        IMessageSerializer serializer,
        TimeProvider timeProvider,
        MessageEnvelope? requestEnvelope,
        string sourceServiceUri,
        Guid requestMessageId,
        string? exceptionType,
        string? faultMessage,
        string? errorCode)
    {
        ArgumentNullException.ThrowIfNull(serializer);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentException.ThrowIfNullOrWhiteSpace(sourceServiceUri);

        DateTimeOffset now = timeProvider.GetUtcNow();
        string effectiveExceptionType = string.IsNullOrWhiteSpace(exceptionType)
            ? DefaultExceptionType
            : exceptionType;

        string rawMessage = string.IsNullOrWhiteSpace(faultMessage)
            ? DefaultFaultMessage
            : faultMessage;
        string scrubbedMessage = ScrubAndTruncateFaultMessage(rawMessage);

        string? effectiveErrorCode = string.IsNullOrWhiteSpace(errorCode) ? null : errorCode;

        var faultPayload = new RequestFaultPayload(
            requestMessageId,
            now,
            effectiveExceptionType,
            scrubbedMessage,
            effectiveErrorCode);

        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
        {
            [ServiceBrokerHeaders.MessageKind] = ServiceBrokerHeaders.MessageKinds.Fault,
            [ServiceBrokerHeaders.FaultExceptionType] = effectiveExceptionType,
            [ServiceBrokerHeaders.FaultMessage] = scrubbedMessage,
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
            SourceService = sourceServiceUri,
            DestinationService = requestEnvelope?.ResponseService,
            ContentType = serializer.ContentType,
            Headers = headers,
            Payload = serializer.SerializePayload(faultPayload, typeof(RequestFaultPayload)),
        };

        return serializer.SerializeEnvelope(faultEnvelope);
    }
}
