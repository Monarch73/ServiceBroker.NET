namespace ServiceBroker.Net.Client.Extensibility;

/// <summary>
/// Pre-serialized, pipeline-processed outgoing message envelope ready to be captured by an
/// <see cref="IBrokerOutgoingSink"/> or dispatched via <see cref="IRawBrokerTransportDispatcher"/>.
/// </summary>
/// <param name="MessageId">Unique envelope message identifier (UUIDv7).</param>
/// <param name="OperationKind">The outgoing operation kind (<see cref="BrokerOutgoingOperationKind.Send"/> or <see cref="BrokerOutgoingOperationKind.Publish"/>).</param>
/// <param name="EndpointName">Target endpoint name for sends, or <see cref="string.Empty"/> for publishes.</param>
/// <param name="PartitionKey">Optional partition key for deterministic FIFO ordering.</param>
/// <param name="PrimaryMessageType">Primary URN message type identifier.</param>
/// <param name="MessageTypes">Complete ordered list of URN message type identifiers including polymorphic base types and interfaces.</param>
/// <param name="EnvelopeJsonUtf8">Canonical v1.0 UTF-8 JSON serialized <c>MessageEnvelope</c> bytes.</param>
/// <param name="CreatedAtUtc">UTC timestamp when the envelope was created.</param>
/// <param name="TraceParent">Optional W3C <c>traceparent</c> value captured at envelope creation time.</param>
/// <param name="TraceState">Optional W3C <c>tracestate</c> value captured at envelope creation time.</param>
public sealed record PreparedOutgoingEnvelope(
    Guid MessageId,
    BrokerOutgoingOperationKind OperationKind,
    string EndpointName,
    string? PartitionKey,
    string PrimaryMessageType,
    IReadOnlyList<string> MessageTypes,
    ReadOnlyMemory<byte> EnvelopeJsonUtf8,
    DateTimeOffset CreatedAtUtc,
    string? TraceParent = null,
    string? TraceState = null);
