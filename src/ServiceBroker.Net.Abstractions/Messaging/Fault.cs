using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Non-generic base record for fault events emitted after terminal consumer failures.
/// Subscribe to <see cref="Fault"/> as a catch-all alerting or monitoring consumer.
/// </summary>
[MessageType(MessageTypeUrn)]
public record Fault
{
    /// <summary>
    /// Logical URN assigned to catch-all <see cref="Fault"/> subscriptions.
    /// </summary>
    public const string MessageTypeUrn = "urn:message:servicebroker.net:fault:v1";

    /// <summary>
    /// Unique identifier for this fault event.
    /// </summary>
    public required Guid FaultId { get; init; }

    /// <summary>
    /// Identifier of the original message that faulted, if available.
    /// </summary>
    public Guid? FaultedMessageId { get; init; }

    /// <summary>
    /// UTC timestamp when the fault event was created.
    /// </summary>
    public required DateTimeOffset Timestamp { get; init; }

    /// <summary>
    /// Logical URN hierarchy of the faulted message.
    /// </summary>
    public IReadOnlyList<string> FaultedMessageTypes { get; init; } = [];

    /// <summary>
    /// Flattened, sanitized exception chain describing the failure.
    /// </summary>
    public required IReadOnlyList<FaultExceptionInfo> Exceptions { get; init; }

    /// <summary>
    /// Host and endpoint metadata describing where the consumer failed.
    /// </summary>
    public required FaultHostInfo Host { get; init; }
}
