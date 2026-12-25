using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Context passed to <see cref="IReceiveObserver"/> for each broker message delivery attempt.
/// </summary>
public sealed record ReceiveContext
{
    /// <summary>
    /// Logical receive endpoint name.
    /// </summary>
    public required string EndpointName { get; init; }

    /// <summary>
    /// Native SQL Server Service Broker delivery metadata.
    /// </summary>
    public required ServiceBrokerReceiveInfo BrokerInfo { get; init; }

    /// <summary>
    /// Raw UTF-8 JSON envelope bytes received from the broker.
    /// </summary>
    public required ReadOnlyMemory<byte> Body { get; init; }

    /// <summary>
    /// Parsed canonical message envelope, or <see langword="null"/> when envelope deserialization failed.
    /// </summary>
    public MessageEnvelope? Envelope { get; init; }

    /// <summary>
    /// Indicates whether the sender expects a Request/Response reply on this dialog.
    /// </summary>
    public bool ExpectsResponse { get; init; }

    /// <summary>
    /// UTC timestamp when the client began processing this delivery.
    /// </summary>
    public required DateTimeOffset ReceivedAt { get; init; }

    /// <summary>
    /// Elapsed processing duration populated on <c>PostReceiveAsync</c> and <c>ReceiveFaultAsync</c>.
    /// </summary>
    public TimeSpan Elapsed { get; init; }

    /// <summary>
    /// Cancellation token scoped to the delivery attempt.
    /// </summary>
    public CancellationToken CancellationToken { get; init; }
}
