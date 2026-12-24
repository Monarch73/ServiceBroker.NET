using System.Diagnostics.CodeAnalysis;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Untyped metadata and downstream messaging entry point for a received Service Broker message (<c>SPEC-06</c>).
/// </summary>
[SuppressMessage("Naming", "CA1715:Identifiers should have correct prefix", Justification = "MassTransit-inspired public interface name mandated by SPEC-06.")]
[SuppressMessage("Style", "IDE1006:Naming Styles", Justification = "MassTransit-inspired public interface name mandated by SPEC-06.")]
public interface ConsumeContext : IPublishEndpoint, ISendEndpointProvider, IMessageScheduler
{
    /// <summary>Gets the unique message identifier.</summary>
    Guid MessageId { get; }

    /// <summary>Gets the primary logical message type URN.</summary>
    string MessageType { get; }

    /// <summary>Gets the full logical message type URN hierarchy.</summary>
    IReadOnlyList<string> MessageTypes { get; }

    /// <summary>Gets the integer schema version.</summary>
    int SchemaVersion { get; }

    /// <summary>Gets the optional workflow correlation identifier.</summary>
    Guid? CorrelationId { get; }

    /// <summary>Gets the optional causation identifier.</summary>
    Guid? CausationId { get; }

    /// <summary>Gets the optional logical conversation identifier.</summary>
    Guid? ConversationId { get; }

    /// <summary>Gets the UTC timestamp when the message was sent.</summary>
    DateTimeOffset SentAt { get; }

    /// <summary>Gets the optional UTC expiration timestamp.</summary>
    DateTimeOffset? ExpiresAt { get; }

    /// <summary>Gets the originating source service or application name.</summary>
    string SourceService { get; }

    /// <summary>Gets the destination Service Broker service URI.</summary>
    string DestinationService { get; }

    /// <summary>Gets the optional reply service URI for Request/Response messages.</summary>
    string? ResponseService { get; }

    /// <summary>Gets the read-only case-insensitive message headers.</summary>
    IReadOnlyDictionary<string, string> Headers { get; }

    /// <summary>Gets the cancellation token bound to the current message delivery.</summary>
    CancellationToken CancellationToken { get; }

    /// <summary>Gets the native SQL Server Service Broker queue and delivery metadata.</summary>
    ServiceBrokerReceiveInfo BrokerInfo { get; }

    /// <summary>
    /// Buffers a response to be sent on the current request conversation dialog atomically on <c>ACK</c>.
    /// </summary>
    Task RespondAsync<TResponse>(
        TResponse response,
        CancellationToken cancellationToken = default)
        where TResponse : class;

    /// <summary>
    /// Buffers a response with custom headers to be sent on the current request conversation dialog atomically on <c>ACK</c>.
    /// </summary>
    Task RespondAsync<TResponse>(
        TResponse response,
        Action<SendContext<TResponse>> configure,
        CancellationToken cancellationToken = default)
        where TResponse : class;
}
