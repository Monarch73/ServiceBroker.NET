using System.Diagnostics.CodeAnalysis;

namespace ServiceBroker.Net;

/// <summary>
/// Policy governing incoming messages whose logical message type has no registered consumer on an endpoint (<c>FR-015</c>).
/// </summary>
public enum UnhandledMessagePolicy
{
    /// <summary>Route the unhandled message to the endpoint's native Dead-Letter Queue (default).</summary>
    MoveToDeadLetter = 0,

    /// <summary>Log a warning and discard the message cleanly.</summary>
    LogAndDiscard = 1,

    /// <summary>Silently discard the message cleanly.</summary>
    Discard = 2,
}

/// <summary>
/// Policy governing incoming messages whose <c>ExpiresAt</c> UTC timestamp has elapsed (<c>FR-044</c>).
/// </summary>
public enum ExpiredMessagePolicy
{
    /// <summary>Discard expired messages cleanly (default).</summary>
    Discard = 0,

    /// <summary>Route expired messages to the endpoint's native Dead-Letter Queue.</summary>
    MoveToDeadLetter = 1,
}

/// <summary>
/// Processes incoming strongly typed messages of type <typeparamref name="TMessage"/> (<c>FR-015</c>).
/// A fresh DI <c>AsyncServiceScope</c> is created per consumed message (<c>FR-016</c>).
/// </summary>
/// <typeparam name="TMessage">The incoming message contract type.</typeparam>
public interface IConsumer<in TMessage>
    where TMessage : class
{
    /// <summary>
    /// Consumes a single received message within an isolated DI scope.
    /// </summary>
    Task ConsumeAsync(
        ConsumeContext<TMessage> context,
        CancellationToken cancellationToken = default);
}

/// <summary>
/// Untyped metadata and downstream messaging entry point for a received Service Broker message (<c>SPEC-06</c>).
/// </summary>
[SuppressMessage("Naming", "CA1715:Identifiers should have correct prefix", Justification = "MassTransit-inspired public interface name mandated by SPEC-06.")]
[SuppressMessage("Style", "IDE1006:Naming Styles", Justification = "MassTransit-inspired public interface name mandated by SPEC-06.")]
public interface ConsumeContext : IPublishEndpoint, ISendEndpointProvider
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

/// <summary>
/// Typed consume context exposing the deserialized <typeparamref name="TMessage"/> payload.
/// </summary>
/// <typeparam name="TMessage">The deserialized payload contract type.</typeparam>
[SuppressMessage("Naming", "CA1715:Identifiers should have correct prefix", Justification = "MassTransit-inspired public interface name mandated by SPEC-06.")]
[SuppressMessage("Style", "IDE1006:Naming Styles", Justification = "MassTransit-inspired public interface name mandated by SPEC-06.")]
public interface ConsumeContext<out TMessage> : ConsumeContext
    where TMessage : class
{
    /// <summary>
    /// Gets the deserialized domain message payload.
    /// </summary>
    TMessage Message { get; }
}

/// <summary>
/// Native SQL Server Service Broker queue and broker-held delivery metadata for a received message.
/// </summary>
public sealed record ServiceBrokerReceiveInfo(
    string DeliveryId,
    Guid ConversationGroupId,
    Guid ConversationHandle,
    long MessageSequenceNumber,
    string ServiceName,
    string ContractName,
    int RetryAttempt,
    int RedeliveryAttempt,
    DateTimeOffset LeaseExpiresAt);

/// <summary>
/// Middleware filter intercepting incoming message consumption inside the per-message DI scope (<c>FR-019</c>).
/// </summary>
public interface IConsumeFilter
{
    /// <summary>
    /// Invokes the filter around <paramref name="next"/>.
    /// </summary>
    [SuppressMessage("Naming", "CA1716:Identifiers should not match keywords", Justification = "Idiomatic middleware delegate parameter name mandated by SPEC-06.")]
    Task InvokeAsync(
        ConsumeContext context,
        Func<ConsumeContext, CancellationToken, Task> next,
        CancellationToken cancellationToken = default);
}

/// <summary>
/// Middleware filter intercepting outgoing point-to-point send operations (<c>FR-019</c>).
/// </summary>
public interface ISendFilter
{
    /// <summary>
    /// Invokes the filter around <paramref name="next"/>.
    /// </summary>
    [SuppressMessage("Naming", "CA1716:Identifiers should not match keywords", Justification = "Idiomatic middleware delegate parameter name mandated by SPEC-06.")]
    Task InvokeAsync(
        SendContext context,
        Func<SendContext, CancellationToken, Task> next,
        CancellationToken cancellationToken = default);
}

/// <summary>
/// Middleware filter intercepting outgoing event publish operations (<c>FR-019</c>).
/// </summary>
public interface IPublishFilter
{
    /// <summary>
    /// Invokes the filter around <paramref name="next"/>.
    /// </summary>
    [SuppressMessage("Naming", "CA1716:Identifiers should not match keywords", Justification = "Idiomatic middleware delegate parameter name mandated by SPEC-06.")]
    Task InvokeAsync(
        SendContext context,
        Func<SendContext, CancellationToken, Task> next,
        CancellationToken cancellationToken = default);
}

/// <summary>
/// Sends strongly typed request messages over dedicated Service Broker dialogs and awaits typed responses (<c>FR-029</c>).
/// </summary>
/// <typeparam name="TRequest">The request contract type.</typeparam>
[SuppressMessage("Design", "CA1068:CancellationToken parameters must come last", Justification = "Optional timeout parameter order mandated by SPEC-06 (MassTransit-compatible signature).")]
public interface IRequestClient<TRequest>
    where TRequest : class
{
    /// <summary>Sends a request and awaits a single typed response.</summary>
    Task<Response<TResponse>> GetResponseAsync<TResponse>(
        TRequest request,
        CancellationToken cancellationToken = default,
        TimeSpan? timeout = null)
        where TResponse : class;

    /// <summary>Sends a request with custom context configuration and awaits a single typed response.</summary>
    Task<Response<TResponse>> GetResponseAsync<TResponse>(
        TRequest request,
        Action<SendContext<TRequest>> configure,
        CancellationToken cancellationToken = default,
        TimeSpan? timeout = null)
        where TResponse : class;

    /// <summary>Sends a request and awaits one of two discriminated response types.</summary>
    Task<Response<T1, T2>> GetResponseAsync<T1, T2>(
        TRequest request,
        CancellationToken cancellationToken = default,
        TimeSpan? timeout = null)
        where T1 : class
        where T2 : class;

    /// <summary>Sends a request with custom context configuration and awaits one of two discriminated response types.</summary>
    Task<Response<T1, T2>> GetResponseAsync<T1, T2>(
        TRequest request,
        Action<SendContext<TRequest>> configure,
        CancellationToken cancellationToken = default,
        TimeSpan? timeout = null)
        where T1 : class
        where T2 : class;
}

/// <summary>
/// Strongly typed response wrapper returned by <see cref="IRequestClient{TRequest}"/>.
/// </summary>
/// <typeparam name="TResponse">The response payload type.</typeparam>
public sealed class Response<TResponse>(
    TResponse message,
    Guid messageId,
    Guid? correlationId,
    IReadOnlyDictionary<string, string> headers)
    where TResponse : class
{
    /// <summary>Gets the deserialized response payload.</summary>
    public TResponse Message { get; } = message ?? throw new ArgumentNullException(nameof(message));

    /// <summary>Gets the response message identifier.</summary>
    public Guid MessageId { get; } = messageId;

    /// <summary>Gets the response correlation identifier.</summary>
    public Guid? CorrelationId { get; } = correlationId;

    /// <summary>Gets the read-only response headers.</summary>
    public IReadOnlyDictionary<string, string> Headers { get; } = headers ?? throw new ArgumentNullException(nameof(headers));
}

/// <summary>
/// Discriminated two-branch response wrapper for multi-response Request/Response contracts (<c>FR-031</c>).
/// </summary>
/// <typeparam name="T1">First possible response type.</typeparam>
/// <typeparam name="T2">Second possible response type.</typeparam>
public sealed class Response<T1, T2>
    where T1 : class
    where T2 : class
{
    private readonly Response<T1>? _first;
    private readonly Response<T2>? _second;

    /// <summary>Initializes a response populated with <typeparamref name="T1"/>.</summary>
    public Response(Response<T1> first)
    {
        ArgumentNullException.ThrowIfNull(first);
        _first = first;
    }

    /// <summary>Initializes a response populated with <typeparamref name="T2"/>.</summary>
    public Response(Response<T2> second)
    {
        ArgumentNullException.ThrowIfNull(second);
        _second = second;
    }

    /// <summary>Checks whether this response carries a payload of type <typeparamref name="T"/>.</summary>
    public bool Is<T>([NotNullWhen(true)] out Response<T>? result)
        where T : class
    {
        if (typeof(T) == typeof(T1) && _first is Response<T> firstMatch)
        {
            result = firstMatch;
            return true;
        }

        if (typeof(T) == typeof(T2) && _second is Response<T> secondMatch)
        {
            result = secondMatch;
            return true;
        }

        result = null;
        return false;
    }
}
