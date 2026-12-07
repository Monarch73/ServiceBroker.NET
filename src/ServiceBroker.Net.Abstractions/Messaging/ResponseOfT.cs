namespace ServiceBroker.Net.Messaging;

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
