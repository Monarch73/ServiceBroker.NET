namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Resolves named send endpoints for point-to-point messaging.
/// </summary>
public interface ISendEndpointProvider
{
    /// <summary>
    /// Resolves an <see cref="ISendEndpoint"/> targeting <paramref name="endpointName"/>.
    /// </summary>
    ValueTask<ISendEndpoint> GetSendEndpointAsync(
        string endpointName,
        CancellationToken cancellationToken = default);
}
