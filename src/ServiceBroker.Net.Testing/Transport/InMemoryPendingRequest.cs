using ServiceBroker.Net.Client.Transport;

namespace ServiceBroker.Net.Testing.Transport;

internal sealed class InMemoryPendingRequest(Guid requestMessageId)
{
    private readonly TaskCompletionSource<BrokerRequestTransportResponse> _completion =
        new(TaskCreationOptions.RunContinuationsAsynchronously);

    public Guid RequestMessageId { get; } = requestMessageId;

    public Task<BrokerRequestTransportResponse> ResponseTask => _completion.Task;

    public bool TrySetResponse(BrokerRequestTransportResponse response)
    {
        ArgumentNullException.ThrowIfNull(response);
        return _completion.TrySetResult(response);
    }

    public bool TrySetException(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);
        return _completion.TrySetException(exception);
    }

    public bool TrySetCanceled(CancellationToken cancellationToken) =>
        _completion.TrySetCanceled(cancellationToken);
}
