using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Testing.Transport;

internal sealed class InMemoryBrokerGrpcTransport : IBrokerGrpcTransport
{
    private readonly InMemoryBrokerState _state;

    public InMemoryBrokerGrpcTransport(InMemoryBrokerState state)
    {
        ArgumentNullException.ThrowIfNull(state);
        _state = state;
    }

    public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        cancellationToken.ThrowIfCancellationRequested();

        _state.RegisterEndpoint(endpoint);
        return Task.CompletedTask;
    }

    public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        cancellationToken.ThrowIfCancellationRequested();

        return Task.FromResult(_state.UnregisterEndpoint(endpoint));
    }

    public Task SendAsync(OutgoingTransportMessage message, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);
        cancellationToken.ThrowIfCancellationRequested();

        _state.Send(message);
        return Task.CompletedTask;
    }

    public Task SendBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(messages);
        cancellationToken.ThrowIfCancellationRequested();

        _state.SendBatch(messages);
        return Task.CompletedTask;
    }

    public Task<int> PublishAsync(OutgoingTransportMessage message, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);
        cancellationToken.ThrowIfCancellationRequested();

        return Task.FromResult(_state.Publish(message));
    }

    public Task PublishBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(messages);
        cancellationToken.ThrowIfCancellationRequested();

        _state.PublishBatch(messages);
        return Task.CompletedTask;
    }

    public Task<ScheduledTransportResult> ScheduleMessageAsync(
        ScheduledTransportMessage message,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);
        cancellationToken.ThrowIfCancellationRequested();

        return Task.FromResult(_state.ScheduleMessage(message));
    }

    public Task<bool> CancelScheduledMessageAsync(Guid tokenId, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(_state.CancelScheduledMessage(tokenId));
    }

    public Task<RecurringScheduleTransportHandle> UpsertRecurringScheduleAsync(
        RecurringScheduleTransportRequest request,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);
        cancellationToken.ThrowIfCancellationRequested();

        return Task.FromResult(_state.UpsertRecurringSchedule(request));
    }

    public Task<RecurringScheduleTransportActionResult> PauseRecurringScheduleAsync(
        string scheduleKey,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(_state.PauseRecurringSchedule(scheduleKey));
    }

    public Task<RecurringScheduleTransportActionResult> ResumeRecurringScheduleAsync(
        string scheduleKey,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(_state.ResumeRecurringSchedule(scheduleKey));
    }

    public Task<RecurringScheduleTransportTriggerResult> TriggerRecurringScheduleAsync(
        string scheduleKey,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(_state.TriggerRecurringSchedule(scheduleKey));
    }

    public Task<bool> DeleteRecurringScheduleAsync(
        string scheduleKey,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(_state.DeleteRecurringSchedule(scheduleKey));
    }

    public async Task<BrokerRequestTransportResponse> RequestAsync(
        string? destinationEndpoint,
        Guid requestMessageId,
        ReadOnlyMemory<byte> requestEnvelopeJsonUtf8,
        TimeSpan timeout,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        InMemoryPendingRequest pending = _state.EnqueueRequest(
            destinationEndpoint,
            requestMessageId,
            requestEnvelopeJsonUtf8);

        if (pending.ResponseTask.IsCompleted)
        {
            return await pending.ResponseTask.ConfigureAwait(false);
        }

        TimeSpan effectiveTimeout = timeout <= TimeSpan.Zero ? TimeSpan.Zero : timeout;
        var timeoutTcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using CancellationTokenRegistration ctRegistration = cancellationToken.Register(
            static state => ((TaskCompletionSource<bool>)state!).TrySetResult(false),
            timeoutTcs);

        using ITimer timeoutTimer = _state.TimeProvider.CreateTimer(
            static state => ((TaskCompletionSource<bool>)state!).TrySetResult(true),
            timeoutTcs,
            effectiveTimeout,
            Timeout.InfiniteTimeSpan);

        Task completed = await Task.WhenAny(pending.ResponseTask, timeoutTcs.Task).ConfigureAwait(false);
        if (ReferenceEquals(completed, pending.ResponseTask))
        {
            return await pending.ResponseTask.ConfigureAwait(false);
        }

        _state.RemovePendingRequest(requestMessageId);

        if (cancellationToken.IsCancellationRequested)
        {
            pending.TrySetCanceled(cancellationToken);
            throw new OperationCanceledException(cancellationToken);
        }

        var timeoutException = new RequestTimeoutException(requestMessageId, timeout);
        pending.TrySetException(timeoutException);
        throw timeoutException;
    }

    public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
        ClientEndpointRegistration endpoint,
        CancellationToken cancellationToken,
        CancellationToken handshakeCancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        cancellationToken.ThrowIfCancellationRequested();
        handshakeCancellationToken.ThrowIfCancellationRequested();

        IBrokerConsumeStream stream = _state.OpenConsumeStream(endpoint);
        return Task.FromResult(stream);
    }

    public ValueTask DisposeAsync() => _state.DisposeAsync();
}
