using System.Collections.Concurrent;
using System.Globalization;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Thread-safe registry tracking in-flight Request/Response dialogs keyed by conversation handle,
/// supporting shutdown-safe registration, post-commit completion, and cancellation on service stop.
/// </summary>
internal sealed class PendingRequestRegistry
{
    private readonly ConcurrentDictionary<Guid, PendingRequest> _pending = new();
    private int _closed;

    /// <summary>Gets the number of currently awaited pending requests.</summary>
    public int PendingCount => _pending.Count;

    /// <summary>
    /// Registers a pending request awaiter for <paramref name="conversationHandle"/> prior to SQL commit.
    /// Fails immediately with <see cref="OperationCanceledException"/> when the registry has been closed for shutdown.
    /// </summary>
    public Task<BrokerRequestResult> Register(Guid conversationHandle, Guid requestMessageId, TimeSpan timeout)
    {
        if (Volatile.Read(ref _closed) != 0)
        {
            throw new OperationCanceledException("The reply endpoint is shutting down.");
        }

        var tcs = new TaskCompletionSource<BrokerRequestResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        _pending[conversationHandle] = new PendingRequest(requestMessageId, timeout, tcs);

        // Re-check after insert so a concurrent CancelAll() cannot strand an uncancelled waiter.
        if (Volatile.Read(ref _closed) != 0)
        {
            if (_pending.TryRemove(conversationHandle, out PendingRequest? raced))
            {
                raced.Tcs.TrySetCanceled(CancellationToken.None);
            }

            throw new OperationCanceledException("The reply endpoint is shutting down.");
        }

        return tcs.Task;
    }

    /// <summary>Removes a pending request registration if still present.</summary>
    public bool TryRemove(Guid conversationHandle) => _pending.TryRemove(conversationHandle, out _);

    /// <summary>Completes the awaiting request with a correlated reply or fault result.</summary>
    public void CompleteReply(Guid conversationHandle, BrokerRequestResult result)
    {
        if (_pending.TryRemove(conversationHandle, out PendingRequest? pending))
        {
            pending.Tcs.TrySetResult(result);
        }
    }

    /// <summary>Faults the awaiting request when the responder closed the dialog without sending a reply.</summary>
    public void CompleteAbandoned(Guid conversationHandle)
    {
        if (_pending.TryRemove(conversationHandle, out PendingRequest? abandoned))
        {
            abandoned.Tcs.TrySetException(new RequestFaultException(
                abandoned.RequestMessageId,
                typeof(InvalidOperationException).FullName!,
                "Responder closed the request conversation without sending a response."));
        }
    }

    /// <summary>Completes the awaiting request with a timeout or fault matching a Service Broker dialog error.</summary>
    public void CompleteDialogError(Guid conversationHandle, ServiceBrokerErrorInfo error)
    {
        ArgumentNullException.ThrowIfNull(error);

        if (_pending.TryRemove(conversationHandle, out PendingRequest? failed))
        {
            Exception ex = error.Code == SqlErrorNumbers.DialogLifetimeExpired
                ? new RequestTimeoutException(failed.RequestMessageId, failed.Timeout)
                : new RequestFaultException(
                    failed.RequestMessageId,
                    "SqlServer.ServiceBroker.Error",
                    string.Create(CultureInfo.InvariantCulture, $"Service Broker dialog error {error.Code}: {error.Description}"),
                    error.Code?.ToString(CultureInfo.InvariantCulture));
            failed.Tcs.TrySetException(ex);
        }
    }

    /// <summary>Closes registration and cancels all currently pending request awaiters.</summary>
    public void CancelAll()
    {
        Interlocked.Exchange(ref _closed, 1);

        foreach (KeyValuePair<Guid, PendingRequest> kvp in _pending)
        {
            if (_pending.TryRemove(kvp.Key, out PendingRequest? pending))
            {
                pending.Tcs.TrySetCanceled(CancellationToken.None);
            }
        }
    }

    private sealed record PendingRequest(
        Guid RequestMessageId,
        TimeSpan Timeout,
        TaskCompletionSource<BrokerRequestResult> Tcs);
}
