using System.Runtime.CompilerServices;
using Grpc.Core;
using ServiceBroker.Net.Protocol.V1;

namespace ServiceBroker.Net.Client.Transport;

/// <summary>
/// Active gRPC bidirectional consume stream implementation over <c>ConsumeClientFrame</c> / <c>ConsumeServerFrame</c>.
/// </summary>
internal sealed class GrpcBrokerConsumeStream : IBrokerConsumeStream
{
    private static readonly TimeSpan DisposeWriteLockTimeout = TimeSpan.FromMilliseconds(250);

    private readonly AsyncDuplexStreamingCall<ConsumeClientFrame, ConsumeServerFrame> _call;
    private readonly string _clientHostName;
    private readonly SemaphoreSlim _writeLock = new(1, 1);
    private readonly CancellationTokenSource _disposeCts = new();
    private int _disposed;
    private bool _requestsCompleted;

    public GrpcBrokerConsumeStream(AsyncDuplexStreamingCall<ConsumeClientFrame, ConsumeServerFrame> call)
        : this(call, Environment.MachineName)
    {
    }

    public GrpcBrokerConsumeStream(
        AsyncDuplexStreamingCall<ConsumeClientFrame, ConsumeServerFrame> call,
        string clientHostName)
    {
        ArgumentNullException.ThrowIfNull(call);
        ArgumentNullException.ThrowIfNull(clientHostName);

        _call = call;
        _clientHostName = clientHostName;
    }

    public async IAsyncEnumerable<ConsumeServerEvent> ReadEventsAsync(
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        IAsyncEnumerator<ConsumeServerFrame> enumerator = _call.ResponseStream
            .ReadAllAsync(cancellationToken)
            .GetAsyncEnumerator(cancellationToken);
        await using (enumerator.ConfigureAwait(false))
        {
            while (true)
            {
                bool hasNext;
                try
                {
                    hasNext = await enumerator.MoveNextAsync().ConfigureAwait(false);
                }
                catch (RpcException ex) when (ex.StatusCode == StatusCode.Cancelled && cancellationToken.IsCancellationRequested)
                {
                    throw new OperationCanceledException(cancellationToken);
                }
                catch (RpcException ex)
                {
                    throw GrpcRpcExceptionMapper.Translate(ex, "ConsumeStream failed.");
                }

                if (!hasNext)
                {
                    yield break;
                }

                if (GrpcProtoMapper.TryToConsumeServerEvent(enumerator.Current, out ConsumeServerEvent? serverEvent))
                {
                    yield return serverEvent;
                }
            }
        }
    }

    public Task SendSettlementAsync(DeliverySettlementRequest settlement, CancellationToken cancellationToken) =>
        WriteFrameAsync(GrpcProtoMapper.ToSettlementFrame(settlement, _clientHostName), cancellationToken);

    public Task GrantCreditsAsync(int additionalCredits, CancellationToken cancellationToken) =>
        WriteFrameAsync(GrpcProtoMapper.ToGrantCreditsFrame(additionalCredits), cancellationToken);

    public Task SendHeartbeatAsync(string deliveryId, CancellationToken cancellationToken) =>
        WriteFrameAsync(GrpcProtoMapper.ToHeartbeatFrame(deliveryId), cancellationToken);

    public Task SendDrainAsync(CancellationToken cancellationToken) =>
        WriteFrameAsync(GrpcProtoMapper.ToDrainFrame(), cancellationToken);

    public async Task CompleteRequestsAsync(CancellationToken cancellationToken)
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        CancellationTokenSource? linkedCts = null;
        bool lockAcquired = false;
        try
        {
            linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _disposeCts.Token);
            await _writeLock.WaitAsync(linkedCts.Token).ConfigureAwait(false);
            lockAcquired = true;

            if (Volatile.Read(ref _disposed) != 0 || _requestsCompleted)
            {
                return;
            }

            await _call.RequestStream.CompleteAsync().ConfigureAwait(false);
            _requestsCompleted = true;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested && Volatile.Read(ref _disposed) == 0)
        {
            throw;
        }
        catch (Exception ex) when (ex is InvalidOperationException or RpcException or IOException or OperationCanceledException or ObjectDisposedException)
        {
            // Stream already closed or disposed.
        }
        finally
        {
            if (lockAcquired)
            {
                _writeLock.Release();
            }

            linkedCts?.Dispose();
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        await _disposeCts.CancelAsync().ConfigureAwait(false);

        bool lockAcquired = false;
        try
        {
            lockAcquired = await _writeLock.WaitAsync(DisposeWriteLockTimeout).ConfigureAwait(false);
            if (lockAcquired && !_requestsCompleted)
            {
                await _call.RequestStream.CompleteAsync().ConfigureAwait(false);
                _requestsCompleted = true;
            }
        }
        catch (Exception ex) when (ex is InvalidOperationException or RpcException or IOException or OperationCanceledException or ObjectDisposedException)
        {
            // Stream already closed.
        }
        finally
        {
            if (lockAcquired)
            {
                _writeLock.Release();
            }

            // Intentionally keep _writeLock undisposed so any timed-out in-flight WriteAsync completing later can still call Release().
            _call.Dispose();
            _disposeCts.Dispose();
        }
    }

    private async Task WriteFrameAsync(ConsumeClientFrame frame, CancellationToken cancellationToken)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        CancellationTokenSource? linkedCts = null;
        bool lockAcquired = false;
        try
        {
            try
            {
                linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _disposeCts.Token);
            }
            catch (ObjectDisposedException)
            {
                throw new ObjectDisposedException(nameof(GrpcBrokerConsumeStream));
            }

            await _writeLock.WaitAsync(linkedCts.Token).ConfigureAwait(false);
            lockAcquired = true;

            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            cancellationToken.ThrowIfCancellationRequested();
            if (_requestsCompleted)
            {
                throw new InvalidOperationException("ConsumeStream request stream has already been completed.");
            }

            // Never pass a per-delivery CancellationToken (e.g. lease heartbeat cancellation) to RequestStream.WriteAsync,
            // because Grpc.Net.Client cancels the entire duplex HTTP/2 call if that token fires mid-write.
            await _call.RequestStream.WriteAsync(frame, _disposeCts.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (Volatile.Read(ref _disposed) != 0 && !cancellationToken.IsCancellationRequested)
        {
            throw new ObjectDisposedException(nameof(GrpcBrokerConsumeStream));
        }
        finally
        {
            if (lockAcquired)
            {
                _writeLock.Release();
            }

            linkedCts?.Dispose();
        }
    }
}
