using Grpc.Core;

namespace ServiceBroker.Net.Service.Grpc;

/// <summary>
/// Wraps an <see cref="IAsyncStreamReader{T}"/> after peeking its first frame so downstream
/// handlers receive the exact initial frame followed by the remaining stream frames.
/// </summary>
/// <typeparam name="T">The stream frame message type.</typeparam>
internal sealed class PreloadedAsyncStreamReader<T>(T firstItem, IAsyncStreamReader<T> inner) : IAsyncStreamReader<T>
{
    private const int StateBeforeFirst = 0;
    private const int StateOnFirst = 1;
    private const int StateDelegated = 2;

    private readonly T _firstItem = firstItem;
    private readonly IAsyncStreamReader<T> _inner = inner ?? throw new ArgumentNullException(nameof(inner));
    private int _state = StateBeforeFirst;

    public T Current => _state == StateOnFirst ? _firstItem : _inner.Current;

    public Task<bool> MoveNext(CancellationToken cancellationToken)
    {
        if (_state == StateBeforeFirst)
        {
            _state = StateOnFirst;
            return Task.FromResult(true);
        }

        _state = StateDelegated;
        return _inner.MoveNext(cancellationToken);
    }
}
