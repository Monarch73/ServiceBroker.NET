namespace ServiceBroker.Net.Testing.Observation;

internal abstract class FilteredMessageProbeListBase<TItem> : IMessageProbeList<TItem>
{
    private readonly MessageProbeListBase<TItem> _source;
    private readonly Func<TItem, bool> _scopePredicate;

    protected FilteredMessageProbeListBase(
        MessageProbeListBase<TItem> source,
        Func<TItem, bool> scopePredicate)
    {
        ArgumentNullException.ThrowIfNull(source);
        ArgumentNullException.ThrowIfNull(scopePredicate);

        _source = source;
        _scopePredicate = scopePredicate;
    }

    public int Count => _source.CountMatching(_scopePredicate);

    public IReadOnlyList<TItem> Snapshot() =>
        [.. _source.Snapshot().Where(_scopePredicate)];

    public Task<bool> AnyAsync(Func<TItem, bool>? predicate = null, CancellationToken cancellationToken = default) =>
        _source.AnyAsync(Combine(predicate), cancellationToken);

    public Task<bool> AnyAsync<TMessage>(Func<TMessage, bool>? predicate = null, CancellationToken cancellationToken = default)
        where TMessage : class =>
        _source.AnyAsync(
            item => _scopePredicate(item) && ExtractMessage(item) is TMessage typed && (predicate is null || predicate(typed)),
            cancellationToken);

    public Task<TItem?> FirstOrDefaultAsync(Func<TItem, bool>? predicate = null, CancellationToken cancellationToken = default) =>
        _source.FirstOrDefaultAsync(Combine(predicate), cancellationToken);

    public Task<IReadOnlyList<TItem>> SelectAsync(Func<TItem, bool>? predicate = null, CancellationToken cancellationToken = default) =>
        _source.SelectAsync(Combine(predicate), cancellationToken);

    public Task<IReadOnlyList<TItem>> SelectAsync<TMessage>(Func<TMessage, bool>? predicate = null, CancellationToken cancellationToken = default)
        where TMessage : class =>
        _source.SelectAsync(
            item => _scopePredicate(item) && ExtractMessage(item) is TMessage typed && (predicate is null || predicate(typed)),
            cancellationToken);

    public void Clear() => _source.RemoveWhere(_scopePredicate);

    protected abstract object? ExtractMessage(TItem item);

    private Func<TItem, bool> Combine(Func<TItem, bool>? predicate) =>
        predicate is null ? _scopePredicate : item => _scopePredicate(item) && predicate(item);
}
