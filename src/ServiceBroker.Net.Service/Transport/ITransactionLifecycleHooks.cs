namespace ServiceBroker.Net.Service.Transport;

/// <summary>
/// Optional transaction capability allowing components that fall back onto a caller's active SQL transaction
/// to defer in-memory cache promotion until commit and undo per-savepoint state when a savepoint rolls back.
/// </summary>
internal interface ITransactionLifecycleHooks
{
    /// <summary>
    /// Registers callbacks scoped to the active savepoint (or outer transaction when no savepoint exists).
    /// <paramref name="onCommitted"/> runs strictly after the outer transaction commits;
    /// <paramref name="onSavepointRollback"/> runs immediately if the enclosing savepoint rolls back.
    /// </summary>
    void RegisterSavepointScopedHook(Action onCommitted, Action? onSavepointRollback = null);
}
