namespace ServiceBroker.Net.Sagas.Configuration;

internal sealed class CompiledCompositeEvent<TState>(
    SagaEvent compositeEvent,
    Func<TState, int> getFlags,
    Action<TState, int> setFlags,
    IReadOnlyDictionary<string, int> constituentBitMasks,
    int allBitsMask,
    CompositeEventOptions options)
    where TState : class, ISagaState
{
    public SagaEvent CompositeEvent { get; } = compositeEvent;

    public Func<TState, int> GetFlags { get; } = getFlags;

    public Action<TState, int> SetFlags { get; } = setFlags;

    public IReadOnlyDictionary<string, int> ConstituentBitMasks { get; } = constituentBitMasks;

    public int AllBitsMask { get; } = allBitsMask;

    public CompositeEventOptions Options { get; } = options;
}
