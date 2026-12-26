namespace ServiceBroker.Net.Sagas;

/// <summary>
/// Flags modifying the evaluation semantics of a <c>CompositeEvent</c> declaration.
/// </summary>
[Flags]
public enum CompositeEventOptions
{
    /// <summary>
    /// Default behavior: constituent events are evaluated only outside the <c>Initial</c> state.
    /// </summary>
    None = 0,

    /// <summary>
    /// Allows constituent events to participate while the saga is in the <c>Initial</c> state.
    /// </summary>
    IncludeInitial = 1,
}
