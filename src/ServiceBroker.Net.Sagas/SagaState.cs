namespace ServiceBroker.Net.Sagas;

/// <summary>
/// Represents a named state declared on a <see cref="ServiceBrokerStateMachine{TState}"/>.
/// </summary>
public sealed class SagaState : IEquatable<SagaState>
{
    /// <summary>
    /// Initializes a new instance of the <see cref="SagaState"/> class.
    /// </summary>
    /// <param name="name">The non-empty state name.</param>
    public SagaState(string name)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(name);
        Name = name;
    }

    /// <summary>
    /// Gets the logical name of this state.
    /// </summary>
    public string Name { get; }

    /// <inheritdoc />
    public bool Equals(SagaState? other) =>
        other is not null && StringComparer.Ordinal.Equals(Name, other.Name);

    /// <inheritdoc />
    public override bool Equals(object? obj) => Equals(obj as SagaState);

    /// <inheritdoc />
    public override int GetHashCode() => StringComparer.Ordinal.GetHashCode(Name);

    /// <inheritdoc />
    public override string ToString() => Name;

    /// <summary>
    /// Determines whether two <see cref="SagaState"/> instances represent the same named state.
    /// </summary>
    public static bool operator ==(SagaState? left, SagaState? right) =>
        Equals(left, right);

    /// <summary>
    /// Determines whether two <see cref="SagaState"/> instances represent different named states.
    /// </summary>
    public static bool operator !=(SagaState? left, SagaState? right) =>
        !Equals(left, right);
}
