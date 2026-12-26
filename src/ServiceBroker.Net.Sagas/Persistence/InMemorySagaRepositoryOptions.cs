namespace ServiceBroker.Net.Sagas.Persistence;

/// <summary>
/// Configuration options controlling <see cref="InMemorySagaRepository{TState}"/> behavior.
/// </summary>
public sealed class InMemorySagaRepositoryOptions
{
    /// <summary>
    /// Gets or sets a value indicating whether reads and behavior executions receive a JSON-cloned
    /// snapshot so callers cannot mutate live stored state outside committed repository calls.
    /// Defaults to <see langword="true"/>.
    /// </summary>
    /// <remarks>
    /// Setting this property to <see langword="false"/> skips JSON snapshot cloning and exposes live
    /// stored instances directly, which requires care with concurrent <c>CorrelateBy</c> predicates
    /// and external mutations. Conversely, when enabled, JSON round-tripping does not preserve
    /// properties with non-public setters.
    /// </remarks>
    public bool CloneOnRead { get; set; } = true;
}
