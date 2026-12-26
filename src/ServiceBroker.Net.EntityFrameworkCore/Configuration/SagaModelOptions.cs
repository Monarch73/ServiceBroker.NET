using ServiceBroker.Net.Sagas;

namespace ServiceBroker.Net.EntityFrameworkCore.Configuration;

/// <summary>
/// Model-mapping options controlling relational table name, schema, and state column length
/// for a persisted saga state entity <typeparamref name="TState"/>.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
public sealed class SagaModelOptions<TState>
    where TState : class, ISagaState
{
    /// <summary>
    /// Default maximum column length for <see cref="ISagaState.CurrentState"/>.
    /// </summary>
    public const int DefaultCurrentStateMaxLength = 64;

    /// <summary>
    /// Gets or sets the optional database schema containing the saga state table.
    /// When <see langword="null"/>, EF Core uses the model's default schema.
    /// </summary>
    public string? Schema { get; set; }

    /// <summary>
    /// Gets or sets the table name mapped to <typeparamref name="TState"/>.
    /// Defaults to the CLR type name of <typeparamref name="TState"/>.
    /// </summary>
    public string TableName
    {
        get;
        set
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(value);
            field = value;
        }
    } = typeof(TState).Name;

    /// <summary>
    /// Gets or sets the maximum column length for <see cref="ISagaState.CurrentState"/>.
    /// </summary>
    public int CurrentStateMaxLength
    {
        get;
        set
        {
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(value, 0);
            field = value;
        }
    } = DefaultCurrentStateMaxLength;
}
