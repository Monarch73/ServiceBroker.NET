namespace ServiceBroker.Net.Sagas.Configuration;

/// <summary>
/// Closure-style value container enabling EF Core to parameterize correlated lookup values
/// in generated SQL queries (avoiding literal constants and plan-cache pollution).
/// </summary>
/// <typeparam name="TProperty">The correlated property value type.</typeparam>
internal sealed class ParameterBox<TProperty>(TProperty value)
{
    public TProperty Value { get; } = value;
}
