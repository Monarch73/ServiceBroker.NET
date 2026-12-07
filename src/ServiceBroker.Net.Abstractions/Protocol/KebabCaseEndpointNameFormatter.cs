namespace ServiceBroker.Net.Protocol;

/// <summary>
/// Default kebab-case receive endpoint name formatter (e.g., <c>OrderSubmittedConsumer</c> -> <c>order-submitted</c>, <c>FR-017</c>).
/// </summary>
public sealed class KebabCaseEndpointNameFormatter : IEndpointNameFormatter
{
    /// <inheritdoc />
    public string FormatEndpointName(Type consumerType)
    {
        ArgumentNullException.ThrowIfNull(consumerType);

        string name = consumerType.Name;
        const string suffix = "Consumer";
        if (name.Length > suffix.Length && name.EndsWith(suffix, StringComparison.Ordinal))
        {
            name = name[..^suffix.Length];
        }

        return DefaultMessageTypeNameFormatter.ToKebabCase(name);
    }
}
