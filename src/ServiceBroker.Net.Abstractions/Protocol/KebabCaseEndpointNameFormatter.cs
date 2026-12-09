namespace ServiceBroker.Net.Protocol;

/// <summary>
/// Default kebab-case receive endpoint name formatter (e.g., <c>OrderSubmittedConsumer</c> -> <c>order-submitted</c>, <c>FR-017</c>).
/// </summary>
public sealed class KebabCaseEndpointNameFormatter : IEndpointNameFormatter
{
    private const string ConsumerSuffix = "Consumer";

    /// <inheritdoc />
    public string FormatEndpointName(Type consumerType)
    {
        ArgumentNullException.ThrowIfNull(consumerType);

        string name = consumerType.Name;
        if (name.Length > ConsumerSuffix.Length && name.EndsWith(ConsumerSuffix, StringComparison.Ordinal))
        {
            name = name[..^ConsumerSuffix.Length];
        }

        return DefaultMessageTypeNameFormatter.ToKebabCase(name);
    }
}
