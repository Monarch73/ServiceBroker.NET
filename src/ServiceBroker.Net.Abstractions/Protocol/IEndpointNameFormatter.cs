namespace ServiceBroker.Net.Protocol;

/// <summary>
/// Formats convention-based receive endpoint names from consumer CLR types (<c>FR-017</c>).
/// </summary>
public interface IEndpointNameFormatter
{
    /// <summary>
    /// Formats a lowercase endpoint slug for <paramref name="consumerType"/>.
    /// </summary>
    /// <param name="consumerType">The consumer CLR type.</param>
    /// <returns>A valid lowercase endpoint name.</returns>
    string FormatEndpointName(Type consumerType);
}
