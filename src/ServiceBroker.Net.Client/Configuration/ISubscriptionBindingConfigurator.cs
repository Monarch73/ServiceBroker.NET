using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Configuration;

/// <summary>
/// Fluent configurator for declaring topic wildcard and header filters on a subscription binding.
/// When both a routing key pattern and header filters are specified on the same binding, both must match (logical AND).
/// </summary>
public interface ISubscriptionBindingConfigurator
{
    /// <summary>
    /// Sets the dot-delimited topic routing key pattern (<c>*</c> matches one segment, <c>#</c> matches zero or more segments).
    /// </summary>
    /// <param name="pattern">The topic routing key pattern.</param>
    /// <returns>The updated configurator.</returns>
    ISubscriptionBindingConfigurator WithRoutingKey(string pattern);

    /// <summary>
    /// Adds an exact-value header filter to this subscription binding.
    /// </summary>
    /// <param name="key">The case-insensitive header key (printable ASCII only; <c>sb-*</c> system headers are allowed for read-only matching).</param>
    /// <param name="value">The exact case-sensitive header value to match.</param>
    /// <returns>The updated configurator.</returns>
    ISubscriptionBindingConfigurator WithHeader(string key, string value);

    /// <summary>
    /// Adds multiple exact-value header filters and sets how they are combined.
    /// </summary>
    /// <param name="headers">The header filters to add.</param>
    /// <param name="matchMode">Whether all filters (<see cref="HeaderMatchMode.All"/>) or at least one filter (<see cref="HeaderMatchMode.Any"/>) must match.</param>
    /// <returns>The updated configurator.</returns>
    ISubscriptionBindingConfigurator WithHeaders(
        IEnumerable<KeyValuePair<string, string>> headers,
        HeaderMatchMode matchMode = HeaderMatchMode.All);

    /// <summary>
    /// Sets how multiple header filters declared on this binding are combined.
    /// </summary>
    /// <param name="matchMode">The header match mode (<see cref="HeaderMatchMode.All"/> or <see cref="HeaderMatchMode.Any"/>).</param>
    /// <returns>The updated configurator.</returns>
    ISubscriptionBindingConfigurator WithHeaderMatchMode(HeaderMatchMode matchMode);
}
