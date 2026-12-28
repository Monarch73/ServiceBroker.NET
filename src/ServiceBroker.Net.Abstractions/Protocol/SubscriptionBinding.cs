using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Protocol;

/// <summary>
/// Immutable, validated binding of an endpoint to a message type with an optional topic pattern and optional header filters.
/// When both are declared, both must match.
/// </summary>
public sealed record SubscriptionBinding
{
    private SubscriptionBinding(
        string messageTypeUrn,
        string? routingKeyPattern,
        IReadOnlyDictionary<string, string>? headerFilters,
        HeaderMatchMode headerMatchMode)
    {
        MessageTypeUrn = messageTypeUrn;
        RoutingKeyPattern = routingKeyPattern;
        HeaderFilters = headerFilters;
        HeaderMatchMode = headerFilters is null ? HeaderMatchMode.All : headerMatchMode;
        BindingKey = SubscriptionBindingKey.Compute(routingKeyPattern, headerFilters, headerMatchMode);
        PatternSegments = routingKeyPattern?.Split(RoutingKeyValidator.SegmentSeparator) ?? [];
        HeaderFilterEntries = headerFilters is null ? [] : [.. headerFilters];
    }

    /// <summary>Gets the logical URN of the bound message type.</summary>
    public string MessageTypeUrn { get; }

    /// <summary>Gets the deterministic key computed by <see cref="SubscriptionBindingKey"/> (empty when unfiltered).</summary>
    public string BindingKey { get; }

    /// <summary>Gets the normalized topic pattern, or <see langword="null"/> when any routing key matches.</summary>
    public string? RoutingKeyPattern { get; }

    /// <summary>Gets the read-only exact-value header filters with case-insensitive keys, or <see langword="null"/> when there are none.</summary>
    public IReadOnlyDictionary<string, string>? HeaderFilters { get; }

    /// <summary>
    /// Gets how multiple <see cref="HeaderFilters"/> are combined; always <see cref="HeaderMatchMode.All"/> without header filters.
    /// </summary>
    public HeaderMatchMode HeaderMatchMode { get; }

    /// <summary>Gets a value indicating whether this binding has a topic pattern or header filters.</summary>
    public bool IsFiltered => RoutingKeyPattern is not null || HeaderFilters is not null;

    /// <summary>Gets the pattern split once at construction so matching does not allocate (empty without a pattern).</summary>
    internal string[] PatternSegments { get; }

    /// <summary>Gets <see cref="HeaderFilters"/> as an array so matching does not allocate an enumerator.</summary>
    internal KeyValuePair<string, string>[] HeaderFilterEntries { get; }

    /// <summary>
    /// Creates a catch-all binding that matches every message of the given type.
    /// </summary>
    /// <param name="messageTypeUrn">The logical URN message type identifier.</param>
    /// <returns>The unfiltered binding.</returns>
    public static SubscriptionBinding CreateUnfiltered(string messageTypeUrn) => Create(messageTypeUrn);

    /// <summary>
    /// Creates a binding after validating and normalizing its filters.
    /// </summary>
    /// <param name="messageTypeUrn">The logical URN message type identifier.</param>
    /// <param name="routingKeyPattern">Optional topic pattern; <see langword="null"/> matches any routing key.</param>
    /// <param name="headerFilters">Optional exact-value header filters; keys may contain only printable ASCII characters.</param>
    /// <param name="headerMatchMode">How multiple header filters are combined.</param>
    /// <returns>The validated binding.</returns>
    /// <exception cref="ServiceBrokerConfigurationException">Thrown when the URN, the pattern, a header filter, or the match mode is invalid.</exception>
    public static SubscriptionBinding Create(
        string messageTypeUrn,
        string? routingKeyPattern = null,
        IEnumerable<KeyValuePair<string, string>>? headerFilters = null,
        HeaderMatchMode headerMatchMode = HeaderMatchMode.All)
    {
        DefaultMessageTypeNameFormatter.ValidateUrn(messageTypeUrn, requireCanonicalMessageFormat: false);
        if (!Enum.IsDefined(headerMatchMode))
        {
            throw new ServiceBrokerConfigurationException($"Header match mode '{headerMatchMode}' is not supported.");
        }

        return new SubscriptionBinding(
            messageTypeUrn,
            routingKeyPattern is null ? null : RoutingKeyValidator.ValidateAndNormalizePattern(routingKeyPattern),
            RoutingKeyValidator.ValidateAndNormalizeHeaderFilters(headerFilters),
            headerMatchMode);
    }

    /// <summary>
    /// Compares by value. <see cref="BindingKey"/> stands in for the pattern, header filters, and match mode, because the
    /// filter collections would otherwise be compared by reference.
    /// </summary>
    /// <param name="other">The binding to compare with.</param>
    /// <returns><see langword="true"/> when both bindings are equivalent; otherwise <see langword="false"/>.</returns>
    public bool Equals(SubscriptionBinding? other) =>
        other is not null
        && string.Equals(MessageTypeUrn, other.MessageTypeUrn, StringComparison.Ordinal)
        && string.Equals(BindingKey, other.BindingKey, StringComparison.Ordinal);

    /// <inheritdoc />
    public override int GetHashCode() => HashCode.Combine(MessageTypeUrn, BindingKey);
}
