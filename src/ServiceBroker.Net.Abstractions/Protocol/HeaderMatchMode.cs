namespace ServiceBroker.Net.Protocol;

/// <summary>
/// Determines how multiple header filters on a single <see cref="SubscriptionBinding"/> are combined.
/// </summary>
public enum HeaderMatchMode
{
    /// <summary>Every header filter must match (default).</summary>
    All = 0,

    /// <summary>At least one header filter must match.</summary>
    Any = 1,
}
