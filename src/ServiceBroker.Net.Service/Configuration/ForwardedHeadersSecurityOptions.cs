namespace ServiceBroker.Net.Service.Configuration;

/// <summary>
/// Defines fail-closed trusted reverse-proxy header authentication options for the Management API and WebUI.
/// </summary>
public sealed class ForwardedHeadersSecurityOptions
{
    /// <summary>
    /// Gets or sets the HTTP request header supplying the authenticated username (default <c>"X-Forwarded-User"</c>).
    /// </summary>
    public string UserHeaderName { get; set; } = ServiceBrokerServiceDefaults.DefaultForwardedUserHeaderName;

    /// <summary>
    /// Gets or sets the HTTP request header supplying role assignments (default <c>"X-Forwarded-Roles"</c>).
    /// </summary>
    public string RolesHeaderName { get; set; } = ServiceBrokerServiceDefaults.DefaultForwardedRolesHeaderName;

    /// <summary>
    /// Gets or sets the delimiters used to split multiple role values in <see cref="RolesHeaderName"/>
    /// (default <c>[",", ";", " "]</c>).
    /// </summary>
    public List<string> RoleDelimiters { get; set; } = [.. ServiceBrokerServiceDefaults.DefaultForwardedRoleDelimiters];

    /// <summary>
    /// Gets or sets the allowlist of exact reverse-proxy peer IP addresses permitted to assert identity headers.
    /// </summary>
    public List<string> TrustedProxies { get; set; } = [];

    /// <summary>
    /// Gets or sets the allowlist of reverse-proxy CIDR networks permitted to assert identity headers.
    /// Catch-all prefixes (<c>0.0.0.0/0</c>, <c>::/0</c>) are rejected by startup validation.
    /// </summary>
    public List<string> TrustedNetworks { get; set; } = [];

    /// <summary>
    /// Gets or sets the maximum number of forwarded proxy hops processed (default <c>1</c>, valid range <c>[1, 10]</c>).
    /// </summary>
    public int TrustForwardLimit { get; set; } = ServiceBrokerServiceDefaults.DefaultTrustForwardLimit;

    /// <summary>
    /// Gets or sets whether proxied requests must resolve to the <c>https</c> scheme (via <c>ForwardedHeadersMiddleware</c>)
    /// in all environments (default <see langword="true"/>). Disabling this emits startup warning <c>EventId 6102</c> outside <c>Development</c>.
    /// </summary>
    public bool RequireHttpsForwardedProto { get; set; } = true;
}
