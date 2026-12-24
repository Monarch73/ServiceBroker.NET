namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Represents an authenticated or anonymous gRPC client identity evaluated against broker ACL policies.
/// </summary>
/// <param name="IsAuthenticated">Whether the principal was authenticated by an active gRPC auth scheme.</param>
/// <param name="PrincipalId">The logical principal identifier (or <c>"anonymous"</c> when unauthenticated).</param>
/// <param name="AuthenticationScheme">The authentication scheme name that produced this identity.</param>
/// <param name="Roles">The case-insensitive set of roles and scopes granted to this principal.</param>
internal sealed record BrokerPrincipal(
    bool IsAuthenticated,
    string PrincipalId,
    string AuthenticationScheme,
    IReadOnlySet<string> Roles)
{
    private static readonly IReadOnlySet<string> EmptyRoles = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

    public static readonly BrokerPrincipal Anonymous = new(
        IsAuthenticated: false,
        PrincipalId: "anonymous",
        AuthenticationScheme: "None",
        Roles: EmptyRoles);
}
