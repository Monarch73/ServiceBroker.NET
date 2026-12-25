using Microsoft.AspNetCore.Authorization;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Authorization requirement representing the minimum hierarchical <see cref="ManagementRoleTier"/>
/// required to invoke a Management API endpoint or OpenAPI document.
/// </summary>
internal sealed class ManagementRoleRequirement(ManagementRoleTier tier) : IAuthorizationRequirement
{
    public ManagementRoleTier Tier { get; } = tier;
}
