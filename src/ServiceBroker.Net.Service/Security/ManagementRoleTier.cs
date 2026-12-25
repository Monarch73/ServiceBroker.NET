namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Represents the hierarchical RBAC authorization tiers for Management API endpoints.
/// </summary>
internal enum ManagementRoleTier
{
    Viewer = 0,
    Operator = 1,
    Admin = 2,
}
