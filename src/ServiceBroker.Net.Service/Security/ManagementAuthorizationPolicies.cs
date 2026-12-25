namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Named ASP.NET Core authorization policy constants for hierarchical Management API RBAC.
/// </summary>
internal static class ManagementAuthorizationPolicies
{
    public const string Viewer = "ServiceBrokerManagementViewer";
    public const string Operator = "ServiceBrokerManagementOperator";
    public const string Admin = "ServiceBrokerManagementAdmin";
}
