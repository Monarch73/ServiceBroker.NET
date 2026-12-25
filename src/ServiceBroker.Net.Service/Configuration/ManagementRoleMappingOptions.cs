namespace ServiceBroker.Net.Service.Configuration;

/// <summary>
/// Maps identity provider role or scope names to hierarchical Management API RBAC tiers
/// and optional payload-inspection privileges.
/// </summary>
public sealed class ManagementRoleMappingOptions
{
    /// <summary>
    /// Gets or sets the role names granting <c>Viewer</c> access (default <c>["viewer"]</c>).
    /// </summary>
    public List<string> ViewerRoles { get; set; } = [.. ServiceBrokerServiceDefaults.DefaultViewerRoles];

    /// <summary>
    /// Gets or sets the role names granting <c>Operator</c> access (implies <c>Viewer</c>, default <c>["operator"]</c>).
    /// </summary>
    public List<string> OperatorRoles { get; set; } = [.. ServiceBrokerServiceDefaults.DefaultOperatorRoles];

    /// <summary>
    /// Gets or sets the role names granting <c>Admin</c> access (implies <c>Operator</c>, <c>Viewer</c>, and payload reader, default <c>["admin"]</c>).
    /// </summary>
    public List<string> AdminRoles { get; set; } = [.. ServiceBrokerServiceDefaults.DefaultAdminRoles];

    /// <summary>
    /// Gets or sets the role names granting payload-inspection access when <see cref="ManagementOptions.EnablePayloadInspection"/>
    /// is enabled (default <c>["payload-reader", "payloadreader"]</c>).
    /// </summary>
    public List<string> PayloadReaderRoles { get; set; } = [.. ServiceBrokerServiceDefaults.DefaultPayloadReaderRoles];
}
