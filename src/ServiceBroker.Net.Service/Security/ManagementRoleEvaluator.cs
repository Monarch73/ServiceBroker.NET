using Microsoft.Extensions.Options;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Evaluates hierarchical Management API RBAC role tiers, payload-inspection privileges,
/// and effective UI/API capability matrices with defense-in-depth operational overrides.
/// </summary>
internal sealed class ManagementRoleEvaluator
{
    private readonly HashSet<string> _viewerRoles;
    private readonly HashSet<string> _operatorRoles;
    private readonly HashSet<string> _adminRoles;
    private readonly HashSet<string> _payloadReaderRoles;

    public ManagementRoleEvaluator(IOptions<BrokerSecurityOptions> securityOptions)
    {
        ArgumentNullException.ThrowIfNull(securityOptions);

        ManagementRoleMappingOptions mapping = securityOptions.Value.Management.Roles ?? new ManagementRoleMappingOptions();
        _viewerRoles = BuildRoleSet(mapping.ViewerRoles);
        _operatorRoles = BuildRoleSet(mapping.OperatorRoles);
        _adminRoles = BuildRoleSet(mapping.AdminRoles);
        _payloadReaderRoles = BuildRoleSet(mapping.PayloadReaderRoles);
    }

    public bool HasViewer(BrokerPrincipal principal)
    {
        ArgumentNullException.ThrowIfNull(principal);
        return principal.IsAuthenticated && (HasAnyRole(principal.Roles, _viewerRoles) || HasOperator(principal));
    }

    public bool HasOperator(BrokerPrincipal principal)
    {
        ArgumentNullException.ThrowIfNull(principal);
        return principal.IsAuthenticated && (HasAnyRole(principal.Roles, _operatorRoles) || HasAdmin(principal));
    }

    public bool HasAdmin(BrokerPrincipal principal)
    {
        ArgumentNullException.ThrowIfNull(principal);
        return principal.IsAuthenticated && HasAnyRole(principal.Roles, _adminRoles);
    }

    public bool HasPayloadReader(BrokerPrincipal principal)
    {
        ArgumentNullException.ThrowIfNull(principal);
        return principal.IsAuthenticated && (HasAnyRole(principal.Roles, _payloadReaderRoles) || HasAdmin(principal));
    }

    public bool HasTier(BrokerPrincipal principal, ManagementRoleTier tier)
    {
        ArgumentNullException.ThrowIfNull(principal);

        return tier switch
        {
            ManagementRoleTier.Viewer => HasViewer(principal),
            ManagementRoleTier.Operator => HasOperator(principal),
            ManagementRoleTier.Admin => HasAdmin(principal),
            _ => false,
        };
    }

    public ManagementCapabilitiesDto BuildCapabilities(
        BrokerPrincipal principal,
        ManagementOptions managementOptions,
        ManagementAuthMode mode)
    {
        ArgumentNullException.ThrowIfNull(principal);
        ArgumentNullException.ThrowIfNull(managementOptions);

        bool canView;
        bool canOperate;
        bool canAdmin;
        bool canInspectPayloads;

        if (mode == ManagementAuthMode.Anonymous)
        {
            canView = true;
            canOperate = true;
            canAdmin = true;
            canInspectPayloads = managementOptions.EnablePayloadInspection;
        }
        else
        {
            canView = HasViewer(principal);
            canOperate = HasOperator(principal);
            canAdmin = HasAdmin(principal);
            canInspectPayloads = managementOptions.EnablePayloadInspection && HasPayloadReader(principal);
        }

        bool canMutate = !managementOptions.ReadOnlyMode;

        return new ManagementCapabilitiesDto(
            CanView: canView,
            CanExportTopologyScript: canView,
            CanValidateTopology: canOperate,
            CanReplayDlq: canOperate && canMutate,
            CanPurgeDlq: canOperate && canMutate,
            CanCancelScheduled: canOperate && canMutate,
            CanDeleteSubscriptions: canOperate && canMutate,
            CanCleanupDialogs: canAdmin && canMutate && managementOptions.AllowAdministrativeDialogCleanup,
            CanInspectPayloads: canInspectPayloads,
            CanManageRecurringSchedules: canOperate && canMutate);
    }

    private static HashSet<string> BuildRoleSet(List<string>? configuredRoles)
    {
        var result = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        if (configuredRoles is null)
        {
            return result;
        }

        foreach (string role in configuredRoles)
        {
            if (!string.IsNullOrWhiteSpace(role))
            {
                result.Add(role.Trim());
            }
        }

        return result;
    }

    private static bool HasAnyRole(IReadOnlySet<string> principalRoles, HashSet<string> requiredRoles)
    {
        if (principalRoles.Count == 0 || requiredRoles.Count == 0)
        {
            return false;
        }

        foreach (string role in principalRoles)
        {
            if (requiredRoles.Contains(role))
            {
                return true;
            }
        }

        return false;
    }
}
