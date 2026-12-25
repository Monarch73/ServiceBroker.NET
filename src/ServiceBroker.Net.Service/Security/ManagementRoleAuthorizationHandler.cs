using Microsoft.AspNetCore.Authorization;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Evaluates <see cref="ManagementRoleRequirement"/> policies using <see cref="BrokerPrincipalResolver"/>
/// and <see cref="ManagementRoleEvaluator"/>, auto-succeeding in <see cref="ManagementAuthMode.Anonymous"/> mode.
/// </summary>
internal sealed class ManagementRoleAuthorizationHandler(
    IOptions<BrokerSecurityOptions> securityOptions,
    BrokerPrincipalResolver principalResolver,
    ManagementRoleEvaluator roleEvaluator)
    : AuthorizationHandler<ManagementRoleRequirement>
{
    private readonly IOptions<BrokerSecurityOptions> _securityOptions =
        securityOptions ?? throw new ArgumentNullException(nameof(securityOptions));
    private readonly BrokerPrincipalResolver _principalResolver =
        principalResolver ?? throw new ArgumentNullException(nameof(principalResolver));
    private readonly ManagementRoleEvaluator _roleEvaluator =
        roleEvaluator ?? throw new ArgumentNullException(nameof(roleEvaluator));

    protected override Task HandleRequirementAsync(
        AuthorizationHandlerContext context,
        ManagementRoleRequirement requirement)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(requirement);

        ManagementAuthMode mode = _securityOptions.Value.Management.Mode;
        if (mode == ManagementAuthMode.Anonymous)
        {
            context.Succeed(requirement);
            return Task.CompletedTask;
        }

        string? fallbackScheme = BrokerSecuritySchemes.ResolveManagementScheme(mode);
        BrokerPrincipal principal = _principalResolver.ResolveForManagement(context.User, fallbackScheme);
        if (_roleEvaluator.HasTier(principal, requirement.Tier))
        {
            context.Succeed(requirement);
        }

        return Task.CompletedTask;
    }
}
