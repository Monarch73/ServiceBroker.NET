using System.Text.Json;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Authorization.Policy;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Writes consistent RFC 7807 <see cref="ProblemDetails"/> JSON responses for Management RBAC
/// challenges (<c>401</c>) and forbids (<c>403</c>), logging <c>EventId 6105</c> and recording
/// bounded-cardinality denial metrics while delegating non-Management endpoints to ASP.NET Core defaults.
/// </summary>
internal sealed partial class ManagementAuthorizationMiddlewareResultHandler(
    IOptions<BrokerSecurityOptions> securityOptions,
    BrokerPrincipalResolver principalResolver,
    ILogger<ManagementAuthorizationMiddlewareResultHandler> logger)
    : IAuthorizationMiddlewareResultHandler
{
    private const string ProblemJsonContentType = "application/problem+json";
    private const string UnauthorizedTitle = "Authentication required";
    private const string UnauthorizedDetail = "A valid authenticated Management identity is required to access this resource.";
    private const string ForbiddenTitle = "Access denied";

    private static readonly JsonSerializerOptions ProblemJsonOptions = new(JsonSerializerDefaults.Web);

    private readonly AuthorizationMiddlewareResultHandler _defaultHandler = new();
    private readonly IOptions<BrokerSecurityOptions> _securityOptions =
        securityOptions ?? throw new ArgumentNullException(nameof(securityOptions));
    private readonly BrokerPrincipalResolver _principalResolver =
        principalResolver ?? throw new ArgumentNullException(nameof(principalResolver));
    private readonly ILogger<ManagementAuthorizationMiddlewareResultHandler> _logger =
        logger ?? throw new ArgumentNullException(nameof(logger));

    public async Task HandleAsync(
        RequestDelegate next,
        HttpContext context,
        AuthorizationPolicy policy,
        PolicyAuthorizationResult authorizeResult)
    {
        ArgumentNullException.ThrowIfNull(next);
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(policy);
        ArgumentNullException.ThrowIfNull(authorizeResult);

        ManagementRoleRequirement? highestRequirement = GetHighestManagementRequirement(policy);
        if (highestRequirement is null)
        {
            await _defaultHandler.HandleAsync(next, context, policy, authorizeResult).ConfigureAwait(false);
            return;
        }

        if (authorizeResult.Challenged)
        {
            await WriteProblemDetailsAsync(
                context,
                StatusCodes.Status401Unauthorized,
                UnauthorizedTitle,
                UnauthorizedDetail).ConfigureAwait(false);
            return;
        }

        if (authorizeResult.Forbidden)
        {
            string requiredRole = highestRequirement.Tier.ToString();
            ManagementAuthMode mode = _securityOptions.Value.Management.Mode;
            string? activeScheme = BrokerSecuritySchemes.ResolveManagementScheme(mode);
            BrokerPrincipal principal = _principalResolver.ResolveForManagement(context.User, activeScheme);
            string scheme = string.IsNullOrWhiteSpace(principal.AuthenticationScheme)
                ? activeScheme ?? "None"
                : principal.AuthenticationScheme;

            LogAuthorizationDenied(
                _logger,
                principal.PrincipalId,
                scheme,
                requiredRole,
                context.Request.Method,
                context.Request.Path.Value ?? string.Empty);

            ServiceBrokerMetrics.RecordAuthorizationDenied(
                $"management.{requiredRole.ToLowerInvariant()}",
                scheme);

            await WriteProblemDetailsAsync(
                context,
                StatusCodes.Status403Forbidden,
                ForbiddenTitle,
                $"The caller does not have the required '{requiredRole}' role to access this resource.").ConfigureAwait(false);
            return;
        }

        await _defaultHandler.HandleAsync(next, context, policy, authorizeResult).ConfigureAwait(false);
    }

    internal static async Task WriteProblemDetailsAsync(
        HttpContext httpContext,
        int statusCode,
        string title,
        string detail)
    {
        ArgumentNullException.ThrowIfNull(httpContext);

        if (httpContext.Response.HasStarted)
        {
            return;
        }

        httpContext.Response.StatusCode = statusCode;
        httpContext.Response.ContentType = ProblemJsonContentType;

        var problem = new ProblemDetails
        {
            Status = statusCode,
            Title = title,
            Detail = detail,
        };

        await JsonSerializer.SerializeAsync(
            httpContext.Response.Body,
            problem,
            ProblemJsonOptions,
            httpContext.RequestAborted).ConfigureAwait(false);
    }

    private static ManagementRoleRequirement? GetHighestManagementRequirement(AuthorizationPolicy policy)
    {
        ManagementRoleRequirement? highest = null;
        for (int i = 0; i < policy.Requirements.Count; i++)
        {
            if (policy.Requirements[i] is ManagementRoleRequirement req
                && (highest is null || req.Tier > highest.Tier))
            {
                highest = req;
            }
        }

        return highest;
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.ManagementAuthorizationDenied,
        EventName = "ManagementAuthorizationDenied",
        Level = LogLevel.Warning,
        Message = "Management authorization denied for principal '{PrincipalId}' (scheme='{Scheme}', requiredRole='{RequiredRole}') on {Method} {Path}.")]
    private static partial void LogAuthorizationDenied(
        ILogger logger,
        string principalId,
        string scheme,
        string requiredRole,
        string method,
        string path);
}
