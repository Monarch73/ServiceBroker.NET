using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Security;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Security;

namespace ServiceBroker.Net.Service.Management;

/// <summary>
/// Maps Management authentication session endpoints (<c>/api/v1/auth/me</c>, <c>/api/v1/auth/login</c>,
/// and <c>/api/v1/auth/logout</c>).
/// </summary>
internal static partial class ManagementAuthEndpoints
{
    public const string MePath = "/api/v1/auth/me";
    public const string LoginPath = "/api/v1/auth/login";
    public const string LogoutPath = "/api/v1/auth/logout";

    public static RouteGroupBuilder MapManagementAuthEndpoints(this RouteGroupBuilder group)
    {
        ArgumentNullException.ThrowIfNull(group);

        group.MapGet("/auth/me", GetAuthMeAsync)
            .WithName("GetAuthMe")
            .AllowAnonymous()
            .Produces<ManagementAuthMeDto>(StatusCodes.Status200OK);

        group.MapGet("/auth/login", Login)
            .WithName("LoginManagementOidc")
            .AllowAnonymous()
            .Produces(StatusCodes.Status302Found)
            .ProducesProblem(StatusCodes.Status404NotFound);

        group.MapPost("/auth/logout", LogoutAsync)
            .WithName("LogoutManagementOidc")
            .AllowAnonymous()
            .Produces(StatusCodes.Status200OK)
            .ProducesProblem(StatusCodes.Status403Forbidden)
            .ProducesProblem(StatusCodes.Status404NotFound);

        return group;
    }

    internal static string SanitizeReturnUrl(string? returnUrl)
    {
        if (string.IsNullOrEmpty(returnUrl) || returnUrl[0] != '/')
        {
            return "/";
        }

        if (returnUrl.Length > 1 && returnUrl[1] is '/' or '\\')
        {
            return "/";
        }

        foreach (char c in returnUrl)
        {
            if (char.IsControl(c))
            {
                return "/";
            }
        }

        return returnUrl;
    }

    private static async Task<IResult> GetAuthMeAsync(
        HttpContext httpContext,
        [FromServices] IOptions<BrokerSecurityOptions> securityOptions,
        [FromServices] IOptions<ManagementOptions> managementOptions,
        [FromServices] BrokerPrincipalResolver principalResolver,
        [FromServices] ManagementRoleEvaluator roleEvaluator)
    {
        httpContext.Response.Headers.CacheControl = "no-store";

        ManagementSecurityOptions management = securityOptions.Value.Management;
        ManagementOptions mgmtOpts = managementOptions.Value;

        if (management.Mode == ManagementAuthMode.Anonymous)
        {
            ManagementCapabilitiesDto anonymousCaps = roleEvaluator.BuildCapabilities(
                BrokerPrincipal.Anonymous,
                mgmtOpts,
                ManagementAuthMode.Anonymous);

            return Results.Ok(new ManagementAuthMeDto(
                IsAuthenticated: false,
                AuthMode: nameof(ManagementAuthMode.Anonymous),
                Principal: null,
                AuthenticationScheme: null,
                Roles: [],
                Capabilities: anonymousCaps));
        }

        string activeScheme = BrokerSecuritySchemes.ResolveManagementScheme(management.Mode)!;
        BrokerPrincipal principal = BrokerPrincipal.Anonymous;

        if (HasPresentedCredentials(httpContext, management))
        {
            AuthenticateResult authResult = await httpContext
                .AuthenticateAsync(activeScheme)
                .ConfigureAwait(false);
            if (authResult.Succeeded && authResult.Principal is not null)
            {
                principal = principalResolver.ResolveForManagement(authResult.Principal, activeScheme);
            }
        }

        string[] sortedRoles = principal.IsAuthenticated
            ? [.. principal.Roles.OrderBy(static r => r, StringComparer.OrdinalIgnoreCase)]
            : [];

        ManagementCapabilitiesDto capabilities = roleEvaluator.BuildCapabilities(
            principal,
            mgmtOpts,
            management.Mode);

        string? loginUrl = management.Mode == ManagementAuthMode.OpenIdConnect ? LoginPath : null;
        string? logoutUrl = management.Mode == ManagementAuthMode.OpenIdConnect ? LogoutPath : null;

        return Results.Ok(new ManagementAuthMeDto(
            IsAuthenticated: principal.IsAuthenticated,
            AuthMode: management.Mode.ToString(),
            Principal: principal.IsAuthenticated ? principal.PrincipalId : null,
            AuthenticationScheme: principal.IsAuthenticated ? principal.AuthenticationScheme : null,
            Roles: sortedRoles,
            Capabilities: capabilities,
            LoginUrl: loginUrl,
            LogoutUrl: logoutUrl));
    }

    private static IResult Login(
        [FromQuery] string? returnUrl,
        [FromServices] IOptions<BrokerSecurityOptions> securityOptions)
    {
        if (securityOptions.Value.Management.Mode != ManagementAuthMode.OpenIdConnect)
        {
            return Results.Problem(
                title: "Interactive login unavailable",
                detail: "OpenID Connect login is only available when Management authentication mode is OpenIdConnect.",
                statusCode: StatusCodes.Status404NotFound);
        }

        string safeReturnUrl = SanitizeReturnUrl(returnUrl);
        return Results.Challenge(
            new AuthenticationProperties { RedirectUri = safeReturnUrl },
            [BrokerSecuritySchemes.ManagementOidc]);
    }

    private static async Task<IResult> LogoutAsync(
        HttpContext httpContext,
        [FromServices] IOptions<BrokerSecurityOptions> securityOptions,
        [FromServices] BrokerPrincipalResolver principalResolver,
        [FromServices] ILoggerFactory loggerFactory)
    {
        if (securityOptions.Value.Management.Mode != ManagementAuthMode.OpenIdConnect)
        {
            return Results.Problem(
                title: "Interactive logout unavailable",
                detail: "OpenID Connect logout is only available when Management authentication mode is OpenIdConnect.",
                statusCode: StatusCodes.Status404NotFound);
        }

        AuthenticateResult authResult = await httpContext
            .AuthenticateAsync(BrokerSecuritySchemes.ManagementCookie)
            .ConfigureAwait(false);
        BrokerPrincipal principal = BrokerPrincipal.Anonymous;
        if (authResult.Succeeded && authResult.Principal is not null)
        {
            httpContext.User = authResult.Principal;
            principal = principalResolver.ResolveForManagement(authResult.Principal, BrokerSecuritySchemes.ManagementCookie);
        }

        await httpContext.SignOutAsync(BrokerSecuritySchemes.ManagementCookie).ConfigureAwait(false);

        ILogger logger = loggerFactory.CreateLogger(typeof(ManagementAuthEndpoints).FullName!);
        LogSessionSignedOut(logger, principal.PrincipalId, BrokerSecuritySchemes.ManagementCookie);

        return Results.Ok(new { signedOut = true });
    }

    private static bool HasPresentedCredentials(HttpContext httpContext, ManagementSecurityOptions management) =>
        management.Mode switch
        {
            ManagementAuthMode.ApiKey =>
                httpContext.Request.Headers.ContainsKey(BrokerSecurityHeaders.ManagementApiKeyHeaderName),
            ManagementAuthMode.JwtBearer =>
                httpContext.Request.Headers.ContainsKey(BrokerSecurityHeaders.AuthorizationHeaderName),
            ManagementAuthMode.OpenIdConnect =>
                management.OpenIdConnect is { } oidc
                && httpContext.Request.Cookies.ContainsKey(oidc.CookieName),
            ManagementAuthMode.ForwardedHeaders =>
                management.ForwardedHeaders is { } forwarded
                && httpContext.Request.Headers.ContainsKey(forwarded.UserHeaderName),
            _ => false,
        };

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.ManagementSessionSignedOut,
        EventName = "ManagementSessionSignedOut",
        Level = LogLevel.Information,
        Message = "Management session signed out for principal '{PrincipalId}' (scheme='{Scheme}').")]
    private static partial void LogSessionSignedOut(ILogger logger, string principalId, string scheme);
}
