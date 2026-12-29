using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Net;
using System.Security.Claims;
using System.Security.Cryptography;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Authentication.Cookies;
using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.AspNetCore.Authentication.OpenIdConnect;
using Microsoft.AspNetCore.Authorization;
using Microsoft.AspNetCore.Authorization.Policy;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.FileProviders;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Microsoft.IdentityModel.Protocols.OpenIdConnect;
using Microsoft.IdentityModel.Tokens;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Security;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Management;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Security;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Tests.Unit;

[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ManagementAuthHandlersAndFiltersTests
{
    private static readonly JsonSerializerOptions DlqJsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        Converters = { new JsonStringEnumConverter(JsonNamingPolicy.CamelCase) },
    };

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task ApiKeyHandler_ValidatesHeadersAndDisabledKeysWithoutLeakingSecrets()
    {
        const string validKey = "mgmt-super-secret-key-001";
        const string disabledKey = "mgmt-disabled-key-002";
        var options = new BrokerSecurityOptions
        {
            Management =
            {
                Mode = ManagementAuthMode.ApiKey,
                ApiKeys =
                [
                    new ApiKeyCredentialOptions { Principal = "ops-user", KeySha256 = ComputeSha256Hex(validKey), Roles = ["operator", "payload-reader"], Enabled = true },
                    new ApiKeyCredentialOptions { Principal = "old-user", KeySha256 = ComputeSha256Hex(disabledKey), Roles = ["admin"], Enabled = false },
                ],
            },
        };

        var loggerProvider = new CapturingLoggerProvider();
        using var loggerFactory = LoggerFactory.Create(b =>
        {
            b.SetMinimumLevel(LogLevel.Debug);
            b.AddProvider(loggerProvider);
        });

        AuthenticateResult ok = await InvokeApiKeyHandlerAsync(options, loggerFactory, headers =>
        {
            headers[BrokerSecurityHeaders.ManagementApiKeyHeaderName] = validKey;
        });
        Assert.IsTrue(ok.Succeeded);
        Assert.AreEqual("ops-user", ok.Principal?.FindFirstValue(ClaimTypes.NameIdentifier));
        Assert.IsTrue(ok.Principal?.IsInRole("operator"));
        Assert.IsTrue(ok.Principal?.IsInRole("payload-reader"));
        Assert.IsTrue(loggerProvider.Entries.Any(static e => e.EventId == ServiceBrokerLogEventIds.ManagementAuthenticationSucceeded));

        // Missing header
        AuthenticateResult missing = await InvokeApiKeyHandlerAsync(options, loggerFactory, static _ => { });
        Assert.IsFalse(missing.Succeeded);

        // Empty header
        AuthenticateResult empty = await InvokeApiKeyHandlerAsync(options, loggerFactory, headers =>
        {
            headers[BrokerSecurityHeaders.ManagementApiKeyHeaderName] = "   ";
        });
        Assert.IsFalse(empty.Succeeded);

        // Duplicate header
        AuthenticateResult duplicate = await InvokeApiKeyHandlerAsync(options, loggerFactory, headers =>
        {
            headers.Append(BrokerSecurityHeaders.ManagementApiKeyHeaderName, validKey);
            headers.Append(BrokerSecurityHeaders.ManagementApiKeyHeaderName, validKey);
        });
        Assert.IsFalse(duplicate.Succeeded);

        // Disabled key
        AuthenticateResult disabled = await InvokeApiKeyHandlerAsync(options, loggerFactory, headers =>
        {
            headers[BrokerSecurityHeaders.ManagementApiKeyHeaderName] = disabledKey;
        });
        Assert.IsFalse(disabled.Succeeded);

        // Wrong key
        AuthenticateResult wrong = await InvokeApiKeyHandlerAsync(options, loggerFactory, headers =>
        {
            headers[BrokerSecurityHeaders.ManagementApiKeyHeaderName] = "wrong-secret-value-xyz";
        });
        Assert.IsFalse(wrong.Succeeded);

        Assert.IsTrue(loggerProvider.Entries.Any(static e => e.EventId == ServiceBrokerLogEventIds.ManagementAuthenticationFailed));
        Assert.IsFalse(loggerProvider.Entries.Any(static e =>
            e.Message.Contains(validKey, StringComparison.Ordinal)
            || e.Message.Contains(disabledKey, StringComparison.Ordinal)
            || e.Message.Contains("wrong-secret-value-xyz", StringComparison.Ordinal)));
    }

    [TestMethod]
    public async Task JwtBearerConfigurator_AppliesOnlyMatchingSchemeAndLogsSafeEvents()
    {
        var securityOptions = new BrokerSecurityOptions
        {
            Management =
            {
                Mode = ManagementAuthMode.JwtBearer,
                JwtBearer = new JwtBearerSecurityOptions
                {
                    Authority = "https://idp.example.com",
                    Audience = "servicebroker-mgmt",
                    ValidIssuers = ["https://idp.example.com"],
                    RequireHttpsMetadata = true,
                },
            },
        };

        var loggerProvider = new CapturingLoggerProvider();
        using var loggerFactory = LoggerFactory.Create(b =>
        {
            b.SetMinimumLevel(LogLevel.Debug);
            b.AddProvider(loggerProvider);
        });
        var configurator = new ManagementJwtBearerOptionsConfigurator(
            Options.Create(securityOptions),
            loggerFactory.CreateLogger<ManagementJwtBearerOptionsConfigurator>());

        var otherOptions = new JwtBearerOptions();
        configurator.Configure(BrokerSecuritySchemes.GrpcJwtBearer, otherOptions);
        Assert.IsNull(otherOptions.Authority);

        var mgmtOptions = new JwtBearerOptions();
        configurator.Configure(BrokerSecuritySchemes.ManagementJwtBearer, mgmtOptions);
        Assert.AreEqual("https://idp.example.com", mgmtOptions.Authority);
        Assert.AreEqual("servicebroker-mgmt", mgmtOptions.Audience);
        Assert.IsFalse(mgmtOptions.MapInboundClaims);

        var httpContext = new DefaultHttpContext();
        httpContext.Request.Method = HttpMethods.Get;
        httpContext.Request.Path = "/api/v1/diagnostics/overview";
        var scheme = new AuthenticationScheme(BrokerSecuritySchemes.ManagementJwtBearer, null, typeof(JwtBearerHandler));

        var validatedCtx = new Microsoft.AspNetCore.Authentication.JwtBearer.TokenValidatedContext(httpContext, scheme, mgmtOptions)
        {
            Principal = new ClaimsPrincipal(new ClaimsIdentity([new Claim(ClaimTypes.Name, "alice")], BrokerSecuritySchemes.ManagementJwtBearer)),
        };
        await mgmtOptions.Events.OnTokenValidated(validatedCtx);

        var failedCtx = new Microsoft.AspNetCore.Authentication.JwtBearer.AuthenticationFailedContext(httpContext, scheme, mgmtOptions)
        {
            Exception = new SecurityTokenExpiredException("eyJhbGciOiJSUzI1NiJ9.secret-raw-token"),
        };
        await mgmtOptions.Events.OnAuthenticationFailed(failedCtx);

        Assert.IsTrue(loggerProvider.Entries.Any(static e => e.EventId == ServiceBrokerLogEventIds.ManagementAuthenticationSucceeded));
        Assert.IsTrue(loggerProvider.Entries.Any(static e => e.EventId == ServiceBrokerLogEventIds.ManagementAuthenticationFailed));
        Assert.IsFalse(loggerProvider.Entries.Any(static e => e.Message.Contains("secret-raw-token", StringComparison.Ordinal)));
    }

    [TestMethod]
    public async Task CookieConfigurator_HardensCookieAndReturnsProblemDetailsInsteadOfRedirect()
    {
        var securityOptions = new BrokerSecurityOptions
        {
            Management =
            {
                Mode = ManagementAuthMode.OpenIdConnect,
                OpenIdConnect = new OpenIdConnectSecurityOptions
                {
                    Authority = "https://idp.example.com",
                    ClientId = "sb-webui",
                    RequireHttpsMetadata = true,
                    CookieName = ".SB.Test",
                    CookieExpiration = TimeSpan.FromHours(4),
                    SlidingExpiration = false,
                },
            },
        };

        var configurator = new ManagementCookieOptionsConfigurator(Options.Create(securityOptions));
        var cookieOptions = new CookieAuthenticationOptions();
        configurator.Configure(BrokerSecuritySchemes.ManagementCookie, cookieOptions);

        Assert.AreEqual(".SB.Test", cookieOptions.Cookie.Name);
        Assert.IsTrue(cookieOptions.Cookie.HttpOnly);
        Assert.AreEqual(SameSiteMode.Strict, cookieOptions.Cookie.SameSite);
        Assert.AreEqual("/", cookieOptions.Cookie.Path);
        Assert.IsTrue(cookieOptions.Cookie.IsEssential);
        Assert.AreEqual(CookieSecurePolicy.Always, cookieOptions.Cookie.SecurePolicy);
        Assert.AreEqual(TimeSpan.FromHours(4), cookieOptions.ExpireTimeSpan);
        Assert.IsFalse(cookieOptions.SlidingExpiration);

        // RequireHttpsMetadata = false -> SameAsRequest
        securityOptions.Management.OpenIdConnect.RequireHttpsMetadata = false;
        var devCookieOptions = new CookieAuthenticationOptions();
        configurator.Configure(BrokerSecuritySchemes.ManagementCookie, devCookieOptions);
        Assert.AreEqual(CookieSecurePolicy.SameAsRequest, devCookieOptions.Cookie.SecurePolicy);

        var scheme = new AuthenticationScheme(BrokerSecuritySchemes.ManagementCookie, null, typeof(CookieAuthenticationHandler));
        var loginHttpContext = CreateContextWithBodyStream();
        await cookieOptions.Events.OnRedirectToLogin(
            new RedirectContext<CookieAuthenticationOptions>(loginHttpContext, scheme, cookieOptions, new AuthenticationProperties(), "/login"));
        Assert.AreEqual(StatusCodes.Status401Unauthorized, loginHttpContext.Response.StatusCode);
        Assert.AreEqual("application/problem+json", loginHttpContext.Response.ContentType);

        var deniedHttpContext = CreateContextWithBodyStream();
        await cookieOptions.Events.OnRedirectToAccessDenied(
            new RedirectContext<CookieAuthenticationOptions>(deniedHttpContext, scheme, cookieOptions, new AuthenticationProperties(), "/denied"));
        Assert.AreEqual(StatusCodes.Status403Forbidden, deniedHttpContext.Response.StatusCode);
        Assert.AreEqual("application/problem+json", deniedHttpContext.Response.ContentType);
    }

    [TestMethod]
    public async Task OidcConfigurator_UsesPkceAndHandlesRemoteFailureSafely()
    {
        var securityOptions = new BrokerSecurityOptions
        {
            Management =
            {
                Mode = ManagementAuthMode.OpenIdConnect,
                OpenIdConnect = new OpenIdConnectSecurityOptions
                {
                    Authority = "https://idp.example.com",
                    ClientId = "sb-webui",
                    ClientSecret = "top-secret-client-secret",
                    RequireHttpsMetadata = true,
                    Scopes = ["openid", "profile", "roles"],
                },
            },
        };

        var loggerProvider = new CapturingLoggerProvider();
        using var loggerFactory = LoggerFactory.Create(b =>
        {
            b.SetMinimumLevel(LogLevel.Debug);
            b.AddProvider(loggerProvider);
        });
        var configurator = new ManagementOidcOptionsConfigurator(
            Options.Create(securityOptions),
            loggerFactory.CreateLogger<ManagementOidcOptionsConfigurator>());

        var oidcOptions = new OpenIdConnectOptions();
        configurator.Configure(BrokerSecuritySchemes.ManagementOidc, oidcOptions);

        Assert.AreEqual(OpenIdConnectResponseType.Code, oidcOptions.ResponseType);
        Assert.IsTrue(oidcOptions.UsePkce);
        Assert.AreEqual(BrokerSecuritySchemes.ManagementCookie, oidcOptions.SignInScheme);
        Assert.IsFalse(oidcOptions.MapInboundClaims);
        Assert.IsFalse(oidcOptions.SaveTokens);
        CollectionAssert.Contains(oidcOptions.Scope.ToArray(), "roles");

        var httpContext = new DefaultHttpContext();
        var scheme = new AuthenticationScheme(BrokerSecuritySchemes.ManagementOidc, null, typeof(OpenIdConnectHandler));
        var remoteFailure = new RemoteFailureContext(
            httpContext,
            scheme,
            oidcOptions,
            new InvalidOperationException("bad state top-secret-client-secret"));
        await oidcOptions.Events.OnRemoteFailure(remoteFailure);

        Assert.IsTrue(remoteFailure.Result?.Handled);
        Assert.AreEqual("/?authError=oidc_failed", httpContext.Response.Headers.Location.ToString());
        Assert.IsTrue(loggerProvider.Entries.Any(static e => e.EventId == ServiceBrokerLogEventIds.ManagementAuthenticationFailed));
        Assert.IsFalse(loggerProvider.Entries.Any(static e => e.Message.Contains("top-secret-client-secret", StringComparison.Ordinal)));
    }

    [TestMethod]
    public async Task ForwardedHeadersHandler_ValidatesRawPeerIpProtoAndHeaders()
    {
        var securityOptions = new BrokerSecurityOptions
        {
            Management =
            {
                Mode = ManagementAuthMode.ForwardedHeaders,
                ForwardedHeaders = new ForwardedHeadersSecurityOptions
                {
                    UserHeaderName = "X-Forwarded-User",
                    RolesHeaderName = "X-Forwarded-Roles",
                    RoleDelimiters = [",", ";", " "],
                    TrustedProxies = ["10.0.0.5"],
                    TrustedNetworks = ["10.244.0.0/16"],
                    RequireHttpsForwardedProto = true,
                },
            },
        };

        var loggerProvider = new CapturingLoggerProvider();
        using var loggerFactory = LoggerFactory.Create(b =>
        {
            b.SetMinimumLevel(LogLevel.Debug);
            b.AddProvider(loggerProvider);
        });

        // Trusted raw peer (IPv4-mapped IPv6) + https scheme + multi-delimited roles -> Succeeds
        AuthenticateResult ok = await InvokeForwardedHandlerAsync(securityOptions, loggerFactory, ctx =>
        {
            ctx.Items[ManagementForwardedHeadersAuthenticationHandler.RawRemoteIpItemKey] = IPAddress.Parse("::ffff:10.0.0.5");
            ctx.Request.Scheme = "https";
            ctx.Request.Headers["X-Forwarded-User"] = "proxy-alice";
            ctx.Request.Headers["X-Forwarded-Roles"] = "viewer, operator; admin";
        });
        Assert.IsTrue(ok.Succeeded);
        Assert.AreEqual("proxy-alice", ok.Principal?.FindFirstValue(ClaimTypes.NameIdentifier));
        Assert.IsTrue(ok.Principal?.IsInRole("operator"));
        Assert.IsTrue(ok.Principal?.IsInRole("admin"));

        // Spoofed Connection.RemoteIpAddress rewritten to trusted, but raw captured IP is untrusted -> Fails
        AuthenticateResult spoofed = await InvokeForwardedHandlerAsync(securityOptions, loggerFactory, ctx =>
        {
            ctx.Items[ManagementForwardedHeadersAuthenticationHandler.RawRemoteIpItemKey] = IPAddress.Parse("192.0.2.99");
            ctx.Connection.RemoteIpAddress = IPAddress.Parse("10.0.0.5");
            ctx.Request.Scheme = "https";
            ctx.Request.Headers["X-Forwarded-User"] = "spoof";
        });
        Assert.IsFalse(spoofed.Succeeded);

        // Missing https scheme -> Fails
        AuthenticateResult httpOnly = await InvokeForwardedHandlerAsync(securityOptions, loggerFactory, ctx =>
        {
            ctx.Items[ManagementForwardedHeadersAuthenticationHandler.RawRemoteIpItemKey] = IPAddress.Parse("10.244.1.10");
            ctx.Request.Scheme = "http";
            ctx.Request.Headers["X-Forwarded-Proto"] = "http";
            ctx.Request.Headers["X-Forwarded-User"] = "proxy-alice";
        });
        Assert.IsFalse(httpOnly.Succeeded);

        // Unconsumed client-spoofed X-Forwarded-Proto: https when ForwardedHeadersMiddleware resolved Request.Scheme=http -> Fails
        AuthenticateResult spoofedProto = await InvokeForwardedHandlerAsync(securityOptions, loggerFactory, ctx =>
        {
            ctx.Items[ManagementForwardedHeadersAuthenticationHandler.RawRemoteIpItemKey] = IPAddress.Parse("10.244.1.10");
            ctx.Request.Scheme = "http";
            ctx.Request.Headers["X-Forwarded-Proto"] = "https";
            ctx.Request.Headers["X-Forwarded-User"] = "proxy-alice";
        });
        Assert.IsFalse(spoofedProto.Succeeded);

        // Duplicate user header -> Fails
        AuthenticateResult dupUser = await InvokeForwardedHandlerAsync(securityOptions, loggerFactory, ctx =>
        {
            ctx.Items[ManagementForwardedHeadersAuthenticationHandler.RawRemoteIpItemKey] = IPAddress.Parse("10.244.1.10");
            ctx.Request.Scheme = "https";
            ctx.Request.Headers.Append("X-Forwarded-User", "alice");
            ctx.Request.Headers.Append("X-Forwarded-User", "bob");
        });
        Assert.IsFalse(dupUser.Succeeded);

        // Control chars in user header -> Fails
        AuthenticateResult crlfUser = await InvokeForwardedHandlerAsync(securityOptions, loggerFactory, ctx =>
        {
            ctx.Items[ManagementForwardedHeadersAuthenticationHandler.RawRemoteIpItemKey] = IPAddress.Parse("10.244.1.10");
            ctx.Request.Scheme = "https";
            ctx.Request.Headers["X-Forwarded-User"] = "alice\r\nadmin";
        });
        Assert.IsFalse(crlfUser.Succeeded);

        // Control chars in role header -> Fails
        AuthenticateResult crlfRole = await InvokeForwardedHandlerAsync(securityOptions, loggerFactory, ctx =>
        {
            ctx.Items[ManagementForwardedHeadersAuthenticationHandler.RawRemoteIpItemKey] = IPAddress.Parse("10.244.1.10");
            ctx.Request.Scheme = "https";
            ctx.Request.Headers["X-Forwarded-User"] = "alice";
            ctx.Request.Headers["X-Forwarded-Roles"] = "viewer\0admin";
        });
        Assert.IsFalse(crlfRole.Succeeded);
    }

    [TestMethod]
    public async Task AuthorizationHandlerAndResultHandler_EnforceRbacAndProblemDetails()
    {
        var securityOptions = new BrokerSecurityOptions { Management = { Mode = ManagementAuthMode.ApiKey } };
        IOptions<BrokerSecurityOptions> opts = Options.Create(securityOptions);
        var resolver = new BrokerPrincipalResolver(opts);
        var evaluator = new ManagementRoleEvaluator(opts);
        var authHandler = new ManagementRoleAuthorizationHandler(opts, resolver, evaluator);

        var viewerReq = new ManagementRoleRequirement(ManagementRoleTier.Viewer);
        var operatorReq = new ManagementRoleRequirement(ManagementRoleTier.Operator);
        var viewerUser = new ClaimsPrincipal(new ClaimsIdentity(
            [new Claim(ClaimTypes.NameIdentifier, "bob"), new Claim(ClaimTypes.Role, "viewer")],
            BrokerSecuritySchemes.ManagementApiKey));

        var viewerPass = new AuthorizationHandlerContext([viewerReq], viewerUser, resource: null);
        await authHandler.HandleAsync(viewerPass);
        Assert.IsTrue(viewerPass.HasSucceeded);

        var operatorFail = new AuthorizationHandlerContext([operatorReq], viewerUser, resource: null);
        await authHandler.HandleAsync(operatorFail);
        Assert.IsFalse(operatorFail.HasSucceeded);

        var loggerProvider = new CapturingLoggerProvider();
        using var loggerFactory = LoggerFactory.Create(b => b.AddProvider(loggerProvider));
        var resultHandler = new ManagementAuthorizationMiddlewareResultHandler(
            opts,
            resolver,
            loggerFactory.CreateLogger<ManagementAuthorizationMiddlewareResultHandler>());

        var mgmtPolicy = new AuthorizationPolicyBuilder().AddRequirements(operatorReq).Build();

        // Challenge -> 401 ProblemDetails
        HttpContext unauthCtx = CreateContextWithBodyStream();
        await resultHandler.HandleAsync(static _ => Task.CompletedTask, unauthCtx, mgmtPolicy, PolicyAuthorizationResult.Challenge());
        Assert.AreEqual(StatusCodes.Status401Unauthorized, unauthCtx.Response.StatusCode);
        Assert.AreEqual("application/problem+json", unauthCtx.Response.ContentType);

        // Forbidden -> 403 ProblemDetails + EventId 6105
        HttpContext forbidCtx = CreateContextWithBodyStream();
        forbidCtx.User = viewerUser;
        await resultHandler.HandleAsync(static _ => Task.CompletedTask, forbidCtx, mgmtPolicy, PolicyAuthorizationResult.Forbid());
        Assert.AreEqual(StatusCodes.Status403Forbidden, forbidCtx.Response.StatusCode);
        Assert.AreEqual("application/problem+json", forbidCtx.Response.ContentType);
        Assert.IsTrue(loggerProvider.Entries.Any(static e => e.EventId == ServiceBrokerLogEventIds.ManagementAuthorizationDenied));

        // Non-management policy delegates to default handler
        bool nextCalled = false;
        var otherPolicy = new AuthorizationPolicyBuilder().RequireAuthenticatedUser().Build();
        await resultHandler.HandleAsync(
            _ =>
            {
                nextCalled = true;
                return Task.CompletedTask;
            },
            new DefaultHttpContext(),
            otherPolicy,
            PolicyAuthorizationResult.Success());
        Assert.IsTrue(nextCalled);
    }

    [TestMethod]
    public async Task StartupHostedService_EmitsWarnings6101And6102OutsideDevelopment()
    {
        var loggerProvider = new CapturingLoggerProvider();
        using var loggerFactory = LoggerFactory.Create(b => b.AddProvider(loggerProvider));
        ILogger<ManagementSecurityStartupHostedService> logger = loggerFactory.CreateLogger<ManagementSecurityStartupHostedService>();

        // Production + Anonymous -> 6101
        var anonSvc = new ManagementSecurityStartupHostedService(
            Options.Create(new BrokerSecurityOptions { Management = { Mode = ManagementAuthMode.Anonymous } }),
            logger,
            new FakeHostEnvironment(Environments.Production));
        await anonSvc.StartAsync(TestContext.CancellationToken);
        Assert.IsTrue(loggerProvider.Entries.Any(static e => e.EventId == ServiceBrokerLogEventIds.AnonymousManagementAuthWarning));

        // Development + Anonymous -> silent
        loggerProvider.Clear();
        var devAnonSvc = new ManagementSecurityStartupHostedService(
            Options.Create(new BrokerSecurityOptions { Management = { Mode = ManagementAuthMode.Anonymous } }),
            logger,
            new FakeHostEnvironment(Environments.Development));
        await devAnonSvc.StartAsync(TestContext.CancellationToken);
        Assert.AreEqual(0, loggerProvider.Entries.Length);

        // Production + JwtBearer RequireHttpsMetadata=false -> 6102
        loggerProvider.Clear();
        var jwtSvc = new ManagementSecurityStartupHostedService(
            Options.Create(new BrokerSecurityOptions
            {
                Management =
                {
                    Mode = ManagementAuthMode.JwtBearer,
                    JwtBearer = new JwtBearerSecurityOptions { Authority = "http://idp", Audience = "a", RequireHttpsMetadata = false },
                },
            }),
            logger,
            new FakeHostEnvironment(Environments.Production));
        await jwtSvc.StartAsync(TestContext.CancellationToken);
        Assert.IsTrue(loggerProvider.Entries.Any(static e => e.EventId == ServiceBrokerLogEventIds.InsecureManagementAuthWarning));

        // Production + OpenIdConnect RequireHttpsMetadata=false -> 6102
        loggerProvider.Clear();
        var oidcSvc = new ManagementSecurityStartupHostedService(
            Options.Create(new BrokerSecurityOptions
            {
                Management =
                {
                    Mode = ManagementAuthMode.OpenIdConnect,
                    OpenIdConnect = new OpenIdConnectSecurityOptions { Authority = "http://idp", ClientId = "c", RequireHttpsMetadata = false },
                },
            }),
            logger,
            new FakeHostEnvironment(Environments.Production));
        await oidcSvc.StartAsync(TestContext.CancellationToken);
        Assert.IsTrue(loggerProvider.Entries.Any(static e => e.EventId == ServiceBrokerLogEventIds.InsecureManagementAuthWarning));

        // Production + ForwardedHeaders RequireHttpsForwardedProto=false -> 6102
        loggerProvider.Clear();
        var fwdSvc = new ManagementSecurityStartupHostedService(
            Options.Create(new BrokerSecurityOptions
            {
                Management =
                {
                    Mode = ManagementAuthMode.ForwardedHeaders,
                    ForwardedHeaders = new ForwardedHeadersSecurityOptions { TrustedProxies = ["127.0.0.1"], RequireHttpsForwardedProto = false },
                },
            }),
            logger,
            new FakeHostEnvironment(Environments.Production));
        await fwdSvc.StartAsync(TestContext.CancellationToken);
        Assert.IsTrue(loggerProvider.Entries.Any(static e => e.EventId == ServiceBrokerLogEventIds.InsecureManagementAuthWarning));
    }

    [TestMethod]
    public async Task CsrfProtectionFilter_EnforcesHeadersStrictlyOnCookieMutations()
    {
        var loggerProvider = new CapturingLoggerProvider();
        using var loggerFactory = LoggerFactory.Create(b => b.AddProvider(loggerProvider));
        var filter = new ManagementCsrfProtectionFilter(loggerFactory.CreateLogger<ManagementCsrfProtectionFilter>());

        var cookieUser = new ClaimsPrincipal(new ClaimsIdentity([new Claim(ClaimTypes.Name, "ui-user")], BrokerSecuritySchemes.ManagementCookie));
        var apiKeyUser = new ClaimsPrincipal(new ClaimsIdentity([new Claim(ClaimTypes.Name, "api-user")], BrokerSecuritySchemes.ManagementApiKey));

        // Non-cookie mutation passes through
        var apiCtx = new DefaultHttpContext { User = apiKeyUser };
        apiCtx.Request.Method = HttpMethods.Post;
        object? apiRes = await filter.InvokeAsync(new DefaultEndpointFilterInvocationContext(apiCtx), static _ => ValueTask.FromResult<object?>("ok"));
        Assert.AreEqual("ok", apiRes);

        // Cookie GET passes through
        var getCtx = new DefaultHttpContext { User = cookieUser };
        getCtx.Request.Method = HttpMethods.Get;
        object? getRes = await filter.InvokeAsync(new DefaultEndpointFilterInvocationContext(getCtx), static _ => ValueTask.FromResult<object?>("ok"));
        Assert.AreEqual("ok", getRes);

        // Valid cookie POST passes
        var validCtx = new DefaultHttpContext { User = cookieUser };
        validCtx.Request.Method = HttpMethods.Post;
        validCtx.Request.Scheme = "https";
        validCtx.Request.Host = new HostString("localhost", 5000);
        validCtx.Request.Headers["Sec-Fetch-Site"] = "same-origin";
        validCtx.Request.Headers["Origin"] = "https://localhost:5000";
        validCtx.Request.Headers[ServiceBrokerServiceDefaults.ManagementCsrfHeaderName] = ServiceBrokerServiceDefaults.ManagementCsrfHeaderValue;
        object? validRes = await filter.InvokeAsync(new DefaultEndpointFilterInvocationContext(validCtx), static _ => ValueTask.FromResult<object?>("ok"));
        Assert.AreEqual("ok", validRes);

        // Missing X-Requested-With -> 403 + 6107
        var missingHeaderCtx = new DefaultHttpContext { User = cookieUser };
        missingHeaderCtx.Request.Method = HttpMethods.Delete;
        object? missingRes = await filter.InvokeAsync(new DefaultEndpointFilterInvocationContext(missingHeaderCtx), static _ => ValueTask.FromResult<object?>("ok"));
        Assert.AreEqual(StatusCodes.Status403Forbidden, ((IStatusCodeHttpResult)missingRes!).StatusCode);

        // Cross-site Sec-Fetch-Site -> 403
        var crossSiteCtx = new DefaultHttpContext { User = cookieUser };
        crossSiteCtx.Request.Method = HttpMethods.Post;
        crossSiteCtx.Request.Headers["Sec-Fetch-Site"] = "cross-site";
        crossSiteCtx.Request.Headers[ServiceBrokerServiceDefaults.ManagementCsrfHeaderName] = ServiceBrokerServiceDefaults.ManagementCsrfHeaderValue;
        object? crossRes = await filter.InvokeAsync(new DefaultEndpointFilterInvocationContext(crossSiteCtx), static _ => ValueTask.FromResult<object?>("ok"));
        Assert.AreEqual(StatusCodes.Status403Forbidden, ((IStatusCodeHttpResult)crossRes!).StatusCode);

        // Origin mismatch -> 403
        var originMismatchCtx = new DefaultHttpContext { User = cookieUser };
        originMismatchCtx.Request.Method = HttpMethods.Post;
        originMismatchCtx.Request.Scheme = "https";
        originMismatchCtx.Request.Host = new HostString("localhost", 5000);
        originMismatchCtx.Request.Headers["Origin"] = "https://evil.example.com";
        originMismatchCtx.Request.Headers[ServiceBrokerServiceDefaults.ManagementCsrfHeaderName] = ServiceBrokerServiceDefaults.ManagementCsrfHeaderValue;
        object? originRes = await filter.InvokeAsync(new DefaultEndpointFilterInvocationContext(originMismatchCtx), static _ => ValueTask.FromResult<object?>("ok"));
        Assert.AreEqual(StatusCodes.Status403Forbidden, ((IStatusCodeHttpResult)originRes!).StatusCode);

        Assert.AreEqual(3, loggerProvider.Entries.Count(static e => e.EventId == ServiceBrokerLogEventIds.ManagementCsrfRejected));
    }

    [TestMethod]
    public async Task AuditEndpointFilter_LogsMutatingOperationsWithSanitizedTargetAndZeroPayloads()
    {
        var securityOptions = new BrokerSecurityOptions { Management = { Mode = ManagementAuthMode.ApiKey } };
        IOptions<BrokerSecurityOptions> opts = Options.Create(securityOptions);
        var resolver = new BrokerPrincipalResolver(opts);
        var loggerProvider = new CapturingLoggerProvider();
        using var loggerFactory = LoggerFactory.Create(b => b.AddProvider(loggerProvider));
        var filter = new ManagementAuditEndpointFilter(opts, resolver, loggerFactory.CreateLogger<ManagementAuditEndpointFilter>());

        // GET is not audited
        var getCtx = new DefaultHttpContext();
        getCtx.Request.Method = HttpMethods.Get;
        await filter.InvokeAsync(new DefaultEndpointFilterInvocationContext(getCtx), static _ => ValueTask.FromResult<object?>(Results.Ok()));
        Assert.AreEqual(0, loggerProvider.Entries.Length);

        // DELETE with route param + principal -> EventId 6106
        var delCtx = new DefaultHttpContext
        {
            User = new ClaimsPrincipal(new ClaimsIdentity([new Claim(ClaimTypes.NameIdentifier, "ops-carol")], BrokerSecuritySchemes.ManagementApiKey)),
        };
        delCtx.Request.Method = HttpMethods.Delete;
        delCtx.Request.Path = "/api/v1/endpoints/orders/dlq";
        delCtx.Request.RouteValues["name"] = "orders";
        delCtx.SetEndpoint(new Endpoint(
            static _ => Task.CompletedTask,
            new EndpointMetadataCollection(new EndpointNameMetadata("PurgeEndpointDlq")),
            "PurgeEndpointDlq"));

        await filter.InvokeAsync(
            new DefaultEndpointFilterInvocationContext(delCtx, "orders", new DeadLetterPurgeRequest { Confirm = true }),
            static _ => ValueTask.FromResult<object?>(Results.Ok()));

        Assert.AreEqual(1, loggerProvider.Entries.Count(static e => e.EventId == ServiceBrokerLogEventIds.ManagementAuditOperationExecuted));
        string auditMessage = loggerProvider.Entries[0].Message;
        Assert.Contains("ops-carol", auditMessage, StringComparison.Ordinal);
        Assert.Contains("PurgeEndpointDlq", auditMessage, StringComparison.Ordinal);
        Assert.Contains("endpoint:orders", auditMessage, StringComparison.Ordinal);
        Assert.Contains("200", auditMessage, StringComparison.Ordinal);
    }

    [TestMethod]
    public void SanitizeReturnUrl_RejectsOpenRedirectsAndAllowsSafeRelativePaths()
    {
        Assert.AreEqual("/", ManagementAuthEndpoints.SanitizeReturnUrl(null));
        Assert.AreEqual("/", ManagementAuthEndpoints.SanitizeReturnUrl(""));
        Assert.AreEqual("/", ManagementAuthEndpoints.SanitizeReturnUrl("https://evil.example.com"));
        Assert.AreEqual("/", ManagementAuthEndpoints.SanitizeReturnUrl("//evil.example.com"));
        Assert.AreEqual("/", ManagementAuthEndpoints.SanitizeReturnUrl("/\\evil.example.com"));
        Assert.AreEqual("/", ManagementAuthEndpoints.SanitizeReturnUrl("/ok\r\nSet-Cookie: bad=1"));
        Assert.AreEqual("/", ManagementAuthEndpoints.SanitizeReturnUrl("/"));
        Assert.AreEqual("/?tab=dlq", ManagementAuthEndpoints.SanitizeReturnUrl("/?tab=dlq"));
        Assert.AreEqual("/overview/orders", ManagementAuthEndpoints.SanitizeReturnUrl("/overview/orders"));
    }

    [TestMethod]
    public async Task ManagementServices_PayloadInspectionRbac_RequiresBothOptionAndAuthorization()
    {
        var topologyOptions = new TopologyOptions
        {
            SchemaName = "sb",
            ServicePrefix = "//servicebroker.net",
        };
        topologyOptions.Endpoints.Add(new EndpointTopologyDefinition("orders"));
        TopologyModel model = TopologyModel.Build(topologyOptions);
        var topologyProvider = new StubTopologyStateProvider(model);
        var serializer = new SystemTextJsonMessageSerializer();
        var originalEnvelope = new MessageEnvelope
        {
            MessageId = Guid.NewGuid(),
            MessageType = "urn:message:orders:order-placed:v1",
            MessageTypes = ["urn:message:orders:order-placed:v1"],
            SentAt = DateTimeOffset.UtcNow,
            SourceService = "orders",
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase) { ["Authorization"] = "Bearer secret-jwt", ["x-trace"] = "t-1" },
            ContentType = SystemTextJsonMessageSerializer.DefaultContentType,
            Payload = JsonSerializer.SerializeToElement(new { secret = "credit-card-4242" }),
        };

        // ScheduledMessageManagementService
        var scheduledStore = new StubScheduledMessageStore(serializer.SerializeEnvelope(originalEnvelope));
        var scheduledMgmt = new ScheduledMessageManagementService(
            topologyProvider,
            scheduledStore,
            new StubScheduledMessageService(),
            serializer,
            Options.Create(new ManagementOptions { EnablePayloadInspection = true }));

        ScheduledMessagesResponse schedDenied = await scheduledMgmt.ListScheduledMessagesAsync(10, payloadInspectionAuthorized: false, TestContext.CancellationToken);
        Assert.IsFalse(schedDenied.PayloadInspectionEnabled);
        Assert.IsTrue(schedDenied.Messages[0].PayloadRedacted);
        Assert.IsNull(schedDenied.Messages[0].Payload);
        Assert.AreEqual("[REDACTED]", schedDenied.Messages[0].Headers!["Authorization"]);

        ScheduledMessagesResponse schedAllowed = await scheduledMgmt.ListScheduledMessagesAsync(10, payloadInspectionAuthorized: true, TestContext.CancellationToken);
        Assert.IsTrue(schedAllowed.PayloadInspectionEnabled);
        Assert.IsFalse(schedAllowed.Messages[0].PayloadRedacted);
        Assert.IsNotNull(schedAllowed.Messages[0].Payload);

        // DeadLetterManagementService
        var dlqEnvelope = new DeadLetterEnvelope(
            DlqVersion: DeadLetterEnvelope.CurrentVersion,
            DeadLetteredAt: DateTimeOffset.UtcNow,
            Reason: DeadLetterReason.RetryExhausted,
            OriginalEndpoint: "orders",
            OriginalService: TopologyModel.FormatEndpointServiceUri(model.ServicePrefix, "orders"),
            OriginalConversationHandle: Guid.NewGuid(),
            OriginalMessageSequenceNumber: 1,
            Fault: new FaultMetadata("System.Exception", "failed", null, 3, 1, "host-1"),
            OriginalEnvelope: originalEnvelope,
            RawBodyBase64: Convert.ToBase64String(Encoding.UTF8.GetBytes("{\"secret\":\"credit-card-4242\"}")));
        byte[] dlqBytes = JsonSerializer.SerializeToUtf8Bytes(dlqEnvelope, DlqJsonOptions);
        var dlqStore = new StubDeadLetterQueueStore(new DeadLetterQueueEntry(Guid.NewGuid(), 1, model.DlqMessageTypeUri, dlqBytes));
        var txFactory = new StubTransactionFactory();
        var dialogPool = new StubDialogPool();
        var transport = new StubTransport();
        var dlqRouter = new DeadLetterRouter(dialogPool);
        var sysHandler = new ServiceBrokerSystemMessageHandler(transport);

        var dlqMgmt = new DeadLetterManagementService(
            topologyProvider,
            new StubDispatcher(),
            txFactory,
            dlqStore,
            transport,
            sysHandler,
            dlqRouter,
            serializer,
            Options.Create(new ManagementOptions { EnablePayloadInspection = true }));

        DeadLetterPeekResponse dlqDenied = await dlqMgmt.PeekDeadLettersAsync("orders", 10, payloadInspectionAuthorized: false, TestContext.CancellationToken);
        Assert.IsFalse(dlqDenied.PayloadInspectionEnabled);
        Assert.IsTrue(dlqDenied.Messages[0].PayloadRedacted);
        Assert.IsNull(dlqDenied.Messages[0].Payload);

        DeadLetterPeekResponse dlqAllowed = await dlqMgmt.PeekDeadLettersAsync("orders", 10, payloadInspectionAuthorized: true, TestContext.CancellationToken);
        Assert.IsTrue(dlqAllowed.PayloadInspectionEnabled);
        Assert.IsFalse(dlqAllowed.Messages[0].PayloadRedacted);
        Assert.IsNotNull(dlqAllowed.Messages[0].Payload);
    }

    private static async Task<AuthenticateResult> InvokeApiKeyHandlerAsync(
        BrokerSecurityOptions securityOptions,
        ILoggerFactory loggerFactory,
        Action<IHeaderDictionary> configureHeaders)
    {
        var context = new DefaultHttpContext();
        configureHeaders(context.Request.Headers);
        var handler = new ManagementApiKeyAuthenticationHandler(
            new StaticOptionsMonitor<ManagementApiKeyAuthenticationOptions>(new ManagementApiKeyAuthenticationOptions()),
            loggerFactory,
            UrlEncoder.Default,
            Options.Create(securityOptions));
        var scheme = new AuthenticationScheme(BrokerSecuritySchemes.ManagementApiKey, null, typeof(ManagementApiKeyAuthenticationHandler));
        await handler.InitializeAsync(scheme, context);
        return await handler.AuthenticateAsync();
    }

    private static async Task<AuthenticateResult> InvokeForwardedHandlerAsync(
        BrokerSecurityOptions securityOptions,
        ILoggerFactory loggerFactory,
        Action<HttpContext> configureContext)
    {
        var context = new DefaultHttpContext();
        configureContext(context);
        IOptions<BrokerSecurityOptions> opts = Options.Create(securityOptions);
        var handler = new ManagementForwardedHeadersAuthenticationHandler(
            new StaticOptionsMonitor<ManagementForwardedHeadersAuthenticationOptions>(new ManagementForwardedHeadersAuthenticationOptions()),
            loggerFactory,
            UrlEncoder.Default,
            opts,
            new TrustedProxyMatcher(opts));
        var scheme = new AuthenticationScheme(BrokerSecuritySchemes.ManagementForwardedHeaders, null, typeof(ManagementForwardedHeadersAuthenticationHandler));
        await handler.InitializeAsync(scheme, context);
        return await handler.AuthenticateAsync();
    }

    private static DefaultHttpContext CreateContextWithBodyStream()
    {
        var context = new DefaultHttpContext();
        context.Response.Body = new MemoryStream();
        return context;
    }

    private static string ComputeSha256Hex(string input) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(input)));

    private sealed class StaticOptionsMonitor<T>(T currentValue) : IOptionsMonitor<T>
    {
        public T CurrentValue { get; } = currentValue;
        public T Get(string? name) => CurrentValue;
        public IDisposable? OnChange(Action<T, string?> listener) => null;
    }

    private sealed class FakeHostEnvironment(string environmentName) : IHostEnvironment
    {
        public string EnvironmentName { get; set; } = environmentName;
        public string ApplicationName { get; set; } = "ServiceBroker.Net.Tests";
        public string ContentRootPath { get; set; } = AppContext.BaseDirectory;
        public IFileProvider ContentRootFileProvider { get; set; } = new NullFileProvider();
    }

    private sealed record LogRecord(int EventId, LogLevel Level, string Message);

    private sealed class CapturingLoggerProvider : ILoggerProvider
    {
        private readonly ConcurrentQueue<LogRecord> _entries = new();

        public LogRecord[] Entries => _entries.ToArray();

        public void Clear() => _entries.Clear();

        public ILogger CreateLogger(string categoryName) => new CapturingLogger(_entries);

        public void Dispose()
        {
        }

        private sealed class CapturingLogger(ConcurrentQueue<LogRecord> entries) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter) =>
                entries.Enqueue(new LogRecord(eventId.Id, logLevel, formatter(state, exception)));
        }
    }

    private sealed class StubTopologyStateProvider(ITopologyModel model) : ITopologyStateProvider
    {
        public string ServiceInstanceId => "test-instance";
        public ITopologyModel CurrentModel => model;
        public bool IsInitialized => true;
        public Task InitializeAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<EndpointTopologyModel> RegisterEndpointAsync(string endpointName, bool enableNativePoisonHandling = true, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public string ResolveTargetServiceUri(string endpointName) =>
            TopologyModel.FormatEndpointServiceUri(model.ServicePrefix, endpointName);
        public bool TryExtractEndpointName(string serviceUri, [NotNullWhen(true)] out string? endpointName)
        {
            endpointName = null;
            return false;
        }
    }

    private sealed class StubScheduledMessageStore(ReadOnlyMemory<byte> envelopeBytes) : IScheduledMessageStore
    {
        private readonly ScheduledMessageRecord _record = new(
            Guid.NewGuid(),
            Guid.NewGuid(),
            ScheduledMessageOperationKind.Send,
            "orders",
            null,
            ["OrderPlaced"],
            envelopeBytes,
            DateTimeOffset.UtcNow.AddMinutes(5),
            ScheduledMessageStatus.Pending,
            DateTimeOffset.UtcNow,
            null);

        public Task InsertAsync(
            IBrokerTransactionContext transaction,
            string schemaName,
            Guid tokenId,
            Guid conversationHandle,
            ScheduledMessageOperationKind operationKind,
            string? targetEndpoint,
            string? partitionKey,
            IReadOnlyList<string>? messageTypes,
            ReadOnlyMemory<byte> envelopeJsonUtf8,
            DateTime scheduledEnqueueTimeUtc,
            DateTime createdAtUtc,
            CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task<ScheduledMessageEntry?> ClaimForDispatchAsync(
            IBrokerTransactionContext transaction,
            string schemaName,
            Guid conversationHandle,
            bool deleteOnCompletion,
            DateTime dispatchedAtUtc,
            CancellationToken cancellationToken = default) => Task.FromResult<ScheduledMessageEntry?>(null);

        public Task<Guid?> CancelAsync(
            IBrokerTransactionContext transaction,
            string schemaName,
            Guid tokenId,
            bool deleteOnCompletion,
            CancellationToken cancellationToken = default) => Task.FromResult<Guid?>(null);

        public Task<IReadOnlyList<ScheduledMessageRecord>> ListPendingAsync(string schemaName, int maxCount, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<ScheduledMessageRecord>>([_record]);

        public Task<long> CountPendingAsync(string schemaName, CancellationToken cancellationToken = default) =>
            Task.FromResult(1L);
        public Task MarkFailedAsync(IBrokerTransactionContext transaction, string schemaName, ScheduledMessageEntry entry, DateTime failedAtUtc, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<IReadOnlyList<ScheduledMessageRecord>> ListFailedAsync(string schemaName, int maxCount, CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlyList<ScheduledMessageRecord>>([]);
        public Task<long> CountFailedAsync(string schemaName, CancellationToken cancellationToken = default) => Task.FromResult(0L);
        public Task<bool> DeleteFailedAsync(string schemaName, Guid tokenId, CancellationToken cancellationToken = default) => Task.FromResult(false);
    }

    private sealed class StubScheduledMessageService : IScheduledMessageService
    {
        public Task<ScheduledMessageResult> ScheduleAsync(ScheduleMessageCommand command, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task<ScheduledMessageResult> ScheduleOnTransactionAsync(IBrokerTransactionContext transaction, ScheduleMessageCommand command, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task<bool> CancelAsync(Guid tokenId, CancellationToken cancellationToken = default) =>
            Task.FromResult(true);
    }

    private sealed class StubDeadLetterQueueStore(DeadLetterQueueEntry entry) : IDeadLetterQueueStore
    {
        public Task<DeadLetterPeekBatch> PeekAsync(
            string schemaName,
            string deadLetterQueueName,
            string deadLetterMessageTypeUri,
            int maxMatches,
            int maxScanCount,
            long maxScanBytes,
            Func<DeadLetterQueueEntry, bool>? predicate = null,
            CancellationToken cancellationToken = default)
        {
            bool matched = predicate is null || predicate(entry);
            return Task.FromResult(new DeadLetterPeekBatch(
                Entries: matched ? [entry] : [],
                ScannedCount: 1,
                HasMore: false));
        }

        public Task<bool> ServiceExistsAsync(
            IBrokerTransactionContext transaction,
            string serviceUri,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(true);
    }

    private sealed class StubTransactionFactory : IBrokerTransactionFactory
    {
        public ValueTask<IBrokerConnectionSession> OpenSessionAsync(bool ensureXactAbortOff = false, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public ValueTask<IBrokerTransactionContext> BeginAutonomousTransactionAsync(CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task ExecuteAutonomousAsync(Func<IBrokerTransactionContext, CancellationToken, Task> action, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task<TResult> ExecuteAutonomousAsync<TResult>(Func<IBrokerTransactionContext, CancellationToken, Task<TResult>> action, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
    }

    private sealed class StubDialogPool : IDialogPool
    {
        public long RotationCount => 0;
        public long NewBrokerRecoveryCount => 0;
        public Task CaptureServiceBrokerGuidAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public int SelectSlot(string? partitionKey, string? targetServiceOrEndpoint = null) => 0;
        public Task<CachedDialogSlot> AcquireSlotAsync(ITopologyModel model, string targetServiceUri, int slotIndex, string? contractUri = null, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task<CachedDialogSlot> RecoverBrokenSlotAsync(ITopologyModel model, string targetServiceUri, int slotIndex, Guid failedHandle, string? contractUri = null, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task SendWithRecoveryAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, string messageTypeUri, ReadOnlyMemory<byte> messageBody, string? contractUri = null, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task InvalidateHandleAsync(string schemaName, Guid conversationHandle, IBrokerTransactionContext? transaction = null, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task<int> RetireTargetServiceAsync(string schemaName, string targetServiceUri, CancellationToken cancellationToken = default) =>
            Task.FromResult(0);
        public Task<int> PurgeCrossDatabaseDialogsAsync(ITopologyModel model, CancellationToken cancellationToken = default) =>
            Task.FromResult(0);
        public Task<CachedDialogSlot> AcquireSlotForTransactionAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, string? contractUri = null, CancellationToken cancellationToken = default) => AcquireSlotAsync(model, targetServiceUri, slotIndex, contractUri, cancellationToken);
        public Task<CachedDialogSlot> RecoverBrokenSlotForTransactionAsync(ITopologyModel model, IBrokerTransactionContext transaction, string targetServiceUri, int slotIndex, Guid failedHandle, string? contractUri = null, CancellationToken cancellationToken = default) => RecoverBrokenSlotAsync(model, targetServiceUri, slotIndex, failedHandle, contractUri, cancellationToken);
    }

    private sealed class StubTransport : IServiceBrokerTransport
    {
        public Task<Guid> BeginDialogAsync(IBrokerTransactionContext transaction, string fromServiceUri, string toServiceUri, string contractUri, bool enableEncryption = false, int? lifetimeSeconds = null, string? brokerInstanceSpecifier = null, Guid? relatedConversationGroupId = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(Guid.NewGuid());
        public Task SendAsync(IBrokerTransactionContext transaction, Guid conversationHandle, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task SendMulticastAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(IBrokerTransactionContext transaction, string schemaName, string queueName, int batchSize, int waitTimeoutMs, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<ReceivedBrokerMessage>>([]);
        public Task EndConversationAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int? errorCode = null, string? errorDescription = null, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task BeginConversationTimerAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int timeoutSeconds, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class StubDispatcher : IBrokerMessageDispatcher
    {
        public Task SendAsync(string endpointName, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task SendBatchAsync(IReadOnlyList<(string EndpointName, ReadOnlyMemory<byte> EnvelopeUtf8Bytes, string? PartitionKey)> messages, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task SendOnTransactionAsync(IBrokerTransactionContext transaction, string targetServiceUri, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task<PublishDispatchResult> PublishAsync(IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(new PublishDispatchResult(0, RoutedToAlternate: false));
        public Task PublishBatchAsync(IReadOnlyList<PublishBatchItem> messages, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task<PublishDispatchResult> PublishOnTransactionAsync(IBrokerTransactionContext transaction, IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(new PublishDispatchResult(0, RoutedToAlternate: false));
    }
}
