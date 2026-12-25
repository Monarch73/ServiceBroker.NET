using System.Net;
using System.Security.Claims;
using System.Security.Cryptography;
using System.Text;
using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Security;

namespace ServiceBroker.Net.Tests.Unit;

[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ManagementSecurityCoreTests
{
    [TestMethod]
    public void BrokerSecuritySchemes_ResolveManagementScheme_MapsAllFiveModes()
    {
        Assert.IsNull(BrokerSecuritySchemes.ResolveManagementScheme(ManagementAuthMode.Anonymous));
        Assert.AreEqual(BrokerSecuritySchemes.ManagementApiKey, BrokerSecuritySchemes.ResolveManagementScheme(ManagementAuthMode.ApiKey));
        Assert.AreEqual(BrokerSecuritySchemes.ManagementJwtBearer, BrokerSecuritySchemes.ResolveManagementScheme(ManagementAuthMode.JwtBearer));
        Assert.AreEqual(BrokerSecuritySchemes.ManagementCookie, BrokerSecuritySchemes.ResolveManagementScheme(ManagementAuthMode.OpenIdConnect));
        Assert.AreEqual(BrokerSecuritySchemes.ManagementForwardedHeaders, BrokerSecuritySchemes.ResolveManagementScheme(ManagementAuthMode.ForwardedHeaders));
    }

    [TestMethod]
    public void Validator_AnonymousDefault_Succeeds()
    {
        var validator = new BrokerSecurityOptionsValidator();
        ValidateOptionsResult result = validator.Validate(null, new BrokerSecurityOptions());

        Assert.IsTrue(result.Succeeded, result.FailureMessage);
    }

    [TestMethod]
    public void Validator_UndefinedModeAndInvalidRoles_Fail()
    {
        var validator = new BrokerSecurityOptionsValidator();

        var invalidMode = new BrokerSecurityOptions
        {
            Management = { Mode = (ManagementAuthMode)999 },
        };
        Assert.IsTrue(validator.Validate(null, invalidMode).Failed);

        var blankRoles = new BrokerSecurityOptions
        {
            Management =
            {
                Roles = new ManagementRoleMappingOptions
                {
                    ViewerRoles = ["viewer", " "],
                    OperatorRoles = [],
                    AdminRoles = ["admin"],
                    PayloadReaderRoles = ["payload-reader"],
                },
            },
        };
        ValidateOptionsResult roleResult = validator.Validate(null, blankRoles);
        Assert.IsTrue(roleResult.Failed);
        Assert.Contains("ViewerRoles", roleResult.FailureMessage ?? string.Empty, StringComparison.Ordinal);
        Assert.Contains("OperatorRoles", roleResult.FailureMessage ?? string.Empty, StringComparison.Ordinal);
    }

    [TestMethod]
    public void Validator_ApiKeyMode_ValidatesEntriesWithoutLeakingHashes()
    {
        var validator = new BrokerSecurityOptionsValidator();
        string validHash = ComputeSha256Hex("super-secret-mgmt-key");
        const string badHash = "not-a-valid-sha256-secret-value";

        var valid = new BrokerSecurityOptions
        {
            Management =
            {
                Mode = ManagementAuthMode.ApiKey,
                ApiKeys =
                [
                    new ApiKeyCredentialOptions { Principal = "ops-bot", KeySha256 = validHash, Roles = ["operator"], Enabled = true },
                ],
            },
        };
        Assert.IsTrue(validator.Validate(null, valid).Succeeded);

        var noEnabledKeys = new BrokerSecurityOptions
        {
            Management =
            {
                Mode = ManagementAuthMode.ApiKey,
                ApiKeys =
                [
                    new ApiKeyCredentialOptions { Principal = "ops-bot", KeySha256 = validHash, Enabled = false },
                ],
            },
        };
        Assert.IsTrue(validator.Validate(null, noEnabledKeys).Failed);

        var invalidEntry = new BrokerSecurityOptions
        {
            Management =
            {
                Mode = ManagementAuthMode.ApiKey,
                ApiKeys =
                [
                    new ApiKeyCredentialOptions { Principal = "", KeySha256 = badHash, Enabled = true },
                ],
            },
        };
        ValidateOptionsResult result = validator.Validate(null, invalidEntry);
        Assert.IsTrue(result.Failed);
        Assert.DoesNotContain(badHash, result.FailureMessage ?? string.Empty, StringComparison.Ordinal);
        Assert.DoesNotContain(validHash, result.FailureMessage ?? string.Empty, StringComparison.Ordinal);
    }

    [TestMethod]
    public void Validator_JwtBearerMode_ValidatesRequiredSettings()
    {
        var validator = new BrokerSecurityOptionsValidator();

        var valid = new BrokerSecurityOptions
        {
            Management =
            {
                Mode = ManagementAuthMode.JwtBearer,
                JwtBearer = new JwtBearerSecurityOptions
                {
                    Authority = "https://idp.example.com",
                    Audience = "servicebroker-mgmt",
                },
            },
        };
        Assert.IsTrue(validator.Validate(null, valid).Succeeded);

        var missing = new BrokerSecurityOptions
        {
            Management = { Mode = ManagementAuthMode.JwtBearer, JwtBearer = null },
        };
        Assert.IsTrue(validator.Validate(null, missing).Failed);

        var invalidFields = new BrokerSecurityOptions
        {
            Management =
            {
                Mode = ManagementAuthMode.JwtBearer,
                JwtBearer = new JwtBearerSecurityOptions
                {
                    Authority = "ftp://idp.example.com",
                    MetadataAddress = "not-a-uri",
                    Audience = " ",
                    PrincipalClaimTypes = [],
                },
            },
        };
        ValidateOptionsResult result = validator.Validate(null, invalidFields);
        Assert.IsTrue(result.Failed);
        Assert.Contains("Authority", result.FailureMessage ?? string.Empty, StringComparison.Ordinal);
        Assert.Contains("MetadataAddress", result.FailureMessage ?? string.Empty, StringComparison.Ordinal);
        Assert.Contains("Audience", result.FailureMessage ?? string.Empty, StringComparison.Ordinal);
        Assert.Contains("PrincipalClaimTypes", result.FailureMessage ?? string.Empty, StringComparison.Ordinal);
    }

    [TestMethod]
    public void Validator_OpenIdConnectMode_ValidatesSettingsWithoutLeakingClientSecret()
    {
        var validator = new BrokerSecurityOptionsValidator();
        const string secret = "super-confidential-oidc-secret-xyz";

        var valid = new BrokerSecurityOptions
        {
            Management =
            {
                Mode = ManagementAuthMode.OpenIdConnect,
                OpenIdConnect = new OpenIdConnectSecurityOptions
                {
                    Authority = "https://login.example.com",
                    ClientId = "sb-webui",
                    ClientSecret = secret,
                },
            },
        };
        Assert.IsTrue(validator.Validate(null, valid).Succeeded);

        var invalid = new BrokerSecurityOptions
        {
            Management =
            {
                Mode = ManagementAuthMode.OpenIdConnect,
                OpenIdConnect = new OpenIdConnectSecurityOptions
                {
                    Authority = null,
                    MetadataAddress = null,
                    ClientId = "",
                    ClientSecret = secret,
                    CallbackPath = "no-leading-slash",
                    SignedOutCallbackPath = "/bad\npath",
                    CookieExpiration = TimeSpan.Zero,
                    CookieName = " ",
                    PrincipalClaimTypes = [],
                    Scopes = ["openid", " "],
                },
            },
        };
        ValidateOptionsResult result = validator.Validate(null, invalid);
        Assert.IsTrue(result.Failed);
        string message = result.FailureMessage ?? string.Empty;
        Assert.DoesNotContain(secret, message, StringComparison.Ordinal);
        Assert.Contains("ClientId", message, StringComparison.Ordinal);
        Assert.Contains("CallbackPath", message, StringComparison.Ordinal);
        Assert.Contains("SignedOutCallbackPath", message, StringComparison.Ordinal);
        Assert.Contains("CookieExpiration", message, StringComparison.Ordinal);
        Assert.Contains("CookieName", message, StringComparison.Ordinal);
        Assert.Contains("PrincipalClaimTypes", message, StringComparison.Ordinal);
        Assert.Contains("Scopes", message, StringComparison.Ordinal);
    }

    [TestMethod]
    public void Validator_ForwardedHeadersMode_FailsClosedAndRejectsCatchAllCidrs()
    {
        var validator = new BrokerSecurityOptionsValidator();

        var valid = new BrokerSecurityOptions
        {
            Management =
            {
                Mode = ManagementAuthMode.ForwardedHeaders,
                ForwardedHeaders = new ForwardedHeadersSecurityOptions
                {
                    TrustedProxies = ["127.0.0.1", "::1"],
                    TrustedNetworks = ["10.244.0.0/16", "fd00::/64"],
                    TrustForwardLimit = 2,
                },
            },
        };
        Assert.IsTrue(validator.Validate(null, valid).Succeeded);

        var emptyAllowlist = new BrokerSecurityOptions
        {
            Management =
            {
                Mode = ManagementAuthMode.ForwardedHeaders,
                ForwardedHeaders = new ForwardedHeadersSecurityOptions(),
            },
        };
        Assert.IsTrue(validator.Validate(null, emptyAllowlist).Failed);

        string[] catchAllCidrs = ["0.0.0.0/0", "::/0"];
        foreach (string catchAll in catchAllCidrs)
        {
            var catchAllOptions = new BrokerSecurityOptions
            {
                Management =
                {
                    Mode = ManagementAuthMode.ForwardedHeaders,
                    ForwardedHeaders = new ForwardedHeadersSecurityOptions
                    {
                        TrustedNetworks = [catchAll],
                    },
                },
            };
            ValidateOptionsResult catchAllResult = validator.Validate(null, catchAllOptions);
            Assert.IsTrue(catchAllResult.Failed, $"Expected catch-all CIDR '{catchAll}' to be rejected.");
        }

        var malformed = new BrokerSecurityOptions
        {
            Management =
            {
                Mode = ManagementAuthMode.ForwardedHeaders,
                ForwardedHeaders = new ForwardedHeadersSecurityOptions
                {
                    UserHeaderName = " ",
                    RoleDelimiters = [""],
                    TrustedProxies = ["not-an-ip"],
                    TrustedNetworks = ["10.0.0.0/99"],
                    TrustForwardLimit = 11,
                },
            },
        };
        ValidateOptionsResult malformedResult = validator.Validate(null, malformed);
        Assert.IsTrue(malformedResult.Failed);
        string msg = malformedResult.FailureMessage ?? string.Empty;
        Assert.Contains("UserHeaderName", msg, StringComparison.Ordinal);
        Assert.Contains("RoleDelimiters", msg, StringComparison.Ordinal);
        Assert.Contains("TrustedProxies", msg, StringComparison.Ordinal);
        Assert.Contains("TrustedNetworks", msg, StringComparison.Ordinal);
        Assert.Contains("TrustForwardLimit", msg, StringComparison.Ordinal);

        var zeroLimit = new BrokerSecurityOptions
        {
            Management =
            {
                Mode = ManagementAuthMode.ForwardedHeaders,
                ForwardedHeaders = new ForwardedHeadersSecurityOptions
                {
                    TrustedProxies = ["127.0.0.1"],
                    TrustForwardLimit = 0,
                },
            },
        };
        Assert.IsTrue(validator.Validate(null, zeroLimit).Failed);
    }

    [TestMethod]
    public void ManagementRoleEvaluator_EnforcesHierarchyAndCustomRoleMappings()
    {
        var evaluator = new ManagementRoleEvaluator(Options.Create(new BrokerSecurityOptions
        {
            Management =
            {
                Roles = new ManagementRoleMappingOptions
                {
                    ViewerRoles = ["sb.read"],
                    OperatorRoles = ["sb.ops"],
                    AdminRoles = ["sb.admin"],
                    PayloadReaderRoles = ["sb.payload"],
                },
            },
        }));

        BrokerPrincipal anonymous = BrokerPrincipal.Anonymous;
        Assert.IsFalse(evaluator.HasViewer(anonymous));
        Assert.IsFalse(evaluator.HasOperator(anonymous));
        Assert.IsFalse(evaluator.HasAdmin(anonymous));
        Assert.IsFalse(evaluator.HasPayloadReader(anonymous));

        var viewer = CreatePrincipal("viewer-user", "SB.READ");
        Assert.IsTrue(evaluator.HasViewer(viewer));
        Assert.IsTrue(evaluator.HasTier(viewer, ManagementRoleTier.Viewer));
        Assert.IsFalse(evaluator.HasOperator(viewer));
        Assert.IsFalse(evaluator.HasAdmin(viewer));
        Assert.IsFalse(evaluator.HasPayloadReader(viewer));

        var ops = CreatePrincipal("ops-user", "sb.ops");
        Assert.IsTrue(evaluator.HasViewer(ops));
        Assert.IsTrue(evaluator.HasOperator(ops));
        Assert.IsTrue(evaluator.HasTier(ops, ManagementRoleTier.Operator));
        Assert.IsFalse(evaluator.HasAdmin(ops));
        Assert.IsFalse(evaluator.HasPayloadReader(ops));

        var admin = CreatePrincipal("admin-user", "sb.admin");
        Assert.IsTrue(evaluator.HasViewer(admin));
        Assert.IsTrue(evaluator.HasOperator(admin));
        Assert.IsTrue(evaluator.HasAdmin(admin));
        Assert.IsTrue(evaluator.HasTier(admin, ManagementRoleTier.Admin));
        Assert.IsTrue(evaluator.HasPayloadReader(admin));

        var payloadOnly = CreatePrincipal("auditor", "sb.payload");
        Assert.IsTrue(evaluator.HasPayloadReader(payloadOnly));
        Assert.IsFalse(evaluator.HasViewer(payloadOnly));
        Assert.IsFalse(evaluator.HasOperator(payloadOnly));
        Assert.IsFalse(evaluator.HasAdmin(payloadOnly));
    }

    [TestMethod]
    public void ManagementRoleEvaluator_BuildCapabilities_AppliesOperationalOverridesAndPayloadRbac()
    {
        var evaluator = new ManagementRoleEvaluator(Options.Create(new BrokerSecurityOptions()));
        var viewer = CreatePrincipal("v", "viewer");
        var ops = CreatePrincipal("o", "operator");
        var admin = CreatePrincipal("a", "admin");
        var viewerWithPayload = CreatePrincipal("vp", "viewer", "payload-reader");

        ManagementCapabilitiesDto anonNoPayload = evaluator.BuildCapabilities(
            BrokerPrincipal.Anonymous,
            new ManagementOptions { EnablePayloadInspection = false, AllowAdministrativeDialogCleanup = true },
            ManagementAuthMode.Anonymous);
        Assert.IsTrue(anonNoPayload.CanView);
        Assert.IsTrue(anonNoPayload.CanCancelScheduled);
        Assert.IsTrue(anonNoPayload.CanCleanupDialogs);
        Assert.IsFalse(anonNoPayload.CanInspectPayloads);

        ManagementCapabilitiesDto adminReadOnly = evaluator.BuildCapabilities(
            admin,
            new ManagementOptions
            {
                ReadOnlyMode = true,
                AllowAdministrativeDialogCleanup = true,
                EnablePayloadInspection = false,
            },
            ManagementAuthMode.ApiKey);
        Assert.IsTrue(adminReadOnly.CanView);
        Assert.IsTrue(adminReadOnly.CanExportTopologyScript);
        Assert.IsTrue(adminReadOnly.CanValidateTopology);
        Assert.IsFalse(adminReadOnly.CanReplayDlq);
        Assert.IsFalse(adminReadOnly.CanPurgeDlq);
        Assert.IsFalse(adminReadOnly.CanCancelScheduled);
        Assert.IsFalse(adminReadOnly.CanDeleteSubscriptions);
        Assert.IsFalse(adminReadOnly.CanCleanupDialogs);
        Assert.IsFalse(adminReadOnly.CanInspectPayloads);

        ManagementCapabilitiesDto adminPayloadNoCleanup = evaluator.BuildCapabilities(
            admin,
            new ManagementOptions
            {
                ReadOnlyMode = false,
                AllowAdministrativeDialogCleanup = false,
                EnablePayloadInspection = true,
            },
            ManagementAuthMode.JwtBearer);
        Assert.IsTrue(adminPayloadNoCleanup.CanCancelScheduled);
        Assert.IsFalse(adminPayloadNoCleanup.CanCleanupDialogs);
        Assert.IsTrue(adminPayloadNoCleanup.CanInspectPayloads);

        ManagementCapabilitiesDto opsWithPayloadEnabled = evaluator.BuildCapabilities(
            ops,
            new ManagementOptions { EnablePayloadInspection = true },
            ManagementAuthMode.JwtBearer);
        Assert.IsTrue(opsWithPayloadEnabled.CanReplayDlq);
        Assert.IsFalse(opsWithPayloadEnabled.CanCleanupDialogs);
        Assert.IsFalse(opsWithPayloadEnabled.CanInspectPayloads);

        ManagementCapabilitiesDto viewerPayloadCaps = evaluator.BuildCapabilities(
            viewerWithPayload,
            new ManagementOptions { EnablePayloadInspection = true },
            ManagementAuthMode.OpenIdConnect);
        Assert.IsTrue(viewerPayloadCaps.CanView);
        Assert.IsFalse(viewerPayloadCaps.CanReplayDlq);
        Assert.IsTrue(viewerPayloadCaps.CanInspectPayloads);

        ManagementCapabilitiesDto plainViewerCaps = evaluator.BuildCapabilities(
            viewer,
            new ManagementOptions { EnablePayloadInspection = true },
            ManagementAuthMode.OpenIdConnect);
        Assert.IsFalse(plainViewerCaps.CanInspectPayloads);
    }

    [TestMethod]
    public void TrustedProxyMatcher_MatchesExactIpsCidrsAndMappedIpv6AndFailsClosed()
    {
        var matcher = new TrustedProxyMatcher(Options.Create(new BrokerSecurityOptions
        {
            Management =
            {
                ForwardedHeaders = new ForwardedHeadersSecurityOptions
                {
                    TrustedProxies = ["127.0.0.1", "::1"],
                    TrustedNetworks = ["10.244.0.0/16", "fd00:1::/48", "0.0.0.0/0"],
                },
            },
        }));

        Assert.IsTrue(matcher.IsTrusted(IPAddress.Parse("127.0.0.1")));
        Assert.IsTrue(matcher.IsTrusted(IPAddress.Parse("::1")));
        Assert.IsTrue(matcher.IsTrusted(IPAddress.Parse("::ffff:127.0.0.1")));
        Assert.IsTrue(matcher.IsTrusted(IPAddress.Parse("10.244.12.34")));
        Assert.IsTrue(matcher.IsTrusted(IPAddress.Parse("::ffff:10.244.1.2")));
        Assert.IsTrue(matcher.IsTrusted(IPAddress.Parse("fd00:1::abcd")));
        Assert.IsFalse(matcher.IsTrusted(IPAddress.Parse("192.168.1.50")));
        Assert.IsFalse(matcher.IsTrusted(IPAddress.Parse("203.0.113.10")));
        Assert.IsFalse(matcher.IsTrusted(IPAddress.Parse("fd00:2::1")));
        Assert.IsFalse(matcher.IsTrusted(null));

        var emptyMatcher = new TrustedProxyMatcher(Options.Create(new BrokerSecurityOptions()));
        Assert.IsFalse(emptyMatcher.IsTrusted(IPAddress.Loopback));
    }

    [TestMethod]
    public void BrokerPrincipalResolver_ResolveForManagement_HandlesJwtAndOidcClaimsAndScopes()
    {
        var resolver = new BrokerPrincipalResolver(Options.Create(new BrokerSecurityOptions
        {
            Management =
            {
                Mode = ManagementAuthMode.OpenIdConnect,
                JwtBearer = new JwtBearerSecurityOptions
                {
                    Authority = "https://idp.example.com",
                    Audience = "sb-mgmt",
                    PrincipalClaimTypes = ["azp", "sub"],
                    RoleClaimType = "roles",
                    ScopeClaimType = "scp",
                },
                OpenIdConnect = new OpenIdConnectSecurityOptions
                {
                    Authority = "https://login.example.com",
                    ClientId = "sb-webui",
                    PrincipalClaimTypes = ["preferred_username", "email", "sub"],
                    RoleClaimType = "groups",
                    ScopeClaimType = "scope",
                },
            },
        }));

        var jwtIdentity = new ClaimsIdentity(
            [
                new Claim("azp", "ci-deployer"),
                new Claim("sub", "sub-123"),
                new Claim("roles", "operator"),
                new Claim("scp", "viewer payload-reader"),
            ],
            BrokerSecuritySchemes.ManagementJwtBearer);

        BrokerPrincipal jwtPrincipal = resolver.ResolveForManagement(new ClaimsPrincipal(jwtIdentity));
        Assert.IsTrue(jwtPrincipal.IsAuthenticated);
        Assert.AreEqual("ci-deployer", jwtPrincipal.PrincipalId);
        Assert.AreEqual(BrokerSecuritySchemes.ManagementJwtBearer, jwtPrincipal.AuthenticationScheme);
        Assert.IsTrue(jwtPrincipal.Roles.Contains("operator"));
        Assert.IsTrue(jwtPrincipal.Roles.Contains("viewer"));
        Assert.IsTrue(jwtPrincipal.Roles.Contains("payload-reader"));

        var oidcIdentity = new ClaimsIdentity(
            [
                new Claim("preferred_username", "alice@example.com"),
                new Claim("sub", "oidc-sub-999"),
                new Claim("groups", "admin"),
                new Claim("scope", "openid profile viewer"),
            ],
            BrokerSecuritySchemes.ManagementCookie);

        BrokerPrincipal oidcPrincipal = resolver.ResolveForManagement(new ClaimsPrincipal(oidcIdentity));
        Assert.IsTrue(oidcPrincipal.IsAuthenticated);
        Assert.AreEqual("alice@example.com", oidcPrincipal.PrincipalId);
        Assert.AreEqual(BrokerSecuritySchemes.ManagementCookie, oidcPrincipal.AuthenticationScheme);
        Assert.IsTrue(oidcPrincipal.Roles.Contains("admin"));
        Assert.IsTrue(oidcPrincipal.Roles.Contains("viewer"));

        BrokerPrincipal anonymous = resolver.ResolveForManagement(new ClaimsPrincipal(new ClaimsIdentity()));
        Assert.IsFalse(anonymous.IsAuthenticated);
        Assert.AreEqual(BrokerPrincipal.Anonymous, anonymous);
    }

    [TestMethod]
    public void JwtBearerOptionsHelper_Apply_ConfiguresExpectedTokenValidationParameters()
    {
        var options = new JwtBearerOptions();
        var jwt = new JwtBearerSecurityOptions
        {
            Authority = "https://idp.example.com",
            MetadataAddress = "https://idp.example.com/.well-known/openid-configuration",
            Audience = "servicebroker-mgmt",
            RequireHttpsMetadata = true,
            ValidIssuers = ["https://idp.example.com"],
            PrincipalClaimTypes = ["preferred_username", "sub"],
            RoleClaimType = "roles",
        };

        JwtBearerOptionsHelper.Apply(options, jwt);

        Assert.AreEqual("https://idp.example.com", options.Authority);
        Assert.AreEqual("https://idp.example.com/.well-known/openid-configuration", options.MetadataAddress);
        Assert.AreEqual("servicebroker-mgmt", options.Audience);
        Assert.IsTrue(options.RequireHttpsMetadata);
        Assert.IsFalse(options.MapInboundClaims);
        Assert.IsTrue(options.TokenValidationParameters.ValidateIssuer);
        Assert.IsTrue(options.TokenValidationParameters.ValidateAudience);
        Assert.AreEqual("servicebroker-mgmt", options.TokenValidationParameters.ValidAudience);
        Assert.AreEqual("roles", options.TokenValidationParameters.RoleClaimType);
        Assert.AreEqual("preferred_username", options.TokenValidationParameters.NameClaimType);
    }

    [TestMethod]
    public void ManagementAuthMeDto_DefaultsOptionalUrlsToNull()
    {
        var caps = new ManagementCapabilitiesDto(
            CanView: true,
            CanExportTopologyScript: true,
            CanValidateTopology: false,
            CanReplayDlq: false,
            CanPurgeDlq: false,
            CanCancelScheduled: false,
            CanDeleteSubscriptions: false,
            CanCleanupDialogs: false,
            CanInspectPayloads: false);

        var dto = new ManagementAuthMeDto(
            IsAuthenticated: true,
            AuthMode: nameof(ManagementAuthMode.ApiKey),
            Principal: "reader",
            AuthenticationScheme: BrokerSecuritySchemes.ManagementApiKey,
            Roles: ["viewer"],
            Capabilities: caps);

        Assert.IsTrue(dto.IsAuthenticated);
        Assert.AreEqual("reader", dto.Principal);
        Assert.AreEqual(caps, dto.Capabilities);
        Assert.IsNull(dto.LoginUrl);
        Assert.IsNull(dto.LogoutUrl);
    }

    private static BrokerPrincipal CreatePrincipal(string principalId, params string[] roles) =>
        new(
            IsAuthenticated: true,
            PrincipalId: principalId,
            AuthenticationScheme: BrokerSecuritySchemes.ManagementApiKey,
            Roles: new HashSet<string>(roles, StringComparer.OrdinalIgnoreCase));

    private static string ComputeSha256Hex(string secret)
    {
        byte[] digest = SHA256.HashData(Encoding.UTF8.GetBytes(secret));
        return Convert.ToHexStringLower(digest);
    }
}
