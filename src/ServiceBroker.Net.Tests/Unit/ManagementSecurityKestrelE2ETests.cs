using System.Buffers.Text;
using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.RegularExpressions;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.DataProtection;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Security;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Health;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Management;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Security;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;
using ServiceBroker.Net.Service.WebUi;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Zero-Docker in-process real Kestrel end-to-end security matrix for the Management HTTP control plane
/// (<c>Feature #06</c>), covering all 5 authentication modes × 6 roles × 14 routes, defense-in-depth overrides,
/// OIDC PKCE/cookie/logout/open-redirect/CSRF protections, trusted-proxy anti-spoofing, simultaneous dual-port
/// <c>:5000</c>/<c>:5001</c> auth &amp; isolation, unconfigured-host OpenAPI protection, and strict script-hash CSP.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed partial class ManagementSecurityKestrelE2ETests
{
    private const string OrdersEndpoint = "orders";
    private const string OrdersEventUrn = "urn:message:orders:order-created:v1";
    private const string OrdersServiceUri = "//servicebroker.net/services/orders";
    private const string JwtAudience = "servicebroker-mgmt-e2e";
    private const string JwtKeyId = "mgmt-e2e-rsa-1";
    private const string OidcClientId = "servicebroker-webui-e2e";
    private const string OidcClientSecret = "oidc-e2e-secret-not-for-logs";
    private const string OidcCookieName = ".ServiceBroker.Management.E2E";
    private const string MtlsPrincipal = "orders-mtls-worker";
    private const string GrpcValidApiKey = "sb-grpc-e2e-valid-key-012345";
    private const string MgmtKeyZeroRole = "sb-mgmt-zero-role-key-0001";
    private const string MgmtKeyViewer = "sb-mgmt-viewer-key-0002";
    private const string MgmtKeyViewerPayload = "sb-mgmt-viewer-payload-key-0003";
    private const string MgmtKeyOperator = "sb-mgmt-operator-key-0004";
    private const string MgmtKeyAdmin = "sb-mgmt-admin-key-0005";
    private const string SecretPayloadMarker = "super-sensitive-order-payload-value";
    private const string ProblemJsonMediaType = "application/problem+json";
    private const string ForwardedUserHeader = "X-Forwarded-User";
    private const string ForwardedRolesHeader = "X-Forwarded-Roles";

    private static readonly string[] SupportedJwtAlgorithms = ["RS256"];
    private static readonly string[] SupportedResponseTypes = ["code"];
    private static readonly string[] SupportedPkceMethods = ["S256"];
    private static readonly string[] RoleNamesZero = [];
    private static readonly string[] RoleNamesViewer = ["viewer"];
    private static readonly string[] RoleNamesViewerPayload = ["viewer", "payload-reader"];
    private static readonly string[] RoleNamesOperator = ["operator"];
    private static readonly string[] RoleNamesAdmin = ["admin"];
    private static readonly Guid MatrixScheduledTokenId = Guid.Parse("01960000-0000-7000-8000-000000000001");
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);
    private static readonly JsonSerializerOptions DlqJsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        PropertyNameCaseInsensitive = true,
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        Converters = { new JsonStringEnumConverter(JsonNamingPolicy.CamelCase) },
    };

    public TestContext TestContext { get; set; } = null!;

    private enum MatrixRole
    {
        Unauthenticated,
        ZeroRole,
        Viewer,
        ViewerPayloadReader,
        Operator,
        Admin,
    }

    [TestMethod]
    [DataRow(ManagementAuthMode.Anonymous)]
    [DataRow(ManagementAuthMode.ApiKey)]
    [DataRow(ManagementAuthMode.JwtBearer)]
    [DataRow(ManagementAuthMode.OpenIdConnect)]
    [DataRow(ManagementAuthMode.ForwardedHeaders)]
    public async Task AuthModeMatrix_EnforcesRbacPayloadRedactionCapabilitiesAndAnonymousHealthAcrossAll14Routes(
        ManagementAuthMode mode)
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using EphemeralOidcServer? oidc = mode is ManagementAuthMode.JwtBearer or ManagementAuthMode.OpenIdConnect
            ? await EphemeralOidcServer.StartAsync(ct)
            : null;

        await using ManagementE2EServerHost server = await ManagementE2EServerHost.StartAsync(
            configureManagement: mgmt =>
            {
                mgmt.EnableWebUi = true;
                mgmt.EnableOpenApi = true;
                mgmt.ReadOnlyMode = false;
                mgmt.EnablePayloadInspection = true;
                mgmt.AllowAdministrativeDialogCleanup = true;
            },
            configureSecurity: security => ConfigureManagementAuthMode(security, mode, oidc, trustLoopbackProxy: true),
            ct: ct);

        if (mode == ManagementAuthMode.Anonymous)
        {
            using var client = new HttpClient { BaseAddress = server.HttpAddress };
            await AssertAllRoutesForAnonymousModeAsync(client, ct);
            return;
        }

        MatrixRole[] roles =
        [
            MatrixRole.Unauthenticated,
            MatrixRole.ZeroRole,
            MatrixRole.Viewer,
            MatrixRole.ViewerPayloadReader,
            MatrixRole.Operator,
            MatrixRole.Admin,
        ];

        foreach (MatrixRole role in roles)
        {
            using HttpClient client = await CreateRoleClientAsync(server.HttpAddress, mode, role, oidc, ct);
            await AssertAllRoutesForRoleAsync(client, mode, role, server, oidc, ct);
        }
    }

    [TestMethod]
    public async Task DefenseInDepthOverrides_ReadOnlyCleanupAndPayloadInspection_AlwaysOverrideAdminAndPayloadReader()
    {
        CancellationToken ct = TestContext.CancellationToken;

        await using ManagementE2EServerHost readOnlyServer = await ManagementE2EServerHost.StartAsync(
            configureManagement: mgmt =>
            {
                mgmt.ReadOnlyMode = true;
                mgmt.AllowAdministrativeDialogCleanup = false;
                mgmt.EnablePayloadInspection = false;
            },
            configureSecurity: ConfigureApiKeyOnly,
            ct: ct);

        using HttpClient adminClient = CreateApiKeyClient(readOnlyServer.HttpAddress, MgmtKeyAdmin);
        using HttpClient payloadReaderClient = CreateApiKeyClient(readOnlyServer.HttpAddress, MgmtKeyViewerPayload);

        // ReadOnlyMode = true blocks all 5 mutating routes even for Admin.
        await AssertStatusAsync(adminClient, HttpMethod.Post, "/api/v1/endpoints/orders/dlq/replay", new DeadLetterReplayRequest(5), HttpStatusCode.Forbidden, ct);
        await AssertStatusAsync(adminClient, HttpMethod.Delete, "/api/v1/endpoints/orders/dlq", new DeadLetterPurgeRequest(Confirm: true, MaxCount: 5), HttpStatusCode.Forbidden, ct);
        await AssertStatusAsync(adminClient, HttpMethod.Delete, $"/api/v1/scheduled/{MatrixScheduledTokenId}", body: null, HttpStatusCode.Forbidden, ct);
        await AssertStatusAsync(adminClient, HttpMethod.Delete, "/api/v1/subscriptions", new DeleteSubscriptionRequest(OrdersEventUrn, OrdersServiceUri), HttpStatusCode.Forbidden, ct);
        await AssertStatusAsync(adminClient, HttpMethod.Post, "/api/v1/admin/cleanup-dialogs", new CleanupDialogsRequest(ConfirmForce: true, OlderThanMinutes: 60, MaxDialogs: 10), HttpStatusCode.Forbidden, ct);

        // Non-mutating POST /api/v1/topology/validate remains allowed (200 OK).
        await AssertStatusAsync(adminClient, HttpMethod.Post, "/api/v1/topology/validate", body: null, HttpStatusCode.OK, ct);

        // EnablePayloadInspection = false redacts payloads even for Admin and PayloadReader.
        foreach (HttpClient client in new[] { adminClient, payloadReaderClient })
        {
            DeadLetterPeekResponse? dlq = await client.GetFromJsonAsync<DeadLetterPeekResponse>("/api/v1/endpoints/orders/dlq", JsonOptions, ct);
            Assert.IsNotNull(dlq);
            Assert.IsFalse(dlq.PayloadInspectionEnabled);
            Assert.IsNotEmpty(dlq.Messages);
            Assert.IsTrue(dlq.Messages[0].PayloadRedacted);
            Assert.IsNull(dlq.Messages[0].Payload);

            ScheduledMessagesResponse? scheduled = await client.GetFromJsonAsync<ScheduledMessagesResponse>("/api/v1/scheduled", JsonOptions, ct);
            Assert.IsNotNull(scheduled);
            Assert.IsFalse(scheduled.PayloadInspectionEnabled);
            Assert.IsNotEmpty(scheduled.Messages);
            Assert.IsTrue(scheduled.Messages[0].PayloadRedacted);
            Assert.IsNull(scheduled.Messages[0].Payload);

            ManagementAuthMeDto? me = await client.GetFromJsonAsync<ManagementAuthMeDto>("/api/v1/auth/me", JsonOptions, ct);
            Assert.IsNotNull(me);
            Assert.IsFalse(me.Capabilities.CanInspectPayloads);
            Assert.IsFalse(me.Capabilities.CanReplayDlq);
            Assert.IsFalse(me.Capabilities.CanPurgeDlq);
            Assert.IsFalse(me.Capabilities.CanCancelScheduled);
            Assert.IsFalse(me.Capabilities.CanDeleteSubscriptions);
            Assert.IsFalse(me.Capabilities.CanCleanupDialogs);
            Assert.IsTrue(me.Capabilities.CanValidateTopology || client == payloadReaderClient);
        }

        // AllowAdministrativeDialogCleanup = false blocks cleanup even when ReadOnlyMode = false and caller is Admin.
        await using ManagementE2EServerHost noCleanupServer = await ManagementE2EServerHost.StartAsync(
            configureManagement: mgmt =>
            {
                mgmt.ReadOnlyMode = false;
                mgmt.AllowAdministrativeDialogCleanup = false;
                mgmt.EnablePayloadInspection = true;
            },
            configureSecurity: ConfigureApiKeyOnly,
            ct: ct);

        using HttpClient writableAdminClient = CreateApiKeyClient(noCleanupServer.HttpAddress, MgmtKeyAdmin);
        await AssertStatusAsync(
            writableAdminClient,
            HttpMethod.Post,
            "/api/v1/admin/cleanup-dialogs",
            new CleanupDialogsRequest(ConfirmForce: true, OlderThanMinutes: 60, MaxDialogs: 10),
            HttpStatusCode.Forbidden,
            ct);

        ManagementAuthMeDto? writableMe = await writableAdminClient.GetFromJsonAsync<ManagementAuthMeDto>("/api/v1/auth/me", JsonOptions, ct);
        Assert.IsNotNull(writableMe);
        Assert.IsTrue(writableMe.Capabilities.CanReplayDlq);
        Assert.IsFalse(writableMe.Capabilities.CanCleanupDialogs);
    }

    [TestMethod]
    public async Task OidcCookieLogoutOpenRedirectAndCsrf_EnforcesStrictSecurityControls()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using EphemeralOidcServer oidc = await EphemeralOidcServer.StartAsync(ct);

        await using ManagementE2EServerHost server = await ManagementE2EServerHost.StartAsync(
            configureManagement: mgmt =>
            {
                mgmt.ReadOnlyMode = false;
                mgmt.AllowAdministrativeDialogCleanup = true;
                mgmt.EnablePayloadInspection = true;
            },
            configureSecurity: security => ConfigureManagementAuthMode(security, ManagementAuthMode.OpenIdConnect, oidc, trustLoopbackProxy: true),
            ct: ct);

        // Unauthenticated API call returns 401 JSON ProblemDetails (never 302 redirect).
        using (var anonHandler = new HttpClientHandler { AllowAutoRedirect = false })
        using (var anonClient = new HttpClient(anonHandler) { BaseAddress = server.HttpAddress })
        {
            using HttpResponseMessage apiResp = await anonClient.GetAsync("/api/v1/diagnostics/overview", ct);
            Assert.AreEqual(HttpStatusCode.Unauthorized, apiResp.StatusCode);
            Assert.AreEqual(ProblemJsonMediaType, apiResp.Content.Headers.ContentType?.MediaType);
            Assert.IsNull(apiResp.Headers.Location);
        }

        // Open-redirect returnUrl falls back safely to "/" and Set-Cookie enforces HttpOnly + SameSite=Strict.
        (string authCookieHeader, string redirectLocation, string setCookieHeader) =
            await PerformOidcPkceSignInAsync(server.HttpAddress, oidc, "admin-oidc", RoleNamesAdmin, "https://evil.example/phish", ct);

        Assert.AreEqual("/", redirectLocation);
        StringAssert.Contains(setCookieHeader, "httponly", StringComparison.OrdinalIgnoreCase);
        StringAssert.Contains(setCookieHeader, "samesite=strict", StringComparison.OrdinalIgnoreCase);
        Assert.IsTrue(oidc.LastTokenExchangeUsedPkceS256, "Expected OIDC Authorization Code flow to enforce PKCE S256.");

        using var cookieClient = new HttpClient { BaseAddress = server.HttpAddress };
        cookieClient.DefaultRequestHeaders.TryAddWithoutValidation("Cookie", authCookieHeader);

        // Cookie-authenticated GET works without CSRF header.
        using HttpResponseMessage getResp = await cookieClient.GetAsync("/api/v1/diagnostics/overview", ct);
        Assert.AreEqual(HttpStatusCode.OK, getResp.StatusCode);

        // Missing X-Requested-With on POST/DELETE returns 403 Forbidden.
        using (var missingHeaderReq = new HttpRequestMessage(HttpMethod.Post, "/api/v1/topology/validate"))
        using (HttpResponseMessage resp = await cookieClient.SendAsync(missingHeaderReq, ct))
        {
            Assert.AreEqual(HttpStatusCode.Forbidden, resp.StatusCode);
        }

        using (var missingDeleteReq = new HttpRequestMessage(HttpMethod.Delete, $"/api/v1/scheduled/{MatrixScheduledTokenId}"))
        using (HttpResponseMessage resp = await cookieClient.SendAsync(missingDeleteReq, ct))
        {
            Assert.AreEqual(HttpStatusCode.Forbidden, resp.StatusCode);
        }

        // Cross-site Origin header returns 403 Forbidden even with valid X-Requested-With.
        using (var badOriginReq = new HttpRequestMessage(HttpMethod.Post, "/api/v1/topology/validate"))
        {
            badOriginReq.Headers.TryAddWithoutValidation(ServiceBrokerServiceDefaults.ManagementCsrfHeaderName, ServiceBrokerServiceDefaults.ManagementCsrfHeaderValue);
            badOriginReq.Headers.TryAddWithoutValidation("Origin", "https://evil.example");
            using HttpResponseMessage resp = await cookieClient.SendAsync(badOriginReq, ct);
            Assert.AreEqual(HttpStatusCode.Forbidden, resp.StatusCode);
        }

        // Cross-site Sec-Fetch-Site header returns 403 Forbidden even with valid X-Requested-With.
        using (var badFetchSiteReq = new HttpRequestMessage(HttpMethod.Post, "/api/v1/topology/validate"))
        {
            badFetchSiteReq.Headers.TryAddWithoutValidation(ServiceBrokerServiceDefaults.ManagementCsrfHeaderName, ServiceBrokerServiceDefaults.ManagementCsrfHeaderValue);
            badFetchSiteReq.Headers.TryAddWithoutValidation("Sec-Fetch-Site", "cross-site");
            using HttpResponseMessage resp = await cookieClient.SendAsync(badFetchSiteReq, ct);
            Assert.AreEqual(HttpStatusCode.Forbidden, resp.StatusCode);
        }

        // Valid CSRF headers succeed on mutating POST.
        using (var validMutateReq = new HttpRequestMessage(HttpMethod.Post, "/api/v1/topology/validate"))
        {
            validMutateReq.Headers.TryAddWithoutValidation(ServiceBrokerServiceDefaults.ManagementCsrfHeaderName, ServiceBrokerServiceDefaults.ManagementCsrfHeaderValue);
            validMutateReq.Headers.TryAddWithoutValidation("Origin", server.HttpAddress.GetLeftPart(UriPartial.Authority));
            validMutateReq.Headers.TryAddWithoutValidation("Sec-Fetch-Site", "same-origin");
            using HttpResponseMessage resp = await cookieClient.SendAsync(validMutateReq, ct);
            Assert.AreEqual(HttpStatusCode.OK, resp.StatusCode);
        }

        // Logout without CSRF header is rejected (403).
        using (var badLogoutReq = new HttpRequestMessage(HttpMethod.Post, "/api/v1/auth/logout"))
        using (HttpResponseMessage resp = await cookieClient.SendAsync(badLogoutReq, ct))
        {
            Assert.AreEqual(HttpStatusCode.Forbidden, resp.StatusCode);
        }

        // Logout with CSRF header succeeds (200) and emits cookie expiration.
        using (var logoutReq = new HttpRequestMessage(HttpMethod.Post, "/api/v1/auth/logout"))
        {
            logoutReq.Headers.TryAddWithoutValidation(ServiceBrokerServiceDefaults.ManagementCsrfHeaderName, ServiceBrokerServiceDefaults.ManagementCsrfHeaderValue);
            using HttpResponseMessage logoutResp = await cookieClient.SendAsync(logoutReq, ct);
            Assert.AreEqual(HttpStatusCode.OK, logoutResp.StatusCode);
            Assert.IsTrue(logoutResp.Headers.TryGetValues("Set-Cookie", out IEnumerable<string>? logoutCookies));
            string joinedLogoutCookies = string.Join("; ", logoutCookies);
            StringAssert.Contains(joinedLogoutCookies, OidcCookieName, StringComparison.Ordinal);
            Assert.IsTrue(
                joinedLogoutCookies.Contains("expires=Thu, 01 Jan 1970", StringComparison.OrdinalIgnoreCase)
                || joinedLogoutCookies.Contains("max-age=0", StringComparison.OrdinalIgnoreCase),
                $"Expected logout Set-Cookie to expire session cookie, got: {joinedLogoutCookies}");
        }
    }

    [TestMethod]
    public async Task ForwardedHeadersAntiSpoofing_RejectsUntrustedPeersDuplicateHeadersAndControlCharacters()
    {
        CancellationToken ct = TestContext.CancellationToken;

        // Untrusted peer IP (TrustedProxies excludes loopback 127.0.0.1 / ::1).
        await using ManagementE2EServerHost untrustedProxyServer = await ManagementE2EServerHost.StartAsync(
            configureManagement: static _ => { },
            configureSecurity: security =>
            {
                security.Management.Mode = ManagementAuthMode.ForwardedHeaders;
                security.Management.ForwardedHeaders = new ForwardedHeadersSecurityOptions
                {
                    UserHeaderName = ForwardedUserHeader,
                    RolesHeaderName = ForwardedRolesHeader,
                    TrustedProxies = ["198.51.100.10"],
                    RequireHttpsForwardedProto = false,
                };
            },
            ct: ct);

        using (var spoofClient = new HttpClient { BaseAddress = untrustedProxyServer.HttpAddress })
        using (var spoofReq = new HttpRequestMessage(HttpMethod.Get, "/api/v1/diagnostics/overview"))
        {
            spoofReq.Headers.TryAddWithoutValidation(ForwardedUserHeader, "admin");
            spoofReq.Headers.TryAddWithoutValidation(ForwardedRolesHeader, "admin");
            spoofReq.Headers.TryAddWithoutValidation("X-Forwarded-Proto", "https");
            using HttpResponseMessage resp = await spoofClient.SendAsync(spoofReq, ct);
            Assert.AreEqual(HttpStatusCode.Unauthorized, resp.StatusCode);
        }

        // Trusted loopback proxy: valid single header succeeds and enforces RBAC; duplicate header fails 401.
        await using ManagementE2EServerHost trustedProxyServer = await ManagementE2EServerHost.StartAsync(
            configureManagement: static mgmt => mgmt.AllowAdministrativeDialogCleanup = true,
            configureSecurity: security =>
            {
                security.Management.Mode = ManagementAuthMode.ForwardedHeaders;
                security.Management.ForwardedHeaders = new ForwardedHeadersSecurityOptions
                {
                    UserHeaderName = ForwardedUserHeader,
                    RolesHeaderName = ForwardedRolesHeader,
                    TrustedProxies = ["127.0.0.1", "::1"],
                    RequireHttpsForwardedProto = false,
                };
            },
            ct: ct);

        using (var proxyClient = new HttpClient { BaseAddress = trustedProxyServer.HttpAddress })
        {
            using (var viewerReq = new HttpRequestMessage(HttpMethod.Get, "/api/v1/diagnostics/overview"))
            {
                viewerReq.Headers.TryAddWithoutValidation(ForwardedUserHeader, "alice");
                viewerReq.Headers.TryAddWithoutValidation(ForwardedRolesHeader, "viewer");
                using HttpResponseMessage resp = await proxyClient.SendAsync(viewerReq, ct);
                Assert.AreEqual(HttpStatusCode.OK, resp.StatusCode);
            }

            using (var viewerAdminReq = new HttpRequestMessage(HttpMethod.Post, "/api/v1/admin/cleanup-dialogs"))
            {
                viewerAdminReq.Headers.TryAddWithoutValidation(ForwardedUserHeader, "alice");
                viewerAdminReq.Headers.TryAddWithoutValidation(ForwardedRolesHeader, "viewer");
                viewerAdminReq.Content = JsonContent.Create(new CleanupDialogsRequest(ConfirmForce: true, OlderThanMinutes: 60));
                using HttpResponseMessage resp = await proxyClient.SendAsync(viewerAdminReq, ct);
                Assert.AreEqual(HttpStatusCode.Forbidden, resp.StatusCode);
            }

            // Duplicate X-Forwarded-User header lines over raw HTTP/1.1 wire -> 401 Unauthorized.
            // (HttpClient coalesces repeated header names into a single comma-separated header.)
            HttpStatusCode dupStatus = await SendRawHttp1DuplicateUserHeaderAsync(trustedProxyServer.HttpAddress, ct);
            Assert.AreEqual(HttpStatusCode.Unauthorized, dupStatus);
        }

        // Control characters (\r, \n, \0) are rejected with AuthenticateResult.Fail (401 semantics).
        // HTTP/1.1 parsers reject raw CR/LF/NUL on the wire before middleware runs, so invoke the registered handler directly.
        foreach (string badUser in new[] { "alice\radmin", "alice\nadmin", "alice\0admin" })
        {
            AuthenticateResult ctrlResult = await InvokeForwardedHandlerDirectlyAsync(
                trustedProxyServer.Services,
                IPAddress.Loopback,
                badUser,
                "admin");
            Assert.IsFalse(ctrlResult.Succeeded, $"Expected control character user header to fail authentication.");
        }
    }

    [TestMethod]
    [DataRow("https, http", HttpStatusCode.Unauthorized)]
    [DataRow("http, https", HttpStatusCode.OK)]
    [DataRow("https", HttpStatusCode.OK)]
    [DataRow(null, HttpStatusCode.Unauthorized)]
    public async Task ForwardedHeadersHttpsProto_UsesResolvedRequestSchemeAndBlocksSpoofedLeftEntry(
        string? forwardedProto,
        HttpStatusCode expectedStatus)
    {
        CancellationToken ct = TestContext.CancellationToken;

        await using ManagementE2EServerHost server = await ManagementE2EServerHost.StartAsync(
            configureManagement: static _ => { },
            configureSecurity: security =>
            {
                security.Management.Mode = ManagementAuthMode.ForwardedHeaders;
                security.Management.ForwardedHeaders = new ForwardedHeadersSecurityOptions
                {
                    UserHeaderName = ForwardedUserHeader,
                    RolesHeaderName = ForwardedRolesHeader,
                    TrustedProxies = ["127.0.0.1", "::1"],
                    TrustForwardLimit = 1,
                    RequireHttpsForwardedProto = true,
                };
            },
            ct: ct);

        using var client = new HttpClient { BaseAddress = server.HttpAddress };
        using var req = new HttpRequestMessage(HttpMethod.Get, "/api/v1/diagnostics/overview");
        req.Headers.TryAddWithoutValidation(ForwardedUserHeader, "alice");
        req.Headers.TryAddWithoutValidation(ForwardedRolesHeader, "viewer");
        if (forwardedProto is not null)
        {
            req.Headers.TryAddWithoutValidation("X-Forwarded-Proto", forwardedProto);
        }

        using HttpResponseMessage resp = await client.SendAsync(req, ct);
        Assert.AreEqual(expectedStatus, resp.StatusCode);
    }

    [TestMethod]
    public async Task DualPortIsolation_SimultaneousGrpcMutualTlsAndManagementApiKey_IsolatesControlAndDataPlanes()
    {
        CancellationToken ct = TestContext.CancellationToken;
        using var certs = EphemeralCertificateBundle.Create();
        var serializer = new SystemTextJsonMessageSerializer();

        await using ManagementE2EServerHost server = await ManagementE2EServerHost.StartAsync(
            configureManagement: static _ => { },
            configureSecurity: security =>
            {
                security.Grpc.Mode = GrpcAuthMode.MutualTls;
                security.Grpc.RequireTls = true;
                security.Grpc.Tls = new GrpcTlsOptions { CertificatePath = certs.ServerPfxPath };
                security.Grpc.MutualTls = new MutualTlsSecurityOptions
                {
                    TrustedCaCertificatePaths = [certs.CaPemPath],
                    AllowSelfSignedCertificates = false,
                    CheckCertificateRevocation = false,
                    ClientCertificateMappings =
                    [
                        new ClientCertificatePrincipalMapping
                        {
                            Principal = MtlsPrincipal,
                            SanDnsName = "orders-worker.internal",
                            SubjectCommonName = "orders-worker",
                            Enabled = true,
                        },
                    ],
                };
                security.Grpc.Policies =
                [
                    new EndpointAclRule { Principal = MtlsPrincipal, AllowSend = [OrdersEndpoint] },
                ];

                ConfigureApiKeyOnly(security);
            },
            enableGrpcTlsListener: true,
            enforcePortIsolation: true,
            ct: ct);

        // gRPC port authenticates MutualTls RPC.
        await using GrpcBrokerTransport grpcClient = CreateGrpcTransport(
            server.GrpcAddress!,
            certs.CaCertificate,
            opts => opts.UseClientCertificate(certs.ValidClientCertificate));
        await grpcClient.SendAsync(CreateOutgoing(serializer, OrdersEndpoint, [OrdersEventUrn]), ct);

        // Unauthenticated gRPC call without client cert fails TLS handshake.
        await using GrpcBrokerTransport unauthGrpcClient = CreateGrpcTransport(
            server.GrpcAddress!,
            certs.CaCertificate,
            static _ => { });
        Exception grpcFailure = await Assert.ThrowsAsync<Exception>(
            () => unauthGrpcClient.SendAsync(CreateOutgoing(serializer, OrdersEndpoint, [OrdersEventUrn]), ct));
        Assert.IsInstanceOfType<ServiceBrokerException>(grpcFailure);

        // HTTP port authenticates Management ApiKey and keeps /health/live anonymous.
        using HttpClient httpAnon = new() { BaseAddress = server.HttpAddress };
        using (HttpResponseMessage liveResp = await httpAnon.GetAsync("/health/live", ct))
        {
            Assert.AreEqual(HttpStatusCode.OK, liveResp.StatusCode);
        }

        using (HttpResponseMessage unauthMgmt = await httpAnon.GetAsync("/api/v1/diagnostics/overview", ct))
        {
            Assert.AreEqual(HttpStatusCode.Unauthorized, unauthMgmt.StatusCode);
        }

        using HttpClient httpViewer = CreateApiKeyClient(server.HttpAddress, MgmtKeyViewer);
        using (HttpResponseMessage okMgmt = await httpViewer.GetAsync("/api/v1/diagnostics/overview", ct))
        {
            Assert.AreEqual(HttpStatusCode.OK, okMgmt.StatusCode);
        }

        // HTTP port returns 404 for gRPC service route.
        using (HttpResponseMessage grpcOnHttp = await httpAnon.PostAsync("/servicebroker.v1.BrokerService/Send", content: null, ct))
        {
            Assert.AreEqual(HttpStatusCode.NotFound, grpcOnHttp.StatusCode);
        }

        // gRPC port returns 404 for Management API routes.
        using HttpClient grpcHttp2Client = CreateHttpsHttp2Client(server.GrpcAddress!, certs.CaCertificate, certs.ValidClientCertificate);
        using (HttpResponseMessage mgmtOnGrpc = await grpcHttp2Client.GetAsync("/api/v1/diagnostics/overview", ct))
        {
            Assert.AreEqual(HttpStatusCode.NotFound, mgmtOnGrpc.StatusCode);
        }

        using (HttpResponseMessage authMeOnGrpc = await grpcHttp2Client.GetAsync("/api/v1/auth/me", ct))
        {
            Assert.AreEqual(HttpStatusCode.NotFound, authMeOnGrpc.StatusCode);
        }
    }

    [TestMethod]
    public async Task DualPortIsolation_SimultaneousGrpcApiKeyAndManagementJwtBearer_IsolatesControlAndDataPlanes()
    {
        CancellationToken ct = TestContext.CancellationToken;
        using var certs = EphemeralCertificateBundle.Create();
        await using EphemeralOidcServer oidc = await EphemeralOidcServer.StartAsync(ct);
        var serializer = new SystemTextJsonMessageSerializer();

        await using ManagementE2EServerHost server = await ManagementE2EServerHost.StartAsync(
            configureManagement: static _ => { },
            configureSecurity: security =>
            {
                security.Grpc.Mode = GrpcAuthMode.ApiKey;
                security.Grpc.RequireTls = true;
                security.Grpc.Tls = new GrpcTlsOptions { CertificatePath = certs.ServerPfxPath };
                security.Grpc.ApiKeys =
                [
                    new ApiKeyCredentialOptions
                    {
                        Principal = "svc-grpc",
                        KeySha256 = ComputeSha256Hex(GrpcValidApiKey),
                        Enabled = true,
                    },
                ];
                security.Grpc.Policies =
                [
                    new EndpointAclRule { Principal = "svc-grpc", AllowSend = [OrdersEndpoint] },
                ];

                ConfigureManagementAuthMode(security, ManagementAuthMode.JwtBearer, oidc, trustLoopbackProxy: true);
            },
            enableGrpcTlsListener: true,
            enforcePortIsolation: true,
            ct: ct);

        await using GrpcBrokerTransport grpcClient = CreateGrpcTransport(
            server.GrpcAddress!,
            certs.CaCertificate,
            opts => opts.UseApiKey(GrpcValidApiKey));
        await grpcClient.SendAsync(CreateOutgoing(serializer, OrdersEndpoint, [OrdersEventUrn]), ct);

        // Management API key header is not accepted on gRPC plane and gRPC API key is not accepted on Management plane.
        await using GrpcBrokerTransport wrongPlaneGrpc = CreateGrpcTransport(
            server.GrpcAddress!,
            certs.CaCertificate,
            opts => opts.UseApiKey(MgmtKeyAdmin));
        await Assert.ThrowsExactlyAsync<BrokerAuthenticationException>(
            () => wrongPlaneGrpc.SendAsync(CreateOutgoing(serializer, OrdersEndpoint, [OrdersEventUrn]), ct));

        DateTimeOffset now = DateTimeOffset.UtcNow;
        string viewerJwt = oidc.IssueJwt("jwt-viewer", oidc.Issuer, JwtAudience, now.AddMinutes(-1), now.AddMinutes(10), RoleNamesViewer);

        using var httpClient = new HttpClient { BaseAddress = server.HttpAddress };
        using (HttpResponseMessage liveResp = await httpClient.GetAsync("/health/live", ct))
        {
            Assert.AreEqual(HttpStatusCode.OK, liveResp.StatusCode);
        }

        using (HttpResponseMessage unauthResp = await httpClient.GetAsync("/api/v1/diagnostics/overview", ct))
        {
            Assert.AreEqual(HttpStatusCode.Unauthorized, unauthResp.StatusCode);
        }

        using (var authReq = new HttpRequestMessage(HttpMethod.Get, "/api/v1/diagnostics/overview"))
        {
            authReq.Headers.Authorization = new AuthenticationHeaderValue("Bearer", viewerJwt);
            using HttpResponseMessage okResp = await httpClient.SendAsync(authReq, ct);
            Assert.AreEqual(HttpStatusCode.OK, okResp.StatusCode);
        }

        using (HttpResponseMessage grpcOnHttp = await httpClient.PostAsync("/servicebroker.v1.BrokerService/Send", content: null, ct))
        {
            Assert.AreEqual(HttpStatusCode.NotFound, grpcOnHttp.StatusCode);
        }

        using HttpClient grpcHttp2Client = CreateHttpsHttp2Client(server.GrpcAddress!, certs.CaCertificate, clientCert: null);
        using (HttpResponseMessage mgmtOnGrpc = await grpcHttp2Client.GetAsync("/api/v1/auth/me", ct))
        {
            Assert.AreEqual(HttpStatusCode.NotFound, mgmtOnGrpc.StatusCode);
        }
    }

    [TestMethod]
    public async Task UnconfiguredHost_OpenApiRequiresViewerApiKey_WhileHealthProbesRemainAnonymous()
    {
        CancellationToken ct = TestContext.CancellationToken;
        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Error);
        builder.WebHost.ConfigureKestrel(static kestrel =>
        {
            kestrel.Listen(IPAddress.Loopback, 0, static listen => listen.Protocols = HttpProtocols.Http1);
        });

        builder.Services.AddOpenApi();
        IHealthChecksBuilder healthChecks = builder.Services.AddHealthChecks();
        builder.Services.AddGrpc();
        builder.Services.AddSingleton<IValidateOptions<ManagementOptions>, ManagementOptionsValidator>();
        builder.Services.AddOptions<ManagementOptions>()
            .Configure(static opts => opts.EnableOpenApi = true)
            .ValidateOnStart();
        builder.Services.AddSingleton<IValidateOptions<BrokerSecurityOptions>, BrokerSecurityOptionsValidator>();
        builder.Services.AddOptions<BrokerSecurityOptions>()
            .Configure(ConfigureApiKeyOnly)
            .ValidateOnStart();
        builder.Services.AddServiceBrokerManagementSecurity(ManagementAuthMode.ApiKey);
        healthChecks.AddCheck(
            "servicebroker-configuration",
            static () => HealthCheckResult.Unhealthy("ConnectionStrings:ServiceBroker is not configured."),
            tags: [ServiceBrokerHealthCheckExtensions.ReadyTag]);

        await using WebApplication app = builder.Build();
        app.UseServiceBrokerManagementSecurity();
        app.MapOpenApi().RequireAuthorization(ManagementAuthorizationPolicies.Viewer);
        app.MapServiceBrokerHealthChecks();

        await app.StartAsync(ct);
        try
        {
            IServer server = app.Services.GetRequiredService<IServer>();
            Uri baseAddress = new(server.Features.Get<IServerAddressesFeature>()!.Addresses.Single());

            using var anonClient = new HttpClient { BaseAddress = baseAddress };
            using (HttpResponseMessage liveResp = await anonClient.GetAsync("/health/live", ct))
            {
                Assert.AreEqual(HttpStatusCode.OK, liveResp.StatusCode);
            }

            using (HttpResponseMessage readyResp = await anonClient.GetAsync("/health/ready", ct))
            {
                Assert.AreEqual(HttpStatusCode.ServiceUnavailable, readyResp.StatusCode);
            }

            using (HttpResponseMessage unauthOpenApi = await anonClient.GetAsync("/openapi/v1.json", ct))
            {
                Assert.AreEqual(HttpStatusCode.Unauthorized, unauthOpenApi.StatusCode);
                Assert.AreEqual(ProblemJsonMediaType, unauthOpenApi.Content.Headers.ContentType?.MediaType);
            }

            using HttpClient viewerClient = CreateApiKeyClient(baseAddress, MgmtKeyViewer);
            using (HttpResponseMessage okOpenApi = await viewerClient.GetAsync("/openapi/v1.json", ct))
            {
                Assert.AreEqual(HttpStatusCode.OK, okOpenApi.StatusCode);
            }
        }
        finally
        {
            await app.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task WebUiRoot_ReturnsNoStoreAndStrictScriptHashCspWithoutUnsafeInline()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using ManagementE2EServerHost server = await ManagementE2EServerHost.StartAsync(
            configureManagement: static mgmt => mgmt.EnableWebUi = true,
            configureSecurity: ConfigureApiKeyOnly,
            ct: ct);

        using var client = new HttpClient { BaseAddress = server.HttpAddress };
        using HttpResponseMessage response = await client.GetAsync("/", ct);
        Assert.AreEqual(HttpStatusCode.OK, response.StatusCode);
        Assert.AreEqual("no-store", response.Headers.CacheControl?.ToString());

        Assert.IsTrue(response.Headers.TryGetValues("Content-Security-Policy", out IEnumerable<string>? cspValues));
        string csp = cspValues.Single();
        Match scriptSrcMatch = ScriptSrcDirectiveRegex().Match(csp);
        Assert.IsTrue(scriptSrcMatch.Success, $"CSP is missing script-src directive: {csp}");

        string scriptSrc = scriptSrcMatch.Groups[1].Value;
        Assert.IsTrue(scriptSrc.Contains("'self'", StringComparison.Ordinal), $"script-src must include 'self': {scriptSrc}");
        Assert.IsTrue(ScriptSha256HashRegex().IsMatch(scriptSrc), $"script-src must include a SHA-256 hash: {scriptSrc}");
        Assert.IsFalse(scriptSrc.Contains("'unsafe-inline'", StringComparison.OrdinalIgnoreCase), $"script-src must NOT include 'unsafe-inline': {scriptSrc}");
    }

    private static async Task AssertAllRoutesForAnonymousModeAsync(HttpClient client, CancellationToken ct)
    {
        await AssertStatusAsync(client, HttpMethod.Get, "/health/live", null, HttpStatusCode.OK, ct);
        await AssertStatusAsync(client, HttpMethod.Get, "/health/ready", null, HttpStatusCode.OK, ct);

        using (HttpResponseMessage meResp = await client.GetAsync("/api/v1/auth/me", ct))
        {
            Assert.AreEqual(HttpStatusCode.OK, meResp.StatusCode);
            Assert.AreEqual("no-store", meResp.Headers.CacheControl?.ToString());
            ManagementAuthMeDto? me = await meResp.Content.ReadFromJsonAsync<ManagementAuthMeDto>(JsonOptions, ct);
            Assert.IsNotNull(me);
            Assert.IsFalse(me.IsAuthenticated);
            Assert.AreEqual(nameof(ManagementAuthMode.Anonymous), me.AuthMode);
            Assert.IsNull(me.Principal);
            Assert.IsNull(me.LoginUrl);
            Assert.IsNull(me.LogoutUrl);
            Assert.AreEqual(
                new ManagementCapabilitiesDto(true, true, true, true, true, true, true, true, true, true),
                me.Capabilities);
        }

        await AssertStatusAsync(client, HttpMethod.Get, "/api/v1/diagnostics/overview", null, HttpStatusCode.OK, ct);
        await AssertStatusAsync(client, HttpMethod.Get, "/api/v1/subscriptions", null, HttpStatusCode.OK, ct);
        await AssertStatusAsync(client, HttpMethod.Get, "/api/v1/topology/script", null, HttpStatusCode.OK, ct);
        await AssertStatusAsync(client, HttpMethod.Get, "/openapi/v1.json", null, HttpStatusCode.OK, ct);
        await AssertPayloadEndpointAsync(client, "/api/v1/endpoints/orders/dlq", expectUnredacted: true, isDlq: true, ct);
        await AssertPayloadEndpointAsync(client, "/api/v1/scheduled", expectUnredacted: true, isDlq: false, ct);
        await AssertStatusAsync(client, HttpMethod.Post, "/api/v1/topology/validate", null, HttpStatusCode.OK, ct);
        await AssertStatusAsync(client, HttpMethod.Post, "/api/v1/endpoints/orders/dlq/replay", new DeadLetterReplayRequest(5), HttpStatusCode.OK, ct);
        await AssertStatusAsync(client, HttpMethod.Delete, "/api/v1/endpoints/orders/dlq", new DeadLetterPurgeRequest(Confirm: true, MaxCount: 5), HttpStatusCode.OK, ct);
        await AssertStatusAsync(client, HttpMethod.Delete, $"/api/v1/scheduled/{MatrixScheduledTokenId}", null, HttpStatusCode.OK, ct);
        await AssertStatusAsync(client, HttpMethod.Delete, "/api/v1/subscriptions", new DeleteSubscriptionRequest(OrdersEventUrn, OrdersServiceUri), HttpStatusCode.OK, ct);
        await AssertStatusAsync(client, HttpMethod.Post, "/api/v1/admin/cleanup-dialogs", new CleanupDialogsRequest(ConfirmForce: true, OlderThanMinutes: 60, MaxDialogs: 10), HttpStatusCode.OK, ct);
    }

    private static async Task AssertAllRoutesForRoleAsync(
        HttpClient client,
        ManagementAuthMode mode,
        MatrixRole role,
        ManagementE2EServerHost server,
        EphemeralOidcServer? oidc,
        CancellationToken ct)
    {
        server.SeedMutableState();

        bool canView = role is MatrixRole.Viewer or MatrixRole.ViewerPayloadReader or MatrixRole.Operator or MatrixRole.Admin;
        bool canOperate = role is MatrixRole.Operator or MatrixRole.Admin;
        bool canAdmin = role is MatrixRole.Admin;
        bool canInspectPayloads = role is MatrixRole.ViewerPayloadReader or MatrixRole.Admin;

        HttpStatusCode expectedViewer = role == MatrixRole.Unauthenticated ? HttpStatusCode.Unauthorized : canView ? HttpStatusCode.OK : HttpStatusCode.Forbidden;
        HttpStatusCode expectedOperator = role == MatrixRole.Unauthenticated ? HttpStatusCode.Unauthorized : canOperate ? HttpStatusCode.OK : HttpStatusCode.Forbidden;
        HttpStatusCode expectedAdmin = role == MatrixRole.Unauthenticated ? HttpStatusCode.Unauthorized : canAdmin ? HttpStatusCode.OK : HttpStatusCode.Forbidden;

        // Health probes stay always anonymous.
        await AssertStatusAsync(client, HttpMethod.Get, "/health/live", null, HttpStatusCode.OK, ct);
        await AssertStatusAsync(client, HttpMethod.Get, "/health/ready", null, HttpStatusCode.OK, ct);

        // GET /api/v1/auth/me contract check.
        using (HttpResponseMessage meResp = await client.GetAsync("/api/v1/auth/me", ct))
        {
            Assert.AreEqual(HttpStatusCode.OK, meResp.StatusCode);
            Assert.AreEqual("no-store", meResp.Headers.CacheControl?.ToString());
            string rawJson = await meResp.Content.ReadAsStringAsync(ct);
            AssertNoSecretsLeaked(rawJson, oidc);

            ManagementAuthMeDto? me = JsonSerializer.Deserialize<ManagementAuthMeDto>(rawJson, JsonOptions);
            Assert.IsNotNull(me);
            Assert.AreEqual(role != MatrixRole.Unauthenticated, me.IsAuthenticated);
            Assert.AreEqual(mode.ToString(), me.AuthMode);
            Assert.AreEqual(mode == ManagementAuthMode.OpenIdConnect ? "/api/v1/auth/login" : null, me.LoginUrl);
            Assert.AreEqual(mode == ManagementAuthMode.OpenIdConnect ? "/api/v1/auth/logout" : null, me.LogoutUrl);

            var expectedCapabilities = new ManagementCapabilitiesDto(
                CanView: canView,
                CanExportTopologyScript: canView,
                CanValidateTopology: canOperate,
                CanReplayDlq: canOperate,
                CanPurgeDlq: canOperate,
                CanCancelScheduled: canOperate,
                CanDeleteSubscriptions: canOperate,
                CanCleanupDialogs: canAdmin,
                CanInspectPayloads: canInspectPayloads,
                CanManageRecurringSchedules: canOperate);
            Assert.AreEqual(expectedCapabilities, me.Capabilities, $"Capability mismatch for mode={mode}, role={role}");
        }

        // Viewer routes.
        if (expectedViewer == HttpStatusCode.OK)
        {
            PipelineOverviewDto? overview = await client.GetFromJsonAsync<PipelineOverviewDto>("/api/v1/diagnostics/overview", JsonOptions, ct);
            Assert.IsNotNull(overview);
            Assert.AreEqual(canInspectPayloads, overview.PayloadInspectionEnabled);

            await AssertStatusAsync(client, HttpMethod.Get, "/api/v1/subscriptions", null, HttpStatusCode.OK, ct);
            await AssertStatusAsync(client, HttpMethod.Get, "/api/v1/topology/script", null, HttpStatusCode.OK, ct);
            await AssertStatusAsync(client, HttpMethod.Get, "/openapi/v1.json", null, HttpStatusCode.OK, ct);
            await AssertPayloadEndpointAsync(client, "/api/v1/endpoints/orders/dlq", canInspectPayloads, isDlq: true, ct);
            await AssertPayloadEndpointAsync(client, "/api/v1/scheduled", canInspectPayloads, isDlq: false, ct);
        }
        else
        {
            await AssertStatusAsync(client, HttpMethod.Get, "/api/v1/diagnostics/overview", null, expectedViewer, ct, expectProblemJson: true);
            await AssertStatusAsync(client, HttpMethod.Get, "/api/v1/subscriptions", null, expectedViewer, ct, expectProblemJson: true);
            await AssertStatusAsync(client, HttpMethod.Get, "/api/v1/topology/script", null, expectedViewer, ct, expectProblemJson: true);
            await AssertStatusAsync(client, HttpMethod.Get, "/openapi/v1.json", null, expectedViewer, ct, expectProblemJson: true);
            await AssertStatusAsync(client, HttpMethod.Get, "/api/v1/endpoints/orders/dlq", null, expectedViewer, ct, expectProblemJson: true);
            await AssertStatusAsync(client, HttpMethod.Get, "/api/v1/scheduled", null, expectedViewer, ct, expectProblemJson: true);
        }

        // Operator routes.
        bool includeCsrf = mode == ManagementAuthMode.OpenIdConnect && role != MatrixRole.Unauthenticated;
        await AssertStatusAsync(client, HttpMethod.Post, "/api/v1/topology/validate", null, expectedOperator, ct, includeCsrf, expectProblemJson: expectedOperator != HttpStatusCode.OK);
        await AssertStatusAsync(client, HttpMethod.Post, "/api/v1/endpoints/orders/dlq/replay", new DeadLetterReplayRequest(5), expectedOperator, ct, includeCsrf, expectProblemJson: expectedOperator != HttpStatusCode.OK);
        await AssertStatusAsync(client, HttpMethod.Delete, "/api/v1/endpoints/orders/dlq", new DeadLetterPurgeRequest(Confirm: true, MaxCount: 5), expectedOperator, ct, includeCsrf, expectProblemJson: expectedOperator != HttpStatusCode.OK);
        await AssertStatusAsync(client, HttpMethod.Delete, $"/api/v1/scheduled/{MatrixScheduledTokenId}", null, expectedOperator, ct, includeCsrf, expectProblemJson: expectedOperator != HttpStatusCode.OK);
        await AssertStatusAsync(client, HttpMethod.Delete, "/api/v1/subscriptions", new DeleteSubscriptionRequest(OrdersEventUrn, OrdersServiceUri), expectedOperator, ct, includeCsrf, expectProblemJson: expectedOperator != HttpStatusCode.OK);

        // Admin route.
        await AssertStatusAsync(client, HttpMethod.Post, "/api/v1/admin/cleanup-dialogs", new CleanupDialogsRequest(ConfirmForce: true, OlderThanMinutes: 60, MaxDialogs: 10), expectedAdmin, ct, includeCsrf, expectProblemJson: expectedAdmin != HttpStatusCode.OK);
    }

    private static async Task AssertPayloadEndpointAsync(
        HttpClient client,
        string path,
        bool expectUnredacted,
        bool isDlq,
        CancellationToken ct)
    {
        if (isDlq)
        {
            DeadLetterPeekResponse? dlq = await client.GetFromJsonAsync<DeadLetterPeekResponse>(path, JsonOptions, ct);
            Assert.IsNotNull(dlq);
            Assert.AreEqual(expectUnredacted, dlq.PayloadInspectionEnabled);
            Assert.IsNotEmpty(dlq.Messages);
            Assert.AreEqual(!expectUnredacted, dlq.Messages[0].PayloadRedacted);
            if (expectUnredacted)
            {
                Assert.IsNotNull(dlq.Messages[0].Payload);
                StringAssert.Contains(dlq.Messages[0].Payload!.Value.GetRawText(), SecretPayloadMarker, StringComparison.Ordinal);
            }
            else
            {
                Assert.IsNull(dlq.Messages[0].Payload);
            }
        }
        else
        {
            ScheduledMessagesResponse? scheduled = await client.GetFromJsonAsync<ScheduledMessagesResponse>(path, JsonOptions, ct);
            Assert.IsNotNull(scheduled);
            Assert.AreEqual(expectUnredacted, scheduled.PayloadInspectionEnabled);
            Assert.IsNotEmpty(scheduled.Messages);
            Assert.AreEqual(!expectUnredacted, scheduled.Messages[0].PayloadRedacted);
            if (expectUnredacted)
            {
                Assert.IsNotNull(scheduled.Messages[0].Payload);
                StringAssert.Contains(scheduled.Messages[0].Payload!.Value.GetRawText(), SecretPayloadMarker, StringComparison.Ordinal);
            }
            else
            {
                Assert.IsNull(scheduled.Messages[0].Payload);
            }
        }
    }

    private static async Task AssertStatusAsync(
        HttpClient client,
        HttpMethod method,
        string path,
        object? body,
        HttpStatusCode expectedStatus,
        CancellationToken ct,
        bool includeCsrfHeader = false,
        bool expectProblemJson = false)
    {
        using var request = new HttpRequestMessage(method, path);
        if (body is not null)
        {
            request.Content = JsonContent.Create(body);
        }

        if (includeCsrfHeader)
        {
            request.Headers.TryAddWithoutValidation(
                ServiceBrokerServiceDefaults.ManagementCsrfHeaderName,
                ServiceBrokerServiceDefaults.ManagementCsrfHeaderValue);
        }

        using HttpResponseMessage response = await client.SendAsync(request, ct);
        Assert.AreEqual(expectedStatus, response.StatusCode, $"{method} {path} returned unexpected status {response.StatusCode}.");
        if (expectProblemJson)
        {
            Assert.AreEqual(ProblemJsonMediaType, response.Content.Headers.ContentType?.MediaType, $"{method} {path} must return RFC 7807 ProblemDetails JSON.");
        }
    }

    private static void AssertNoSecretsLeaked(string rawJson, EphemeralOidcServer? oidc)
    {
        string[] forbiddenValues =
        [
            MgmtKeyZeroRole,
            MgmtKeyViewer,
            MgmtKeyViewerPayload,
            MgmtKeyOperator,
            MgmtKeyAdmin,
            ComputeSha256Hex(MgmtKeyAdmin),
            ComputeSha256Hex(MgmtKeyViewer),
            OidcClientSecret,
            GrpcValidApiKey,
        ];

        foreach (string secret in forbiddenValues)
        {
            Assert.IsFalse(rawJson.Contains(secret, StringComparison.OrdinalIgnoreCase), $"/api/v1/auth/me leaked secret value.");
        }

        if (oidc?.LastIssuedAccessToken is { Length: > 0 } accessToken)
        {
            Assert.IsFalse(rawJson.Contains(accessToken, StringComparison.Ordinal), "/api/v1/auth/me leaked access token.");
        }
    }

    private static void ConfigureManagementAuthMode(
        BrokerSecurityOptions security,
        ManagementAuthMode mode,
        EphemeralOidcServer? oidc,
        bool trustLoopbackProxy)
    {
        security.Management.Mode = mode;
        switch (mode)
        {
            case ManagementAuthMode.ApiKey:
                ConfigureApiKeyOnly(security);
                break;

            case ManagementAuthMode.JwtBearer:
                ArgumentNullException.ThrowIfNull(oidc);
                security.Management.JwtBearer = new JwtBearerSecurityOptions
                {
                    Authority = oidc.Issuer,
                    Audience = JwtAudience,
                    RequireHttpsMetadata = false,
                    ValidIssuers = [oidc.Issuer],
                    PrincipalClaimTypes = ["preferred_username", "sub"],
                    RoleClaimType = "role",
                    ScopeClaimType = "scope",
                };
                break;

            case ManagementAuthMode.OpenIdConnect:
                ArgumentNullException.ThrowIfNull(oidc);
                security.Management.OpenIdConnect = new OpenIdConnectSecurityOptions
                {
                    Authority = oidc.Issuer,
                    ClientId = OidcClientId,
                    ClientSecret = OidcClientSecret,
                    RequireHttpsMetadata = false,
                    CookieName = OidcCookieName,
                    GetClaimsFromUserInfoEndpoint = true,
                    RoleClaimType = "role",
                };
                break;

            case ManagementAuthMode.ForwardedHeaders:
                security.Management.ForwardedHeaders = new ForwardedHeadersSecurityOptions
                {
                    UserHeaderName = ForwardedUserHeader,
                    RolesHeaderName = ForwardedRolesHeader,
                    TrustedProxies = trustLoopbackProxy ? ["127.0.0.1", "::1"] : ["198.51.100.10"],
                    RequireHttpsForwardedProto = false,
                };
                break;
        }
    }

    private static void ConfigureApiKeyOnly(BrokerSecurityOptions security)
    {
        security.Management.Mode = ManagementAuthMode.ApiKey;
        security.Management.ApiKeys =
        [
            new ApiKeyCredentialOptions { Principal = "user-zero", KeySha256 = ComputeSha256Hex(MgmtKeyZeroRole), Roles = [.. RoleNamesZero], Enabled = true },
            new ApiKeyCredentialOptions { Principal = "user-viewer", KeySha256 = ComputeSha256Hex(MgmtKeyViewer), Roles = [.. RoleNamesViewer], Enabled = true },
            new ApiKeyCredentialOptions { Principal = "user-viewer-payload", KeySha256 = ComputeSha256Hex(MgmtKeyViewerPayload), Roles = [.. RoleNamesViewerPayload], Enabled = true },
            new ApiKeyCredentialOptions { Principal = "user-operator", KeySha256 = ComputeSha256Hex(MgmtKeyOperator), Roles = [.. RoleNamesOperator], Enabled = true },
            new ApiKeyCredentialOptions { Principal = "user-admin", KeySha256 = ComputeSha256Hex(MgmtKeyAdmin), Roles = [.. RoleNamesAdmin], Enabled = true },
        ];
    }

    private static async Task<HttpClient> CreateRoleClientAsync(
        Uri baseAddress,
        ManagementAuthMode mode,
        MatrixRole role,
        EphemeralOidcServer? oidc,
        CancellationToken ct)
    {
        var handler = new HttpClientHandler { AllowAutoRedirect = false };
        var client = new HttpClient(handler) { BaseAddress = baseAddress };

        if (role == MatrixRole.Unauthenticated)
        {
            return client;
        }

        string[] roleNames = role switch
        {
            MatrixRole.ZeroRole => RoleNamesZero,
            MatrixRole.Viewer => RoleNamesViewer,
            MatrixRole.ViewerPayloadReader => RoleNamesViewerPayload,
            MatrixRole.Operator => RoleNamesOperator,
            MatrixRole.Admin => RoleNamesAdmin,
            _ => [],
        };

        switch (mode)
        {
            case ManagementAuthMode.ApiKey:
                string key = role switch
                {
                    MatrixRole.ZeroRole => MgmtKeyZeroRole,
                    MatrixRole.Viewer => MgmtKeyViewer,
                    MatrixRole.ViewerPayloadReader => MgmtKeyViewerPayload,
                    MatrixRole.Operator => MgmtKeyOperator,
                    MatrixRole.Admin => MgmtKeyAdmin,
                    _ => throw new ArgumentOutOfRangeException(nameof(role)),
                };
                client.DefaultRequestHeaders.TryAddWithoutValidation(BrokerSecurityHeaders.ManagementApiKeyHeaderName, key);
                break;

            case ManagementAuthMode.JwtBearer:
                ArgumentNullException.ThrowIfNull(oidc);
                DateTimeOffset now = DateTimeOffset.UtcNow;
                string jwt = oidc.IssueJwt($"jwt-{role}", oidc.Issuer, JwtAudience, now.AddMinutes(-1), now.AddMinutes(10), roleNames);
                client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", jwt);
                break;

            case ManagementAuthMode.OpenIdConnect:
                ArgumentNullException.ThrowIfNull(oidc);
                (string cookieHeader, _, _) = await PerformOidcPkceSignInAsync(baseAddress, oidc, $"oidc-{role}", roleNames, "/", ct);
                client.DefaultRequestHeaders.TryAddWithoutValidation("Cookie", cookieHeader);
                break;

            case ManagementAuthMode.ForwardedHeaders:
                client.DefaultRequestHeaders.TryAddWithoutValidation(ForwardedUserHeader, $"proxy-{role}");
                if (roleNames.Length > 0)
                {
                    client.DefaultRequestHeaders.TryAddWithoutValidation(ForwardedRolesHeader, string.Join(',', roleNames));
                }

                break;
        }

        return client;
    }

    private static HttpClient CreateApiKeyClient(Uri baseAddress, string apiKey)
    {
        var client = new HttpClient { BaseAddress = baseAddress };
        client.DefaultRequestHeaders.TryAddWithoutValidation(BrokerSecurityHeaders.ManagementApiKeyHeaderName, apiKey);
        return client;
    }

    private static async Task<(string AuthCookieHeader, string RedirectLocation, string RawSetCookieHeader)> PerformOidcPkceSignInAsync(
        Uri baseAddress,
        EphemeralOidcServer oidc,
        string username,
        IReadOnlyList<string> roles,
        string returnUrl,
        CancellationToken ct)
    {
        using var handler = new HttpClientHandler { AllowAutoRedirect = false, UseCookies = false };
        using var client = new HttpClient(handler) { BaseAddress = baseAddress };

        string loginPath = $"/api/v1/auth/login?returnUrl={Uri.EscapeDataString(returnUrl)}";
        using HttpResponseMessage loginResp = await client.GetAsync(loginPath, ct);
        Assert.AreEqual(HttpStatusCode.Redirect, loginResp.StatusCode, "GET /api/v1/auth/login must challenge OIDC with 302 redirect.");
        Assert.IsNotNull(loginResp.Headers.Location);

        string tempCookies = ExtractCookiePairs(loginResp);
        Dictionary<string, string> query = ParseQueryString(loginResp.Headers.Location.Query);
        string state = query["state"];
        string nonce = query["nonce"];
        string redirectUri = query["redirect_uri"];
        string codeChallenge = query["code_challenge"];
        string codeChallengeMethod = query["code_challenge_method"];
        Assert.AreEqual("S256", codeChallengeMethod, "OIDC challenge must use PKCE S256.");

        string code = oidc.CreateAuthorizationCode(username, roles, nonce, redirectUri, codeChallenge, codeChallengeMethod);

        Uri callbackUri = new($"{redirectUri}?code={Uri.EscapeDataString(code)}&state={Uri.EscapeDataString(state)}");
        using var callbackReq = new HttpRequestMessage(HttpMethod.Get, callbackUri);
        callbackReq.Headers.TryAddWithoutValidation("Cookie", tempCookies);

        using HttpResponseMessage callbackResp = await client.SendAsync(callbackReq, ct);
        Assert.AreEqual(HttpStatusCode.Redirect, callbackResp.StatusCode, "OIDC callback must redirect after issuing session cookie.");

        string redirectLocation = callbackResp.Headers.Location?.ToString() ?? string.Empty;
        Assert.IsTrue(callbackResp.Headers.TryGetValues("Set-Cookie", out IEnumerable<string>? setCookies));
        string authSetCookie = setCookies.First(static c => c.StartsWith($"{OidcCookieName}=", StringComparison.Ordinal));
        string cookiePair = authSetCookie.Split(';', 2)[0];

        return (cookiePair, redirectLocation, authSetCookie);
    }

    private static string ExtractCookiePairs(HttpResponseMessage response)
    {
        if (!response.Headers.TryGetValues("Set-Cookie", out IEnumerable<string>? setCookies))
        {
            return string.Empty;
        }

        return string.Join("; ", setCookies.Select(static c => c.Split(';', 2)[0]));
    }

    private static Dictionary<string, string> ParseQueryString(string query)
    {
        var result = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (string pair in query.TrimStart('?').Split('&', StringSplitOptions.RemoveEmptyEntries))
        {
            string[] parts = pair.Split('=', 2);
            string key = Uri.UnescapeDataString(parts[0].Replace('+', ' '));
            string value = parts.Length == 2 ? Uri.UnescapeDataString(parts[1].Replace('+', ' ')) : string.Empty;
            result[key] = value;
        }

        return result;
    }

    private static async Task<AuthenticateResult> InvokeForwardedHandlerDirectlyAsync(
        IServiceProvider services,
        IPAddress remoteIp,
        string userHeaderValue,
        string rolesHeaderValue)
    {
        var httpContext = new DefaultHttpContext { RequestServices = services };
        httpContext.Connection.RemoteIpAddress = remoteIp;
        httpContext.Items[ManagementForwardedHeadersAuthenticationHandler.RawRemoteIpItemKey] = remoteIp;
        httpContext.Request.Method = HttpMethods.Get;
        httpContext.Request.Path = "/api/v1/diagnostics/overview";
        httpContext.Request.Scheme = Uri.UriSchemeHttps;
        httpContext.Request.Headers[ForwardedUserHeader] = userHeaderValue;
        httpContext.Request.Headers[ForwardedRolesHeader] = rolesHeaderValue;

        var handler = ActivatorUtilities.CreateInstance<ManagementForwardedHeadersAuthenticationHandler>(
            services,
            UrlEncoder.Default);
        var scheme = new AuthenticationScheme(
            BrokerSecuritySchemes.ManagementForwardedHeaders,
            displayName: null,
            typeof(ManagementForwardedHeadersAuthenticationHandler));
        await handler.InitializeAsync(scheme, httpContext);
        return await handler.AuthenticateAsync();
    }

    private static async Task<HttpStatusCode> SendRawHttp1DuplicateUserHeaderAsync(Uri baseAddress, CancellationToken ct)
    {
        using var tcp = new TcpClient();
        await tcp.ConnectAsync(baseAddress.Host, baseAddress.Port, ct);
        await using NetworkStream stream = tcp.GetStream();

        string request =
            $"GET /api/v1/diagnostics/overview HTTP/1.1\r\n"
            + $"Host: {baseAddress.Authority}\r\n"
            + $"{ForwardedUserHeader}: alice\r\n"
            + $"{ForwardedUserHeader}: admin\r\n"
            + $"{ForwardedRolesHeader}: admin\r\n"
            + "Connection: close\r\n\r\n";

        byte[] requestBytes = Encoding.ASCII.GetBytes(request);
        await stream.WriteAsync(requestBytes, ct);
        await stream.FlushAsync(ct);

        using var reader = new StreamReader(stream, Encoding.ASCII);
        string? statusLine = await reader.ReadLineAsync(ct);
        Assert.IsNotNull(statusLine, "Expected an HTTP/1.1 status line from Kestrel.");

        string[] parts = statusLine.Split(' ', StringSplitOptions.RemoveEmptyEntries);
        Assert.IsGreaterThanOrEqualTo(2, parts.Length, $"Malformed HTTP status line: {statusLine}");
        return (HttpStatusCode)int.Parse(parts[1], System.Globalization.CultureInfo.InvariantCulture);
    }

    private static GrpcBrokerTransport CreateGrpcTransport(
        Uri grpcAddress,
        X509Certificate2 caCert,
        Action<ServiceBrokerClientOptions> configure)
    {
        var options = new ServiceBrokerClientOptions
        {
            ServiceAddress = grpcAddress,
            DefaultRequestTimeout = TimeSpan.FromSeconds(5),
            ConfigureGrpcChannel = channelOptions =>
            {
                channelOptions.HttpHandler = new SocketsHttpHandler
                {
                    EnableMultipleHttp2Connections = true,
                    SslOptions = new SslClientAuthenticationOptions
                    {
                        RemoteCertificateValidationCallback = (_, serverCert, _, _) => ValidateAgainstCa(serverCert, caCert),
                    },
                };
                channelOptions.DisposeHttpClient = true;
            },
        };
        configure(options);
        return new GrpcBrokerTransport(options);
    }

    private static HttpClient CreateHttpsHttp2Client(Uri address, X509Certificate2 caCert, X509Certificate2? clientCert)
    {
        var handler = new SocketsHttpHandler
        {
            SslOptions = new SslClientAuthenticationOptions
            {
                RemoteCertificateValidationCallback = (_, serverCert, _, _) => ValidateAgainstCa(serverCert, caCert),
                ClientCertificates = clientCert is null ? null : new X509CertificateCollection { clientCert },
            },
        };
        return new HttpClient(handler)
        {
            BaseAddress = address,
            DefaultRequestVersion = HttpVersion.Version20,
            DefaultVersionPolicy = HttpVersionPolicy.RequestVersionExact,
        };
    }

    private static bool ValidateAgainstCa(X509Certificate? serverCert, X509Certificate2 caCert)
    {
        if (serverCert is null)
        {
            return false;
        }

        using var cert2 = new X509Certificate2(serverCert);
        using var chain = new X509Chain();
        chain.ChainPolicy.TrustMode = X509ChainTrustMode.CustomRootTrust;
        chain.ChainPolicy.CustomTrustStore.Add(caCert);
        chain.ChainPolicy.RevocationMode = X509RevocationMode.NoCheck;
        return chain.Build(cert2);
    }

    private static string ComputeSha256Hex(string rawKey) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(rawKey)));

    private static OutgoingTransportMessage CreateOutgoing(
        IMessageSerializer serializer,
        string endpointName,
        IReadOnlyList<string> messageTypes) =>
        new(
            endpointName,
            PartitionKey: null,
            messageTypes,
            CreateEnvelopeBytes(serializer, messageTypes, endpointName));

    private static ReadOnlyMemory<byte> CreateEnvelopeBytes(
        IMessageSerializer serializer,
        IReadOnlyList<string> messageTypes,
        string? endpointName = null) =>
        serializer.SerializeEnvelope(new MessageEnvelope
        {
            MessageId = Guid.CreateVersion7(),
            MessageType = messageTypes[0],
            MessageTypes = messageTypes,
            SourceService = "sb://mgmt-e2e-client",
            DestinationService = string.IsNullOrEmpty(endpointName) ? null : $"sb://{endpointName}",
            SentAt = DateTimeOffset.UtcNow,
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                ["x-trace-id"] = "trace-e2e-001",
            },
            Payload = JsonSerializer.SerializeToElement(new { orderId = 42, secret = SecretPayloadMarker }),
        });

    private static int FindFreeLoopbackPort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        return ((IPEndPoint)listener.LocalEndpoint).Port;
    }

    [GeneratedRegex(@"(?:^|;\s*)script-src\s+([^;]+)")]
    private static partial Regex ScriptSrcDirectiveRegex();

    [GeneratedRegex(@"'sha256-[A-Za-z0-9+/=]+'")]
    private static partial Regex ScriptSha256HashRegex();

    private sealed class EphemeralCertificateBundle : IDisposable
    {
        private readonly string _tempDir;

        private EphemeralCertificateBundle(
            string tempDir,
            string caPemPath,
            string serverPfxPath,
            X509Certificate2 caCertificate,
            X509Certificate2 validClientCertificate)
        {
            _tempDir = tempDir;
            CaPemPath = caPemPath;
            ServerPfxPath = serverPfxPath;
            CaCertificate = caCertificate;
            ValidClientCertificate = validClientCertificate;
        }

        public string CaPemPath { get; }
        public string ServerPfxPath { get; }
        public X509Certificate2 CaCertificate { get; }
        public X509Certificate2 ValidClientCertificate { get; }

        public static EphemeralCertificateBundle Create()
        {
            string tempDir = Path.Combine(Path.GetTempPath(), $"sb-mgmt-e2e-{Guid.NewGuid():N}");
            Directory.CreateDirectory(tempDir);

            try
            {
                using X509Certificate2 trustedCa = CreateCertificateAuthority("CN=ServiceBroker-MgmtE2E-CA");
                X509Certificate2 caPublic = X509CertificateLoader.LoadCertificate(trustedCa.RawData);
                using X509Certificate2 serverCert = CreateSignedCertificate(trustedCa, "localhost", "localhost", isServer: true, IPAddress.Loopback);
                X509Certificate2 validClient = CreateSignedCertificate(trustedCa, "orders-worker", "orders-worker.internal", isServer: false);

                string caPemPath = Path.Combine(tempDir, "ca.pem");
                File.WriteAllText(caPemPath, caPublic.ExportCertificatePem(), Encoding.ASCII);

                string serverPfxPath = Path.Combine(tempDir, "server.pfx");
                byte[] pfxBytes = serverCert.Export(X509ContentType.Pkcs12);
                try
                {
                    File.WriteAllBytes(serverPfxPath, pfxBytes);
                }
                finally
                {
                    CryptographicOperations.ZeroMemory(pfxBytes);
                }

                return new EphemeralCertificateBundle(tempDir, caPemPath, serverPfxPath, caPublic, validClient);
            }
            catch
            {
                TryDeleteDirectory(tempDir);
                throw;
            }
        }

        public void Dispose()
        {
            CaCertificate.Dispose();
            ValidClientCertificate.Dispose();
            TryDeleteDirectory(_tempDir);
        }

        private static X509Certificate2 CreateCertificateAuthority(string subjectName)
        {
            using var rsa = RSA.Create(2048);
            var req = new CertificateRequest(subjectName, rsa, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
            req.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, false, 0, true));
            req.CertificateExtensions.Add(new X509KeyUsageExtension(
                X509KeyUsageFlags.KeyCertSign | X509KeyUsageFlags.CrlSign | X509KeyUsageFlags.DigitalSignature,
                true));
            req.CertificateExtensions.Add(new X509SubjectKeyIdentifierExtension(req.PublicKey, false));
            using X509Certificate2 created = req.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(30));
            return ReimportPkcs12(created);
        }

        private static X509Certificate2 CreateSignedCertificate(
            X509Certificate2 issuer,
            string commonName,
            string sanDns,
            bool isServer,
            IPAddress? sanIp = null)
        {
            using var rsa = RSA.Create(2048);
            var req = new CertificateRequest($"CN={commonName}", rsa, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
            req.CertificateExtensions.Add(new X509BasicConstraintsExtension(false, false, 0, true));
            req.CertificateExtensions.Add(new X509KeyUsageExtension(
                X509KeyUsageFlags.DigitalSignature | X509KeyUsageFlags.KeyEncipherment,
                true));
            req.CertificateExtensions.Add(new X509EnhancedKeyUsageExtension(
                new OidCollection { new(isServer ? "1.3.6.1.5.5.7.3.1" : "1.3.6.1.5.5.7.3.2") },
                false));

            var sanBuilder = new SubjectAlternativeNameBuilder();
            sanBuilder.AddDnsName(sanDns);
            if (sanIp is not null)
            {
                sanBuilder.AddIpAddress(sanIp);
            }

            req.CertificateExtensions.Add(sanBuilder.Build());

            byte[] serial = RandomNumberGenerator.GetBytes(16);
            serial[0] &= 0x7F;
            using X509Certificate2 publicCert = req.Create(issuer, DateTimeOffset.UtcNow.AddHours(-1), DateTimeOffset.UtcNow.AddDays(7), serial);
            using X509Certificate2 withKey = publicCert.CopyWithPrivateKey(rsa);
            return ReimportPkcs12(withKey);
        }

        private static X509Certificate2 ReimportPkcs12(X509Certificate2 certificate)
        {
            byte[] pfxBytes = certificate.Export(X509ContentType.Pkcs12);
            try
            {
                return X509CertificateLoader.LoadPkcs12(pfxBytes, password: null, X509KeyStorageFlags.Exportable);
            }
            finally
            {
                CryptographicOperations.ZeroMemory(pfxBytes);
            }
        }

        private static void TryDeleteDirectory(string path)
        {
            try
            {
                if (Directory.Exists(path))
                {
                    Directory.Delete(path, recursive: true);
                }
            }
            catch (IOException)
            {
                // Best-effort temp cert directory cleanup.
            }
            catch (UnauthorizedAccessException)
            {
                // Best-effort temp cert directory cleanup.
            }
        }
    }

    private sealed class EphemeralOidcServer : IAsyncDisposable
    {
        private readonly WebApplication _app;
        private readonly RSA _signingKey;
        private readonly ConcurrentDictionary<string, AuthCodeEntry> _codes = new(StringComparer.Ordinal);
        private readonly ConcurrentDictionary<string, UserInfoEntry> _accessTokens = new(StringComparer.Ordinal);
        private int _lastTokenExchangeUsedPkceS256;

        private EphemeralOidcServer(WebApplication app, RSA signingKey, string issuer)
        {
            _app = app;
            _signingKey = signingKey;
            Issuer = issuer;
        }

        public string Issuer { get; }
        public string? LastIssuedAccessToken { get; private set; }
        public bool LastTokenExchangeUsedPkceS256 => Volatile.Read(ref _lastTokenExchangeUsedPkceS256) == 1;

        public static async Task<EphemeralOidcServer> StartAsync(CancellationToken ct)
        {
            RSA rsa = RSA.Create(2048);
            RSAParameters pub = rsa.ExportParameters(includePrivateParameters: false);
            string modulus = Base64Url.EncodeToString(pub.Modulus!);
            string exponent = Base64Url.EncodeToString(pub.Exponent!);
            string issuer = string.Empty;
            EphemeralOidcServer? instance = null;

            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.SetMinimumLevel(LogLevel.Error);
            builder.WebHost.ConfigureKestrel(static kestrel =>
            {
                kestrel.Listen(IPAddress.Loopback, 0, static listen => listen.Protocols = HttpProtocols.Http1);
            });

            WebApplication app = builder.Build();
            app.MapGet("/.well-known/openid-configuration", () => Results.Json(new
            {
                issuer,
                authorization_endpoint = $"{issuer}/connect/authorize",
                token_endpoint = $"{issuer}/connect/token",
                userinfo_endpoint = $"{issuer}/connect/userinfo",
                jwks_uri = $"{issuer}/.well-known/jwks.json",
                id_token_signing_alg_values_supported = SupportedJwtAlgorithms,
                response_types_supported = SupportedResponseTypes,
                code_challenge_methods_supported = SupportedPkceMethods,
            }));
            app.MapGet("/.well-known/jwks.json", () => Results.Json(new
            {
                keys = new[]
                {
                    new
                    {
                        kty = "RSA",
                        use = "sig",
                        alg = "RS256",
                        kid = JwtKeyId,
                        n = modulus,
                        e = exponent,
                    },
                },
            }));
            app.MapPost("/connect/token", async (HttpRequest request) =>
            {
                IFormCollection form = await request.ReadFormAsync(request.HttpContext.RequestAborted).ConfigureAwait(false);
                string code = form["code"].ToString();
                string codeVerifier = form["code_verifier"].ToString();
                string redirectUri = form["redirect_uri"].ToString();

                if (instance is null || !instance._codes.TryRemove(code, out AuthCodeEntry? entry))
                {
                    return Results.BadRequest(new { error = "invalid_grant" });
                }

                if (!string.Equals(entry.RedirectUri, redirectUri, StringComparison.Ordinal))
                {
                    return Results.BadRequest(new { error = "invalid_grant" });
                }

                string computedChallenge = Base64Url.EncodeToString(SHA256.HashData(Encoding.ASCII.GetBytes(codeVerifier)));
                if (!string.Equals(entry.CodeChallengeMethod, "S256", StringComparison.Ordinal)
                    || !CryptographicOperations.FixedTimeEquals(
                        Encoding.ASCII.GetBytes(computedChallenge),
                        Encoding.ASCII.GetBytes(entry.CodeChallenge)))
                {
                    return Results.BadRequest(new { error = "invalid_grant" });
                }

                Volatile.Write(ref instance._lastTokenExchangeUsedPkceS256, 1);
                DateTimeOffset now = DateTimeOffset.UtcNow;
                string idToken = instance.IssueIdToken(entry.Username, OidcClientId, entry.Nonce, now.AddMinutes(-1), now.AddMinutes(10), entry.Roles);
                string accessToken = instance.IssueJwt(entry.Username, issuer, JwtAudience, now.AddMinutes(-1), now.AddMinutes(10), entry.Roles);
                instance.LastIssuedAccessToken = accessToken;
                instance._accessTokens[accessToken] = new UserInfoEntry(entry.Username, entry.Roles);

                return Results.Json(new
                {
                    token_type = "Bearer",
                    expires_in = 600,
                    access_token = accessToken,
                    id_token = idToken,
                });
            });
            app.MapGet("/connect/userinfo", (HttpRequest request) =>
            {
                string auth = request.Headers.Authorization.ToString();
                if (!auth.StartsWith("Bearer ", StringComparison.OrdinalIgnoreCase))
                {
                    return Results.Unauthorized();
                }

                string token = auth["Bearer ".Length..].Trim();
                if (instance is null || !instance._accessTokens.TryGetValue(token, out UserInfoEntry? info))
                {
                    return Results.Unauthorized();
                }

                return Results.Json(new
                {
                    sub = info.Username,
                    preferred_username = info.Username,
                    name = info.Username,
                    role = info.Roles,
                });
            });

            await app.StartAsync(ct).ConfigureAwait(false);
            IServer server = app.Services.GetRequiredService<IServer>();
            issuer = server.Features.Get<IServerAddressesFeature>()!.Addresses.Single().TrimEnd('/');
            instance = new EphemeralOidcServer(app, rsa, issuer);
            return instance;
        }

        public string CreateAuthorizationCode(
            string username,
            IReadOnlyList<string> roles,
            string nonce,
            string redirectUri,
            string codeChallenge,
            string codeChallengeMethod)
        {
            string code = Base64Url.EncodeToString(RandomNumberGenerator.GetBytes(24));
            _codes[code] = new AuthCodeEntry(username, roles, nonce, redirectUri, codeChallenge, codeChallengeMethod);
            return code;
        }

        public string IssueJwt(
            string username,
            string issuer,
            string audience,
            DateTimeOffset notBefore,
            DateTimeOffset expires,
            IReadOnlyList<string> roles)
        {
            string headerJson = JsonSerializer.Serialize(new { alg = "RS256", typ = "JWT", kid = JwtKeyId });
            string payloadJson = JsonSerializer.Serialize(new
            {
                iss = issuer,
                aud = audience,
                sub = username,
                preferred_username = username,
                role = roles,
                nbf = notBefore.ToUnixTimeSeconds(),
                exp = expires.ToUnixTimeSeconds(),
                iat = notBefore.ToUnixTimeSeconds(),
            });

            return SignJwt(headerJson, payloadJson);
        }

        private string IssueIdToken(
            string username,
            string clientId,
            string nonce,
            DateTimeOffset notBefore,
            DateTimeOffset expires,
            IReadOnlyList<string> roles)
        {
            string headerJson = JsonSerializer.Serialize(new { alg = "RS256", typ = "JWT", kid = JwtKeyId });
            string payloadJson = JsonSerializer.Serialize(new
            {
                iss = Issuer,
                aud = clientId,
                sub = username,
                preferred_username = username,
                name = username,
                nonce,
                role = roles,
                nbf = notBefore.ToUnixTimeSeconds(),
                exp = expires.ToUnixTimeSeconds(),
                iat = notBefore.ToUnixTimeSeconds(),
            });

            return SignJwt(headerJson, payloadJson);
        }

        private string SignJwt(string headerJson, string payloadJson)
        {
            string header = Base64Url.EncodeToString(Encoding.UTF8.GetBytes(headerJson));
            string payload = Base64Url.EncodeToString(Encoding.UTF8.GetBytes(payloadJson));
            string unsignedToken = $"{header}.{payload}";
            byte[] signature = _signingKey.SignData(
                Encoding.ASCII.GetBytes(unsignedToken),
                HashAlgorithmName.SHA256,
                RSASignaturePadding.Pkcs1);
            return $"{unsignedToken}.{Base64Url.EncodeToString(signature)}";
        }

        public async ValueTask DisposeAsync()
        {
            await _app.StopAsync(CancellationToken.None).ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
            _signingKey.Dispose();
        }

        private sealed record AuthCodeEntry(
            string Username,
            IReadOnlyList<string> Roles,
            string Nonce,
            string RedirectUri,
            string CodeChallenge,
            string CodeChallengeMethod);

        private sealed record UserInfoEntry(string Username, IReadOnlyList<string> Roles);
    }

    private sealed class ManagementE2EServerHost : IAsyncDisposable
    {
        private readonly WebApplication _app;
        private readonly FakeScheduledMessageService _scheduledService;
        private readonly FakeSubscriptionRegistry _subscriptionRegistry;

        private ManagementE2EServerHost(
            WebApplication app,
            Uri httpAddress,
            Uri? grpcAddress,
            FakeScheduledMessageService scheduledService,
            FakeSubscriptionRegistry subscriptionRegistry)
        {
            _app = app;
            HttpAddress = httpAddress;
            GrpcAddress = grpcAddress;
            _scheduledService = scheduledService;
            _subscriptionRegistry = subscriptionRegistry;
        }

        public Uri HttpAddress { get; }
        public Uri? GrpcAddress { get; }
        public IServiceProvider Services => _app.Services;

        public void SeedMutableState()
        {
            _scheduledService.Seed(MatrixScheduledTokenId);
            _subscriptionRegistry.Seed(OrdersEventUrn, OrdersServiceUri);
        }

        public static async Task<ManagementE2EServerHost> StartAsync(
            Action<ManagementOptions> configureManagement,
            Action<BrokerSecurityOptions> configureSecurity,
            CancellationToken ct,
            bool enableGrpcTlsListener = false,
            bool enforcePortIsolation = false)
        {
            var previewSecurity = new BrokerSecurityOptions();
            configureSecurity(previewSecurity);

            int httpPort = enforcePortIsolation ? FindFreeLoopbackPort() : 0;
            int grpcPort = 0;
            if (enableGrpcTlsListener)
            {
                if (enforcePortIsolation)
                {
                    do
                    {
                        grpcPort = FindFreeLoopbackPort();
                    }
                    while (grpcPort == httpPort);
                }
            }

            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.SetMinimumLevel(LogLevel.Error);

            builder.WebHost.ConfigureKestrel(kestrel =>
            {
                kestrel.Listen(IPAddress.Loopback, httpPort, static listen => listen.Protocols = HttpProtocols.Http1AndHttp2);
                if (enableGrpcTlsListener)
                {
                    kestrel.Listen(IPAddress.Loopback, grpcPort, listen =>
                    {
                        listen.Protocols = HttpProtocols.Http2;
                        GrpcKestrelTlsConfigurator.Configure(listen, previewSecurity.Grpc);
                    });
                }
            });

            builder.Services.AddDataProtection().UseEphemeralDataProtectionProvider();
            builder.Services.AddOpenApi();
            builder.Services.AddServiceBrokerService(
                static opt =>
                {
                    opt.ConnectionString = "Server=localhost;Database=MgmtE2EUnused;Integrated Security=true;TrustServerCertificate=true;";
                    opt.ProvisioningMode = ProvisioningMode.ValidateOnly;
                    opt.Endpoints.Add(new EndpointTopologyDefinition(OrdersEndpoint));
                },
                configureManagement,
                configureSecurity);

            RemoveHostedService<InitiatorBusCleanerWorker>(builder.Services);
            RemoveHostedService<DelayedRetryWorker>(builder.Services);
            RemoveHostedService<ScheduledMessageWorker>(builder.Services);
            RemoveHostedService<ReplyEndpointManager>(builder.Services);

            var scheduledService = new FakeScheduledMessageService();
            var subscriptionRegistry = new FakeSubscriptionRegistry();
            scheduledService.Seed(MatrixScheduledTokenId);
            subscriptionRegistry.Seed(OrdersEventUrn, OrdersServiceUri);

            builder.Services.Replace(ServiceDescriptor.Singleton<ITopologyStateProvider, FakeTopologyStateProvider>());
            builder.Services.Replace(ServiceDescriptor.Singleton<ISqlConnectionFactory, FakeSqlConnectionFactory>());
            builder.Services.Replace(ServiceDescriptor.Singleton<IBrokerTransactionFactory, FakeBrokerTransactionFactory>());
            builder.Services.Replace(ServiceDescriptor.Singleton<IServiceBrokerTransport, FakeServiceBrokerTransport>());
            builder.Services.Replace(ServiceDescriptor.Singleton<IDialogPool, FakeDialogPool>());
            builder.Services.Replace(ServiceDescriptor.Singleton<IDialogMaintenanceStore, FakeDialogMaintenanceStore>());
            builder.Services.Replace(ServiceDescriptor.Singleton<IBrokerMessageDispatcher, FakeBrokerMessageDispatcher>());
            builder.Services.Replace(ServiceDescriptor.Singleton<IScheduledMessageService>(scheduledService));
            builder.Services.Replace(ServiceDescriptor.Singleton<ISubscriptionRegistry>(subscriptionRegistry));
            builder.Services.Replace(ServiceDescriptor.Singleton<IBrokerCatalogStore, FakeBrokerCatalogStore>());
            builder.Services.Replace(ServiceDescriptor.Singleton<IDeadLetterQueueStore, FakeDeadLetterQueueStore>());
            builder.Services.Replace(ServiceDescriptor.Singleton<IScheduledMessageStore, FakeScheduledMessageStore>());
            builder.Services.Replace(ServiceDescriptor.Singleton<ITemporaryEndpointStore, FakeTemporaryEndpointStore>());
            builder.Services.Replace(ServiceDescriptor.Singleton<IRecurringScheduleStore, FakeRecurringScheduleStore>());

            builder.Services.AddHealthChecks().AddServiceBrokerHealthCheck();

            WebApplication app = builder.Build();
            if (enforcePortIsolation && enableGrpcTlsListener && httpPort != grpcPort)
            {
                app.UseServiceBrokerPortIsolation(httpPort, grpcPort);
            }

            app.UseServiceBrokerManagementSecurity();
            app.MapOpenApi().RequireAuthorization(ManagementAuthorizationPolicies.Viewer);
            app.MapServiceBrokerHealthChecks();
            app.MapServiceBrokerGrpc();
            app.MapServiceBrokerManagementApi();
            app.MapServiceBrokerWebUi();

            await app.StartAsync(ct).ConfigureAwait(false);
            IServer server = app.Services.GetRequiredService<IServer>();
            string[] addresses = server.Features.Get<IServerAddressesFeature>()!.Addresses.ToArray();
            Uri httpUri = new(addresses.First(static a => a.StartsWith("http://", StringComparison.OrdinalIgnoreCase)));
            Uri? grpcUri = enableGrpcTlsListener
                ? new Uri(addresses.First(static a => a.StartsWith("https://", StringComparison.OrdinalIgnoreCase)))
                : null;

            return new ManagementE2EServerHost(app, httpUri, grpcUri, scheduledService, subscriptionRegistry);
        }

        public async ValueTask DisposeAsync()
        {
            await _app.StopAsync(CancellationToken.None).ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
        }

        private static void RemoveHostedService<THostedService>(IServiceCollection services)
        {
            for (int i = services.Count - 1; i >= 0; i--)
            {
                ServiceDescriptor descriptor = services[i];
                if (descriptor.ServiceType == typeof(IHostedService)
                    && (descriptor.ImplementationType == typeof(THostedService)
                        || descriptor.ImplementationFactory?.Method.ReturnType == typeof(THostedService)))
                {
                    services.RemoveAt(i);
                }
            }
        }
    }

    private sealed class FakeTopologyStateProvider : ITopologyStateProvider
    {
        public FakeTopologyStateProvider(IOptions<SqlServerTransportOptions> options)
        {
            CurrentModel = TopologyModel.Build(options.Value.ToTopologyOptions());
        }

        public string ServiceInstanceId { get; } = "mgmt-e2e-node";
        public ITopologyModel CurrentModel { get; }
        public bool IsInitialized => true;

        public Task InitializeAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task<EndpointTopologyModel> RegisterEndpointAsync(
            string endpointName,
            bool enableNativePoisonHandling = true,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(FindEndpoint(endpointName));

        public string ResolveTargetServiceUri(string endpointName) => FindEndpoint(endpointName).ServiceUri;

        public bool TryExtractEndpointName(string serviceUri, [NotNullWhen(true)] out string? endpointName) =>
            TopologyModel.TryExtractEndpointSlugFromServiceUri(serviceUri, out endpointName);

        private EndpointTopologyModel FindEndpoint(string endpointName) =>
            CurrentModel.Endpoints.FirstOrDefault(e => string.Equals(e.EndpointName, endpointName, StringComparison.OrdinalIgnoreCase))
            ?? throw new InvalidOperationException($"Unknown endpoint '{endpointName}'.");
    }

    private sealed class FakeSqlConnectionFactory : ISqlConnectionFactory
    {
        public ValueTask<SqlConnection> CreateOpenConnectionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromException<SqlConnection>(new BrokerUnavailableException("SQL Server is not available in zero-Docker E2E test."));

        public string DescribeTarget() => "in-memory-mgmt-e2e";
    }

    private sealed class FakeBrokerTransactionFactory : IBrokerTransactionFactory
    {
        public ValueTask<IBrokerConnectionSession> OpenSessionAsync(bool ensureXactAbortOff = false, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new FakeBrokerTransactionContext());

        public ValueTask<IBrokerTransactionContext> BeginAutonomousTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new FakeBrokerTransactionContext());

        public async Task ExecuteAutonomousAsync(Func<IBrokerTransactionContext, CancellationToken, Task> action, CancellationToken cancellationToken = default)
        {
            await using var tx = new FakeBrokerTransactionContext();
            await action(tx, cancellationToken).ConfigureAwait(false);
        }

        public async Task<TResult> ExecuteAutonomousAsync<TResult>(Func<IBrokerTransactionContext, CancellationToken, Task<TResult>> action, CancellationToken cancellationToken = default)
        {
            await using var tx = new FakeBrokerTransactionContext();
            return await action(tx, cancellationToken).ConfigureAwait(false);
        }
    }

    private sealed class FakeBrokerTransactionContext : IBrokerTransactionContext
    {
        public Task CommitAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task RollbackAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task SafeRollbackAsync() => Task.CompletedTask;
        public Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.FromResult(true);
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class FakeServiceBrokerTransport : IServiceBrokerTransport
    {
        public Task<Guid> BeginDialogAsync(IBrokerTransactionContext transaction, string fromServiceUri, string toServiceUri, string contractUri, bool enableEncryption = false, int? lifetimeSeconds = null, string? brokerInstanceSpecifier = null, Guid? relatedConversationGroupId = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(Guid.CreateVersion7());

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

    private sealed class FakeDialogPool : IDialogPool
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

    private sealed class FakeDialogMaintenanceStore : IDialogMaintenanceStore
    {
        public Task<IReadOnlyList<Guid>> CleanupStaleDialogsAsync(IBrokerTransactionContext transaction, string schemaName, string servicePrefix, int olderThanMinutes, int maxDialogs, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<Guid>>([Guid.CreateVersion7()]);
    }

    private sealed class FakeBrokerMessageDispatcher : IBrokerMessageDispatcher
    {
        public Task SendAsync(string endpointName, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task SendBatchAsync(IReadOnlyList<(string EndpointName, ReadOnlyMemory<byte> EnvelopeUtf8Bytes, string? PartitionKey)> messages, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task SendOnTransactionAsync(IBrokerTransactionContext transaction, string targetServiceUri, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<PublishDispatchResult> PublishAsync(IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken cancellationToken = default) => Task.FromResult(new PublishDispatchResult(1, RoutedToAlternate: false));
        public Task PublishBatchAsync(IReadOnlyList<PublishBatchItem> messages, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<PublishDispatchResult> PublishOnTransactionAsync(IBrokerTransactionContext transaction, IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken cancellationToken = default) => Task.FromResult(new PublishDispatchResult(1, RoutedToAlternate: false));
    }

    private sealed class FakeScheduledMessageService : IScheduledMessageService
    {
        private readonly ConcurrentDictionary<Guid, bool> _tokens = new();

        public void Seed(Guid tokenId) => _tokens[tokenId] = true;

        public Task<ScheduledMessageResult> ScheduleAsync(ScheduleMessageCommand command, CancellationToken cancellationToken = default)
        {
            _tokens[command.TokenId] = true;
            return Task.FromResult(new ScheduledMessageResult(command.TokenId, Guid.CreateVersion7(), command.ScheduledEnqueueTimeUtc, false));
        }

        public Task<ScheduledMessageResult> ScheduleOnTransactionAsync(IBrokerTransactionContext transaction, ScheduleMessageCommand command, CancellationToken cancellationToken = default) =>
            ScheduleAsync(command, cancellationToken);

        public Task<bool> CancelAsync(Guid tokenId, CancellationToken cancellationToken = default) =>
            Task.FromResult(_tokens.TryRemove(tokenId, out _));
    }

    private sealed class FakeSubscriptionRegistry : ISubscriptionRegistry
    {
        private readonly ConcurrentDictionary<string, SubscriptionDto> _items = new(StringComparer.OrdinalIgnoreCase);

        public void Seed(string messageType, string subscriberService)
        {
            DateTimeOffset now = DateTimeOffset.UtcNow;
            _items[$"{messageType}|{subscriberService}"] = new SubscriptionDto(messageType, subscriberService, OrdersEndpoint, now, now);
        }

        public void ValidateBindingsForService(string subscriberServiceUri, IReadOnlyList<SubscriptionBinding> bindings)
        {
        }

        public Task UpsertSubscriptionBindingsAsync(string schemaName, string subscriberServiceUri, string endpointName, IReadOnlyList<SubscriptionBinding> bindings, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task<IReadOnlyList<string>> ResolveSubscriberServicesAsync(string schemaName, IReadOnlyList<string> messageTypes, Func<MessageRoutingContext> getRoutingContext, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<string>>([]);

        public void InvalidateCache()
        {
        }

        public Task<IReadOnlyList<SubscriptionDto>> ListSubscriptionsAsync(string schemaName, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<SubscriptionDto>>([.. _items.Values]);

        public Task<bool> DeleteSubscriptionAsync(string schemaName, string messageType, string subscriberService, string? bindingKey = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(_items.TryRemove($"{messageType}|{subscriberService}", out _));

        public Task<int> DeleteSubscriptionsForServiceAsync(string schemaName, string subscriberService, CancellationToken cancellationToken = default)
        {
            int removed = 0;
            foreach (KeyValuePair<string, SubscriptionDto> kvp in _items)
            {
                if (string.Equals(kvp.Value.SubscriberService, subscriberService, StringComparison.OrdinalIgnoreCase)
                    && _items.TryRemove(kvp.Key, out _))
                {
                    removed++;
                }
            }

            return Task.FromResult(removed);
        }
    }

    private sealed class FakeBrokerCatalogStore : IBrokerCatalogStore
    {
        public string TargetDescription => "in-memory-mgmt-e2e";

        public Task<BrokerDiagnosticsCatalogSnapshot> ReadDiagnosticsSnapshotAsync(string schemaName, int maxTransmissionQueueErrors, CancellationToken cancellationToken = default) =>
            Task.FromResult(new BrokerDiagnosticsCatalogSnapshot(
                IsBrokerEnabled: true,
                QueueStats: new Dictionary<string, (bool IsReceiveEnabled, long RowCount)>(StringComparer.OrdinalIgnoreCase),
                QueueServiceUris: new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
                ConversationStates: [],
                TransmissionErrors: []));

        public Task<BrokerReadinessCatalogSnapshot> ReadReadinessSnapshotAsync(string schemaName, bool checkTransmissionQueue, bool checkDeadLetterDepth, CancellationToken cancellationToken = default) =>
            Task.FromResult(new BrokerReadinessCatalogSnapshot(
                IsBrokerEnabled: true,
                QueueStatuses: new Dictionary<string, bool>(StringComparer.OrdinalIgnoreCase),
                TransmissionQueueStats: (0, 0),
                DeadLetterQueueDepth: 0));
    }

    private sealed class FakeDeadLetterQueueStore : IDeadLetterQueueStore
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
            MessageEnvelope original = new()
            {
                MessageId = Guid.CreateVersion7(),
                MessageType = OrdersEventUrn,
                MessageTypes = [OrdersEventUrn],
                SourceService = "sb://e2e-source",
                DestinationService = $"sb://{OrdersEndpoint}",
                SentAt = DateTimeOffset.UtcNow,
                Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
                {
                    ["x-trace-id"] = "trace-dlq-001",
                },
                Payload = JsonSerializer.SerializeToElement(new { orderId = 101, secret = SecretPayloadMarker }),
            };

            var dlq = new DeadLetterEnvelope(
                DlqVersion: DeadLetterEnvelope.CurrentVersion,
                DeadLetteredAt: DateTimeOffset.UtcNow,
                Reason: DeadLetterReason.RetryExhausted,
                OriginalEndpoint: OrdersEndpoint,
                OriginalService: OrdersServiceUri,
                OriginalConversationHandle: Guid.CreateVersion7(),
                OriginalMessageSequenceNumber: 1,
                Fault: new FaultMetadata("System.InvalidOperationException", "Simulated DLQ fault", null, 3, 0, "e2e-node"),
                OriginalEnvelope: original,
                RawBodyBase64: null);

            byte[] dlqBytes = JsonSerializer.SerializeToUtf8Bytes(dlq, DlqJsonOptions);
            var entry = new DeadLetterQueueEntry(Guid.CreateVersion7(), 1, deadLetterMessageTypeUri, dlqBytes);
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

    private sealed class FakeScheduledMessageStore : IScheduledMessageStore
    {
        private readonly SystemTextJsonMessageSerializer _serializer = new();

        public Task InsertAsync(IBrokerTransactionContext transaction, string schemaName, Guid tokenId, Guid conversationHandle, ScheduledMessageOperationKind operationKind, string? targetEndpoint, string? partitionKey, IReadOnlyList<string>? messageTypes, ReadOnlyMemory<byte> envelopeJsonUtf8, DateTime scheduledEnqueueTimeUtc, DateTime createdAtUtc, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task<ScheduledMessageEntry?> ClaimForDispatchAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, bool deleteOnCompletion, DateTime dispatchedAtUtc, CancellationToken cancellationToken = default) =>
            Task.FromResult<ScheduledMessageEntry?>(null);

        public Task<Guid?> CancelAsync(IBrokerTransactionContext transaction, string schemaName, Guid tokenId, bool deleteOnCompletion, CancellationToken cancellationToken = default) =>
            Task.FromResult<Guid?>(null);

        public Task<IReadOnlyList<ScheduledMessageRecord>> ListPendingAsync(string schemaName, int maxCount, CancellationToken cancellationToken = default)
        {
            ReadOnlyMemory<byte> envelopeBytes = CreateEnvelopeBytes(_serializer, [OrdersEventUrn], OrdersEndpoint);
            var record = new ScheduledMessageRecord(
                TokenId: MatrixScheduledTokenId,
                ConversationHandle: Guid.CreateVersion7(),
                OperationKind: ScheduledMessageOperationKind.Send,
                TargetEndpoint: OrdersEndpoint,
                PartitionKey: null,
                MessageTypes: [OrdersEventUrn],
                EnvelopeJsonUtf8: envelopeBytes,
                ScheduledEnqueueTimeUtc: DateTimeOffset.UtcNow.AddMinutes(10),
                Status: ScheduledMessageStatus.Pending,
                CreatedAtUtc: DateTimeOffset.UtcNow,
                DispatchedAtUtc: null);

            return Task.FromResult<IReadOnlyList<ScheduledMessageRecord>>([record]);
        }

        public Task<long> CountPendingAsync(string schemaName, CancellationToken cancellationToken = default) =>
            Task.FromResult(1L);
        public Task MarkFailedAsync(IBrokerTransactionContext transaction, string schemaName, ScheduledMessageEntry entry, DateTime failedAtUtc, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<IReadOnlyList<ScheduledMessageRecord>> ListFailedAsync(string schemaName, int maxCount, CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlyList<ScheduledMessageRecord>>([]);
        public Task<long> CountFailedAsync(string schemaName, CancellationToken cancellationToken = default) => Task.FromResult(0L);
        public Task<bool> DeleteFailedAsync(string schemaName, Guid tokenId, CancellationToken cancellationToken = default) => Task.FromResult(false);
    }

    private sealed class FakeTemporaryEndpointStore : ITemporaryEndpointStore
    {
        public Task<TemporaryEndpointRegistrationResult> RegisterOrRenewAsync(string schemaName, TemporaryEndpointRecord record, int maxTemporaryEndpoints, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<bool> TryRenewLeaseAsync(string schemaName, string endpointName, string ownerInstanceId, string? ownerPrincipalId, DateTimeOffset lastHeartbeatUtc, DateTimeOffset expiresAtUtc, CancellationToken cancellationToken = default) =>
            Task.FromResult(false);

        public Task<bool> MarkDrainingAsync(string schemaName, string endpointName, CancellationToken cancellationToken = default) =>
            Task.FromResult(false);

        public Task<bool> DeleteAsync(string schemaName, string endpointName, CancellationToken cancellationToken = default) =>
            Task.FromResult(false);

        public Task<TemporaryEndpointRecord?> GetByNameAsync(string schemaName, string endpointName, CancellationToken cancellationToken = default) =>
            Task.FromResult<TemporaryEndpointRecord?>(null);

        public Task<IReadOnlyList<TemporaryEndpointRecord>> ListAsync(string schemaName, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<TemporaryEndpointRecord>>([]);

        public Task<IReadOnlyList<TemporaryEndpointRecord>> ListExpiredOrDrainingAsync(string schemaName, DateTimeOffset nowUtc, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<TemporaryEndpointRecord>>([]);

        public Task ExecuteProvisioningStatementsAsync(ITopologyModel model, EndpointTopologyModel endpoint, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task DrainAndEndConversationsAsync(string schemaName, TemporaryEndpointRecord record, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task<bool?> TryGetQueuePoisonHandlingAsync(string schemaName, string queueName, CancellationToken cancellationToken = default) =>
            Task.FromResult<bool?>(null);

        public Task<bool> TryReconcileQueuePoisonHandlingAsync(string schemaName, string queueName, bool expectedEnabled, Action<bool>? onDeferredAltered = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(expectedEnabled);

        public Task<bool> TryDropObjectsAsync(string schemaName, TemporaryEndpointRecord record, CancellationToken cancellationToken = default) =>
            Task.FromResult(true);
    }

    private sealed class FakeRecurringScheduleStore : IRecurringScheduleStore
    {
        public Task<RecurringScheduleLockedRow?> GetForUpsertLockedAsync(IBrokerTransactionContext transaction, string schemaName, string scheduleKey, CancellationToken cancellationToken = default) =>
            Task.FromResult<RecurringScheduleLockedRow?>(null);

        public Task InsertAsync(IBrokerTransactionContext transaction, string schemaName, RecurringScheduleWriteModel model, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task UpdateDefinitionAsync(IBrokerTransactionContext transaction, string schemaName, RecurringScheduleWriteModel model, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task<RecurringScheduleLockedRow?> TryLockByConversationHandleAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, CancellationToken cancellationToken = default) =>
            Task.FromResult<RecurringScheduleLockedRow?>(null);

        public Task<RecurringScheduleLockedRow?> TryLockByKeyAsync(IBrokerTransactionContext transaction, string schemaName, string scheduleKey, CancellationToken cancellationToken = default) =>
            Task.FromResult<RecurringScheduleLockedRow?>(null);

        public Task RecordFireAndRearmAsync(IBrokerTransactionContext transaction, string schemaName, string scheduleKey, Guid? conversationHandle, DateTime? nextFireTimeUtc, DateTime? lastFireTimeUtc, bool incrementFireCount, DateTime updatedAtUtc, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task SetPausedStateAsync(IBrokerTransactionContext transaction, string schemaName, string scheduleKey, bool isPaused, Guid? conversationHandle, DateTime? nextFireTimeUtc, DateTime updatedAtUtc, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task<(bool Deleted, Guid? OldConversationHandle)> DeleteAsync(IBrokerTransactionContext transaction, string schemaName, string scheduleKey, CancellationToken cancellationToken = default) =>
            Task.FromResult<(bool, Guid?)>((false, null));

        public Task<IReadOnlyList<string>> ListActiveKeysWithNullHandleAsync(string schemaName, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<string>>([]);

        public Task<IReadOnlyList<RecurringScheduleRecord>> ListAsync(string schemaName, int maxCount, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<RecurringScheduleRecord>>([]);

        public Task<RecurringScheduleCounts> GetCountsAsync(string schemaName, CancellationToken cancellationToken = default) =>
            Task.FromResult(new RecurringScheduleCounts(0, 0, 0));
    }
}
