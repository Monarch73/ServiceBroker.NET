using System.Buffers.Text;
using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Net;
using System.Net.Http.Json;
using System.Net.Security;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Text.Json;
using Grpc.Core;
using Grpc.Net.Client;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Health;
using ServiceBroker.Net.Service.Management;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Security;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;
using ServiceBroker.Net.Service.WebUi;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Zero-Docker in-process real Kestrel HTTP/2 + TLS/mTLS + JWT + API-key end-to-end security tests.
/// Covers <c>ApiKey</c>, <c>JwtBearer</c> (with live token rotation), dual-listener <c>MutualTls</c>
/// isolation, <c>RequireTls = true</c> cleartext rejection, and <c>ConfigureGrpcChannel</c> precedence.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class GrpcSecurityKestrelE2ETests
{
    private const string OrdersEndpoint = "orders";
    private const string BillingEndpoint = "billing";
    private const string SecretAdminEndpoint = "secret-admin-ops";
    private const string OrdersEventUrn = "urn:message:orders:order-created:v1";
    private const string AdminEventUrn = "urn:message:admin:privilege-changed:v1";
    private const string ValidApiKey = "sb-e2e-valid-key-0123456789";
    private const string DisabledApiKey = "sb-e2e-disabled-key-9876543210";
    private const string JwtAudience = "servicebroker-e2e-api";
    private const string JwtKeyId = "e2e-rsa-key-1";
    private const string MtlsPrincipal = "orders-mtls-worker";

    private static readonly string[] SupportedJwtAlgorithms = ["RS256"];
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task ApiKeyMode_ValidKeySucceedsAcrossAllRpcs_InvalidOrDisabledFail_AndUnauthorizedHasNoLeakage()
    {
        CancellationToken ct = TestContext.CancellationToken;
        using var certs = EphemeralCertificateBundle.Create();
        var serializer = new SystemTextJsonMessageSerializer();
        string validHash = ComputeSha256Hex(ValidApiKey);
        string disabledHash = ComputeSha256Hex(DisabledApiKey);

        await using E2ESecurityServerHost server = await E2ESecurityServerHost.StartAsync(
            security =>
            {
                security.Grpc.Mode = GrpcAuthMode.ApiKey;
                security.Grpc.RequireTls = true;
                security.Grpc.Tls = new GrpcTlsOptions
                {
                    CertificatePath = certs.ServerPfxPath,
                };
                security.Grpc.ApiKeys =
                [
                    new ApiKeyCredentialOptions
                    {
                        Principal = "svc-orders",
                        KeySha256 = validHash,
                        Roles = ["worker"],
                        Enabled = true,
                    },
                    new ApiKeyCredentialOptions
                    {
                        Principal = "svc-disabled",
                        KeySha256 = disabledHash,
                        Roles = ["worker"],
                        Enabled = false,
                    },
                ];
                security.Grpc.Policies =
                [
                    new EndpointAclRule
                    {
                        Principal = "svc-orders",
                        AllowSend = [OrdersEndpoint],
                        AllowPublish = [OrdersEventUrn],
                        AllowConsume = [OrdersEndpoint],
                        AllowRequest = [OrdersEndpoint],
                        AllowRegisterEndpoint = [OrdersEndpoint],
                        AllowScheduleSend = [OrdersEndpoint],
                        AllowSchedulePublish = [OrdersEventUrn],
                        AllowCancelSchedule = true,
                    },
                    new EndpointAclRule
                    {
                        Principal = SecretAdminEndpoint,
                        AllowSend = [SecretAdminEndpoint],
                        AllowPublish = [AdminEventUrn],
                    },
                ];
            },
            ct);

        await using GrpcBrokerTransport validClient = CreateTransport(
            server.GrpcAddress,
            certs.CaCertificate,
            opts => opts.UseApiKey(ValidApiKey));

        // Happy path across Send, Publish, Request, ScheduleMessage, CancelScheduledMessage, and ConsumeStream.
        await validClient.SendAsync(CreateOutgoing(serializer, OrdersEndpoint, [OrdersEventUrn]), ct);
        Assert.AreEqual(1, await validClient.PublishAsync(CreateOutgoing(serializer, string.Empty, [OrdersEventUrn]), ct));

        BrokerRequestTransportResponse requestResponse = await validClient.RequestAsync(
            OrdersEndpoint,
            Guid.CreateVersion7(),
            CreateEnvelopeBytes(serializer, [OrdersEventUrn]),
            TimeSpan.FromSeconds(5),
            ct);
        Assert.IsFalse(requestResponse.IsFault);

        ScheduledTransportResult scheduled = await validClient.ScheduleMessageAsync(
            new ScheduledTransportMessage(
                Guid.CreateVersion7(),
                ScheduledTransportOperationKind.Send,
                CreateOutgoing(serializer, OrdersEndpoint, [OrdersEventUrn]),
                DateTimeOffset.UtcNow.AddMinutes(5)),
            ct);
        Assert.AreNotEqual(Guid.Empty, scheduled.TokenId);
        Assert.IsTrue(await validClient.CancelScheduledMessageAsync(scheduled.TokenId, ct));

        using (var streamCts = CancellationTokenSource.CreateLinkedTokenSource(ct))
        {
            await using IBrokerConsumeStream stream = await validClient.OpenConsumeStreamAsync(
                CreateEndpointRegistration(OrdersEndpoint),
                streamCts.Token,
                streamCts.Token);

            await WaitUntilAsync(
                () => server.ReceiveState.ActiveStreamCount == 1,
                TimeSpan.FromSeconds(5),
                "Active authenticated ConsumeStream",
                ct);
            await streamCts.CancelAsync();
        }

        // Missing API key -> BrokerAuthenticationException.
        await using GrpcBrokerTransport missingKeyClient = CreateTransport(server.GrpcAddress, certs.CaCertificate, static _ => { });
        await Assert.ThrowsExactlyAsync<BrokerAuthenticationException>(
            () => missingKeyClient.SendAsync(CreateOutgoing(serializer, OrdersEndpoint, [OrdersEventUrn]), ct));

        // Invalid API key -> BrokerAuthenticationException.
        await using GrpcBrokerTransport wrongKeyClient = CreateTransport(
            server.GrpcAddress,
            certs.CaCertificate,
            static opts => opts.UseApiKey("wrong-api-key-value"));
        await Assert.ThrowsExactlyAsync<BrokerAuthenticationException>(
            () => wrongKeyClient.SendAsync(CreateOutgoing(serializer, OrdersEndpoint, [OrdersEventUrn]), ct));

        // Disabled API key -> BrokerAuthenticationException.
        await using GrpcBrokerTransport disabledKeyClient = CreateTransport(
            server.GrpcAddress,
            certs.CaCertificate,
            static opts => opts.UseApiKey(DisabledApiKey));
        await Assert.ThrowsExactlyAsync<BrokerAuthenticationException>(
            () => disabledKeyClient.SendAsync(CreateOutgoing(serializer, OrdersEndpoint, [OrdersEventUrn]), ct));

        // Unauthorized endpoint -> BrokerAuthorizationException with zero ACL leakage.
        BrokerAuthorizationException endpointDenied = await Assert.ThrowsExactlyAsync<BrokerAuthorizationException>(
            () => validClient.SendAsync(CreateOutgoing(serializer, SecretAdminEndpoint, [OrdersEventUrn]), ct));
        AssertNoAclLeakage(endpointDenied);

        // Unauthorized message type URN -> BrokerAuthorizationException with zero ACL leakage.
        BrokerAuthorizationException urnDenied = await Assert.ThrowsExactlyAsync<BrokerAuthorizationException>(
            () => validClient.PublishAsync(CreateOutgoing(serializer, string.Empty, [AdminEventUrn]), ct));
        AssertNoAclLeakage(urnDenied);
    }

    [TestMethod]
    public async Task JwtBearerMode_ValidTokenSucceeds_InvalidTokensFail_AndLiveRotationRefreshesPerCall()
    {
        CancellationToken ct = TestContext.CancellationToken;
        using var certs = EphemeralCertificateBundle.Create();
        var serializer = new SystemTextJsonMessageSerializer();
        await using EphemeralOidcServer oidc = await EphemeralOidcServer.StartAsync(ct);

        await using E2ESecurityServerHost server = await E2ESecurityServerHost.StartAsync(
            security =>
            {
                security.Grpc.Mode = GrpcAuthMode.JwtBearer;
                security.Grpc.RequireTls = true;
                security.Grpc.Tls = new GrpcTlsOptions
                {
                    CertificatePath = certs.ServerPfxPath,
                };
                security.Grpc.JwtBearer = new JwtBearerSecurityOptions
                {
                    Authority = oidc.Issuer,
                    Audience = JwtAudience,
                    RequireHttpsMetadata = false,
                    ValidIssuers = [oidc.Issuer],
                    PrincipalClaimTypes = ["client_id", "azp", "sub"],
                    RoleClaimType = "role",
                    ScopeClaimType = "scope",
                };
                security.Grpc.Policies =
                [
                    new EndpointAclRule
                    {
                        Principal = "rot-reader",
                        AllowSend = [OrdersEndpoint],
                    },
                    new EndpointAclRule
                    {
                        Principal = "rot-writer",
                        AllowSend = [BillingEndpoint],
                    },
                ];
            },
            ct);

        DateTimeOffset now = DateTimeOffset.UtcNow;

        // Valid signed JWT.
        string validOrdersToken = oidc.IssueJwt("rot-reader", oidc.Issuer, JwtAudience, now.AddMinutes(-1), now.AddMinutes(10));
        await using GrpcBrokerTransport validClient = CreateTransport(
            server.GrpcAddress,
            certs.CaCertificate,
            opts => opts.UseBearerTokenProvider(_ => ValueTask.FromResult(validOrdersToken)));
        await validClient.SendAsync(CreateOutgoing(serializer, OrdersEndpoint, [OrdersEventUrn]), ct);

        // Expired token -> BrokerAuthenticationException.
        string expiredToken = oidc.IssueJwt("rot-reader", oidc.Issuer, JwtAudience, now.AddMinutes(-20), now.AddMinutes(-5));
        await AssertJwtRejectedAsync(server.GrpcAddress, certs.CaCertificate, serializer, expiredToken, ct);

        // Wrong audience -> BrokerAuthenticationException.
        string wrongAudToken = oidc.IssueJwt("rot-reader", oidc.Issuer, "other-audience", now.AddMinutes(-1), now.AddMinutes(10));
        await AssertJwtRejectedAsync(server.GrpcAddress, certs.CaCertificate, serializer, wrongAudToken, ct);

        // Wrong issuer -> BrokerAuthenticationException.
        string wrongIssToken = oidc.IssueJwt("rot-reader", "http://untrusted-issuer.local", JwtAudience, now.AddMinutes(-1), now.AddMinutes(10));
        await AssertJwtRejectedAsync(server.GrpcAddress, certs.CaCertificate, serializer, wrongIssToken, ct);

        // Tampered signature -> BrokerAuthenticationException.
        string tamperedToken = TamperJwtSignature(validOrdersToken);
        await AssertJwtRejectedAsync(server.GrpcAddress, certs.CaCertificate, serializer, tamperedToken, ct);

        // Live bearer token rotation mid-run on the SAME GrpcBrokerTransport / GrpcChannel instance.
        string currentToken = validOrdersToken;
        int tokenCalls = 0;
        await using GrpcBrokerTransport rotatingClient = CreateTransport(
            server.GrpcAddress,
            certs.CaCertificate,
            opts => opts.UseBearerTokenProvider(_ =>
            {
                Interlocked.Increment(ref tokenCalls);
                return ValueTask.FromResult(Volatile.Read(ref currentToken));
            }));

        await rotatingClient.SendAsync(CreateOutgoing(serializer, OrdersEndpoint, [OrdersEventUrn]), ct);
        await Assert.ThrowsExactlyAsync<BrokerAuthorizationException>(
            () => rotatingClient.SendAsync(CreateOutgoing(serializer, BillingEndpoint, [OrdersEventUrn]), ct));

        string rotatedBillingToken = oidc.IssueJwt("rot-writer", oidc.Issuer, JwtAudience, now.AddMinutes(-1), now.AddMinutes(10));
        Volatile.Write(ref currentToken, rotatedBillingToken);

        await rotatingClient.SendAsync(CreateOutgoing(serializer, BillingEndpoint, [OrdersEventUrn]), ct);
        await Assert.ThrowsExactlyAsync<BrokerAuthorizationException>(
            () => rotatingClient.SendAsync(CreateOutgoing(serializer, OrdersEndpoint, [OrdersEventUrn]), ct));
        Assert.IsGreaterThanOrEqualTo(4, Volatile.Read(ref tokenCalls), "Expected CallCredentials to refresh bearer token per RPC.");
    }

    [TestMethod]
    public async Task MutualTlsMode_DualListenersIsolateMtlsToGrpcPort_AndOverviewSurfacesPrincipal()
    {
        CancellationToken ct = TestContext.CancellationToken;
        using var certs = EphemeralCertificateBundle.Create();
        var serializer = new SystemTextJsonMessageSerializer();

        await using E2ESecurityServerHost server = await E2ESecurityServerHost.StartAsync(
            security =>
            {
                security.Grpc.Mode = GrpcAuthMode.MutualTls;
                security.Grpc.RequireTls = true;
                security.Grpc.Tls = new GrpcTlsOptions
                {
                    CertificatePath = certs.ServerPfxPath,
                };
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
                            Roles = ["consumer"],
                            Enabled = true,
                        },
                    ],
                };
                security.Grpc.Policies =
                [
                    new EndpointAclRule
                    {
                        Principal = MtlsPrincipal,
                        AllowSend = [OrdersEndpoint],
                        AllowConsume = [OrdersEndpoint],
                        AllowRegisterEndpoint = [OrdersEndpoint],
                    },
                ];
            },
            ct);

        // HTTP control plane remains anonymous with zero client certificate requirement.
        using var httpClient = new HttpClient { BaseAddress = server.HttpAddress };
        using HttpResponseMessage liveResp = await httpClient.GetAsync("/health/live", ct);
        Assert.AreEqual(HttpStatusCode.OK, liveResp.StatusCode);

        using HttpResponseMessage readyResp = await httpClient.GetAsync("/health/ready", ct);
        Assert.AreEqual(HttpStatusCode.OK, readyResp.StatusCode);

        // Valid CA-signed mapped client certificate succeeds on gRPC port and populates overview principal fields.
        await using GrpcBrokerTransport validMtlsClient = CreateTransport(
            server.GrpcAddress,
            certs.CaCertificate,
            opts => opts.UseClientCertificate(certs.ValidClientCertificate));

        await validMtlsClient.SendAsync(CreateOutgoing(serializer, OrdersEndpoint, [OrdersEventUrn]), ct);

        using (var streamCts = CancellationTokenSource.CreateLinkedTokenSource(ct))
        {
            await using IBrokerConsumeStream stream = await validMtlsClient.OpenConsumeStreamAsync(
                CreateEndpointRegistration(OrdersEndpoint),
                streamCts.Token,
                streamCts.Token);

            await WaitUntilAsync(
                () => server.ReceiveState.ActiveStreamCount == 1,
                TimeSpan.FromSeconds(5),
                "Active mTLS ConsumeStream",
                ct);

            PipelineOverviewDto? overview = await httpClient.GetFromJsonAsync<PipelineOverviewDto>(
                "/api/v1/diagnostics/overview",
                JsonOptions,
                ct);
            Assert.IsNotNull(overview);
            Assert.IsNotEmpty(overview.ConnectedClients);
            ConnectedClientStreamDto clientDto = overview.ConnectedClients[0];
            Assert.AreEqual(MtlsPrincipal, clientDto.PrincipalId);
            Assert.AreEqual(BrokerSecuritySchemes.GrpcCertificate, clientDto.AuthenticationScheme);

            await streamCts.CancelAsync();
        }

        // Missing client certificate fails TLS handshake.
        await using GrpcBrokerTransport noCertClient = CreateTransport(server.GrpcAddress, certs.CaCertificate, static _ => { });
        Exception noCertFailure = await Assert.ThrowsAsync<Exception>(
            () => noCertClient.SendAsync(CreateOutgoing(serializer, OrdersEndpoint, [OrdersEventUrn]), ct));
        Assert.IsInstanceOfType<ServiceBrokerException>(noCertFailure);

        // Untrusted CA client certificate -> BrokerAuthenticationException.
        await using GrpcBrokerTransport untrustedClient = CreateTransport(
            server.GrpcAddress,
            certs.CaCertificate,
            opts => opts.UseClientCertificate(certs.UntrustedClientCertificate));
        await Assert.ThrowsExactlyAsync<BrokerAuthenticationException>(
            () => untrustedClient.SendAsync(CreateOutgoing(serializer, OrdersEndpoint, [OrdersEventUrn]), ct));

        // Trusted CA but unmapped client certificate -> BrokerAuthenticationException.
        await using GrpcBrokerTransport unmappedClient = CreateTransport(
            server.GrpcAddress,
            certs.CaCertificate,
            opts => opts.UseClientCertificate(certs.UnmappedClientCertificate));
        await Assert.ThrowsExactlyAsync<BrokerAuthenticationException>(
            () => unmappedClient.SendAsync(CreateOutgoing(serializer, OrdersEndpoint, [OrdersEventUrn]), ct));
    }

    [TestMethod]
    public async Task RequireTlsTrue_RejectsCleartextHttpGrpcCalls()
    {
        CancellationToken ct = TestContext.CancellationToken;
        using var certs = EphemeralCertificateBundle.Create();
        var serializer = new SystemTextJsonMessageSerializer();

        await using E2ESecurityServerHost server = await E2ESecurityServerHost.StartAsync(
            security =>
            {
                security.Grpc.Mode = GrpcAuthMode.ApiKey;
                security.Grpc.RequireTls = true;
                security.Grpc.Tls = new GrpcTlsOptions
                {
                    CertificatePath = certs.ServerPfxPath,
                };
                security.Grpc.ApiKeys =
                [
                    new ApiKeyCredentialOptions
                    {
                        Principal = "svc-orders",
                        KeySha256 = ComputeSha256Hex(ValidApiKey),
                        Enabled = true,
                    },
                ];
                security.Grpc.Policies =
                [
                    new EndpointAclRule
                    {
                        Principal = "svc-orders",
                        AllowSend = [OrdersEndpoint],
                    },
                ];
            },
            ct);

        var cleartextUri = new Uri($"http://127.0.0.1:{server.GrpcAddress.Port}");
        var options = new ServiceBrokerClientOptions
        {
            ServiceAddress = cleartextUri,
            AllowInsecureCredentials = true,
            DefaultRequestTimeout = TimeSpan.FromSeconds(5),
        };
        options.UseApiKey(ValidApiKey);

        await using var cleartextClient = new GrpcBrokerTransport(options);
        Exception failure = await Assert.ThrowsAsync<Exception>(
            () => cleartextClient.SendAsync(CreateOutgoing(serializer, OrdersEndpoint, [OrdersEventUrn]), ct));
        Assert.IsInstanceOfType<ServiceBrokerException>(failure);
    }

    [TestMethod]
    public async Task ConfigureGrpcChannel_CustomSocketsHttpHandler_TakesPrecedenceOverRealTls()
    {
        CancellationToken ct = TestContext.CancellationToken;
        using var certs = EphemeralCertificateBundle.Create();
        var serializer = new SystemTextJsonMessageSerializer();

        await using E2ESecurityServerHost server = await E2ESecurityServerHost.StartAsync(
            security =>
            {
                security.Grpc.Mode = GrpcAuthMode.MutualTls;
                security.Grpc.RequireTls = true;
                security.Grpc.Tls = new GrpcTlsOptions
                {
                    CertificatePath = certs.ServerPfxPath,
                };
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
                    new EndpointAclRule
                    {
                        Principal = MtlsPrincipal,
                        AllowSend = [OrdersEndpoint],
                    },
                ];
            },
            ct);

        int customCallbackInvoked = 0;
        var options = new ServiceBrokerClientOptions
        {
            ServiceAddress = server.GrpcAddress,
            DefaultRequestTimeout = TimeSpan.FromSeconds(5),
            ConfigureGrpcChannel = channelOptions =>
            {
                channelOptions.HttpHandler = new SocketsHttpHandler
                {
                    SslOptions = new SslClientAuthenticationOptions
                    {
                        RemoteCertificateValidationCallback = (_, certificate, _, _) =>
                        {
                            Interlocked.Increment(ref customCallbackInvoked);
                            return certificate is not null
                                && string.Equals(
                                    certificate.GetCertHashString(HashAlgorithmName.SHA256),
                                    certs.ServerCertificate.GetCertHashString(HashAlgorithmName.SHA256),
                                    StringComparison.OrdinalIgnoreCase);
                        },
                    },
                };
                channelOptions.DisposeHttpClient = true;
            },
        };
        options.UseClientCertificate(certs.ValidClientCertificate);

        await using var client = new GrpcBrokerTransport(options);
        await client.SendAsync(CreateOutgoing(serializer, OrdersEndpoint, [OrdersEventUrn]), ct);
        Assert.IsGreaterThan(0, Volatile.Read(ref customCallbackInvoked), "Expected custom SocketsHttpHandler callback to run during real TLS handshake.");
    }

    private static async Task AssertJwtRejectedAsync(
        Uri grpcAddress,
        X509Certificate2 caCert,
        IMessageSerializer serializer,
        string token,
        CancellationToken ct)
    {
        await using GrpcBrokerTransport client = CreateTransport(
            grpcAddress,
            caCert,
            opts => opts.UseBearerTokenProvider(_ => ValueTask.FromResult(token)));

        await Assert.ThrowsExactlyAsync<BrokerAuthenticationException>(
            () => client.SendAsync(CreateOutgoing(serializer, OrdersEndpoint, [OrdersEventUrn]), ct));
    }

    private static GrpcBrokerTransport CreateTransport(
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
                        RemoteCertificateValidationCallback = (_, serverCert, _, _) =>
                            ValidateAgainstCa(serverCert, caCert),
                    },
                };
                channelOptions.DisposeHttpClient = true;
            },
        };
        configure(options);
        return new GrpcBrokerTransport(options);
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

    private static void AssertNoAclLeakage(BrokerAuthorizationException exception)
    {
        string message = exception.Message;
        string serverDetail = exception.InnerException is RpcException rpcEx ? rpcEx.Status.Detail : message;

        Assert.IsFalse(serverDetail.Contains(SecretAdminEndpoint, StringComparison.OrdinalIgnoreCase), $"Server detail leaked target endpoint: {serverDetail}");
        Assert.IsFalse(serverDetail.Contains(AdminEventUrn, StringComparison.OrdinalIgnoreCase), $"Server detail leaked target URN: {serverDetail}");
        Assert.IsFalse(message.Contains("AllowSend", StringComparison.OrdinalIgnoreCase), $"Error leaked ACL rule name: {message}");
        Assert.IsFalse(message.Contains("AllowPublish", StringComparison.OrdinalIgnoreCase), $"Error leaked ACL rule name: {message}");
        Assert.IsFalse(message.Contains("KeySha256", StringComparison.OrdinalIgnoreCase), $"Error leaked key field name: {message}");
        Assert.IsFalse(message.Contains("svc-orders", StringComparison.OrdinalIgnoreCase), $"Error leaked principal name: {message}");
        Assert.IsFalse(message.Contains("svc-disabled", StringComparison.OrdinalIgnoreCase), $"Error leaked principal name: {message}");
    }

    private static string ComputeSha256Hex(string rawKey) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(rawKey)));

    private static string TamperJwtSignature(string jwt)
    {
        string[] parts = jwt.Split('.');
        Assert.AreEqual(3, parts.Length);
        char replacement = parts[2][0] == 'A' ? 'B' : 'A';
        return $"{parts[0]}.{parts[1]}.{replacement}{parts[2][1..]}";
    }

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
            SourceService = "sb://e2e-client",
            DestinationService = string.IsNullOrEmpty(endpointName) ? null : $"sb://{endpointName}",
            SentAt = DateTimeOffset.UtcNow,
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
            Payload = JsonSerializer.SerializeToElement(new { Id = 1 }),
        });

    private static ClientEndpointRegistration CreateEndpointRegistration(string endpointName) =>
        new(
            endpointName,
            ConcurrencyLimit: 1,
            ReceiveBatchSize: 1,
            ReceiveWaitTimeout: TimeSpan.FromSeconds(5),
            EnableNativePoisonMessageHandling: true,
            PoisonRollbackThreshold: 3,
            UnhandledMessagePolicy: UnhandledMessagePolicy.MoveToDeadLetter,
            ExpiredMessagePolicy: ExpiredMessagePolicy.Discard,
            ConsumerBindings: [],
            EndpointConsumeFilterTypes: [],
            ImmediateRetryPolicy: RetryPolicyDefinition.Disabled,
            DelayedRedeliveryPolicy: RetryPolicyDefinition.Disabled);

    private static async Task WaitUntilAsync(
        Func<bool> condition,
        TimeSpan timeout,
        string description,
        CancellationToken ct)
    {
        DateTimeOffset deadline = DateTimeOffset.UtcNow + timeout;
        while (DateTimeOffset.UtcNow < deadline)
        {
            if (condition())
            {
                return;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(25), ct).ConfigureAwait(false);
        }

        Assert.Fail($"Timed out waiting for: {description}.");
    }

    private sealed class EphemeralCertificateBundle : IDisposable
    {
        private readonly string _tempDir;

        private EphemeralCertificateBundle(
            string tempDir,
            string caPemPath,
            string serverPfxPath,
            X509Certificate2 caCertificate,
            X509Certificate2 serverCertificate,
            X509Certificate2 validClientCertificate,
            X509Certificate2 unmappedClientCertificate,
            X509Certificate2 untrustedClientCertificate)
        {
            _tempDir = tempDir;
            CaPemPath = caPemPath;
            ServerPfxPath = serverPfxPath;
            CaCertificate = caCertificate;
            ServerCertificate = serverCertificate;
            ValidClientCertificate = validClientCertificate;
            UnmappedClientCertificate = unmappedClientCertificate;
            UntrustedClientCertificate = untrustedClientCertificate;
        }

        public string CaPemPath { get; }
        public string ServerPfxPath { get; }
        public X509Certificate2 CaCertificate { get; }
        public X509Certificate2 ServerCertificate { get; }
        public X509Certificate2 ValidClientCertificate { get; }
        public X509Certificate2 UnmappedClientCertificate { get; }
        public X509Certificate2 UntrustedClientCertificate { get; }

        public static EphemeralCertificateBundle Create()
        {
            string tempDir = Path.Combine(Path.GetTempPath(), $"sb-sec-e2e-{Guid.NewGuid():N}");
            Directory.CreateDirectory(tempDir);

            try
            {
                using X509Certificate2 trustedCa = CreateCertificateAuthority("CN=ServiceBroker-E2E-Trusted-CA");
                using X509Certificate2 untrustedCa = CreateCertificateAuthority("CN=ServiceBroker-E2E-Untrusted-CA");

                X509Certificate2 caPublic = X509CertificateLoader.LoadCertificate(trustedCa.RawData);
                X509Certificate2 serverCert = CreateSignedCertificate(trustedCa, "localhost", "localhost", isServer: true, IPAddress.Loopback);
                X509Certificate2 validClient = CreateSignedCertificate(trustedCa, "orders-worker", "orders-worker.internal", isServer: false);
                X509Certificate2 unmappedClient = CreateSignedCertificate(trustedCa, "unknown-worker", "unknown-worker.internal", isServer: false);
                X509Certificate2 untrustedClient = CreateSignedCertificate(untrustedCa, "orders-worker", "orders-worker.internal", isServer: false);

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

                return new EphemeralCertificateBundle(
                    tempDir,
                    caPemPath,
                    serverPfxPath,
                    caPublic,
                    serverCert,
                    validClient,
                    unmappedClient,
                    untrustedClient);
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
            ServerCertificate.Dispose();
            ValidClientCertificate.Dispose();
            UnmappedClientCertificate.Dispose();
            UntrustedClientCertificate.Dispose();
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

            DateTimeOffset notBefore = DateTimeOffset.UtcNow.AddDays(-1);
            DateTimeOffset notAfter = DateTimeOffset.UtcNow.AddDays(30);
            using X509Certificate2 created = req.CreateSelfSigned(notBefore, notAfter);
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
                new OidCollection
                {
                    new(isServer ? "1.3.6.1.5.5.7.3.1" : "1.3.6.1.5.5.7.3.2"),
                },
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
            DateTimeOffset notBefore = DateTimeOffset.UtcNow.AddHours(-1);
            DateTimeOffset notAfter = DateTimeOffset.UtcNow.AddDays(7);

            using X509Certificate2 publicCert = req.Create(issuer, notBefore, notAfter, serial);
            using X509Certificate2 withKey = publicCert.CopyWithPrivateKey(rsa);
            return ReimportPkcs12(withKey);
        }

        private static X509Certificate2 ReimportPkcs12(X509Certificate2 certificate)
        {
            byte[] pfxBytes = certificate.Export(X509ContentType.Pkcs12);
            try
            {
                return X509CertificateLoader.LoadPkcs12(
                    pfxBytes,
                    password: null,
                    X509KeyStorageFlags.Exportable);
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

        private EphemeralOidcServer(WebApplication app, RSA signingKey, string issuer)
        {
            _app = app;
            _signingKey = signingKey;
            Issuer = issuer;
        }

        public string Issuer { get; }

        public static async Task<EphemeralOidcServer> StartAsync(CancellationToken ct)
        {
            RSA rsa = RSA.Create(2048);
            RSAParameters pub = rsa.ExportParameters(includePrivateParameters: false);
            string modulus = Base64Url.EncodeToString(pub.Modulus!);
            string exponent = Base64Url.EncodeToString(pub.Exponent!);
            string issuer = string.Empty;

            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.SetMinimumLevel(LogLevel.Error);
            builder.WebHost.ConfigureKestrel(kestrel =>
            {
                kestrel.Listen(IPAddress.Loopback, 0, listen => listen.Protocols = HttpProtocols.Http1);
            });

            WebApplication app = builder.Build();
            app.MapGet("/.well-known/openid-configuration", () => Results.Json(new
            {
                issuer,
                jwks_uri = $"{issuer}/.well-known/jwks.json",
                id_token_signing_alg_values_supported = SupportedJwtAlgorithms,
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

            await app.StartAsync(ct).ConfigureAwait(false);
            IServer server = app.Services.GetRequiredService<IServer>();
            issuer = server.Features.Get<IServerAddressesFeature>()!.Addresses.Single().TrimEnd('/');
            return new EphemeralOidcServer(app, rsa, issuer);
        }

        public string IssueJwt(
            string clientId,
            string issuer,
            string audience,
            DateTimeOffset notBefore,
            DateTimeOffset expires)
        {
            string headerJson = JsonSerializer.Serialize(new { alg = "RS256", typ = "JWT", kid = JwtKeyId });
            string payloadJson = JsonSerializer.Serialize(new
            {
                iss = issuer,
                aud = audience,
                client_id = clientId,
                nbf = notBefore.ToUnixTimeSeconds(),
                exp = expires.ToUnixTimeSeconds(),
                iat = notBefore.ToUnixTimeSeconds(),
            });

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
    }

    private sealed class E2ESecurityServerHost : IAsyncDisposable
    {
        private readonly WebApplication _app;

        private E2ESecurityServerHost(WebApplication app, Uri httpAddress, Uri grpcAddress, ReceivePipelineState receiveState)
        {
            _app = app;
            HttpAddress = httpAddress;
            GrpcAddress = grpcAddress;
            ReceiveState = receiveState;
        }

        public Uri HttpAddress { get; }
        public Uri GrpcAddress { get; }
        public ReceivePipelineState ReceiveState { get; }

        public static async Task<E2ESecurityServerHost> StartAsync(
            Action<BrokerSecurityOptions> configureSecurity,
            CancellationToken ct)
        {
            var previewSecurity = new BrokerSecurityOptions();
            configureSecurity(previewSecurity);

            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.SetMinimumLevel(LogLevel.Warning);

            builder.WebHost.ConfigureKestrel(kestrel =>
            {
                kestrel.Listen(IPAddress.Loopback, 0, static listen => listen.Protocols = HttpProtocols.Http1);
                kestrel.Listen(IPAddress.Loopback, 0, listen =>
                {
                    listen.Protocols = HttpProtocols.Http2;
                    GrpcKestrelTlsConfigurator.Configure(listen, previewSecurity.Grpc);
                });
            });

            builder.Services.AddServiceBrokerService(
                opt =>
                {
                    opt.ConnectionString = "Server=localhost;Database=E2EUnused;Integrated Security=true;TrustServerCertificate=true;";
                    opt.ProvisioningMode = ProvisioningMode.ValidateOnly;
                    opt.Endpoints.Add(new EndpointTopologyDefinition(OrdersEndpoint));
                    opt.Endpoints.Add(new EndpointTopologyDefinition(BillingEndpoint));
                    opt.Endpoints.Add(new EndpointTopologyDefinition(SecretAdminEndpoint));
                },
                mgmt =>
                {
                    mgmt.EnableWebUi = true;
                    mgmt.ReadOnlyMode = false;
                },
                configureSecurity);

            // Replace SQL-backed runtime services with zero-Docker in-memory fakes while preserving
            // real security handlers, interceptor, gRPC service, diagnostics, health checks, and WebUI.
            RemoveHostedService<InitiatorBusCleanerWorker>(builder.Services);
            RemoveHostedService<DelayedRetryWorker>(builder.Services);
            RemoveHostedService<ScheduledMessageWorker>(builder.Services);
            RemoveHostedService<ReplyEndpointManager>(builder.Services);

            builder.Services.Replace(ServiceDescriptor.Singleton<ITopologyStateProvider, FakeTopologyStateProvider>());
            builder.Services.Replace(ServiceDescriptor.Singleton<IBrokerMessageDispatcher, FakeBrokerMessageDispatcher>());
            builder.Services.Replace(ServiceDescriptor.Singleton<IScheduledMessageService, FakeScheduledMessageService>());
            builder.Services.Replace(ServiceDescriptor.Singleton<ISubscriptionRegistry, FakeSubscriptionRegistry>());
            builder.Services.Replace(ServiceDescriptor.Singleton<IRequestCoordinator, FakeRequestCoordinator>());
            builder.Services.Replace(ServiceDescriptor.Singleton<IEndpointReceiveCoordinator, FakeReceiveCoordinator>());
            builder.Services.Replace(ServiceDescriptor.Singleton<IBrokerCatalogStore, FakeBrokerCatalogStore>());
            builder.Services.Replace(ServiceDescriptor.Singleton<IScheduledMessageStore, FakeScheduledMessageStore>());
            builder.Services.Replace(ServiceDescriptor.Singleton<ITemporaryEndpointStore, FakeTemporaryEndpointStore>());
            builder.Services.Replace(ServiceDescriptor.Singleton<IRecurringScheduleStore, FakeRecurringScheduleStore>());

            builder.Services.AddHealthChecks().AddServiceBrokerHealthCheck();

            WebApplication app = builder.Build();
            app.MapServiceBrokerHealthChecks();
            app.MapServiceBrokerGrpc();
            app.MapServiceBrokerManagementApi();
            app.MapServiceBrokerWebUi();

            await app.StartAsync(ct).ConfigureAwait(false);
            IServer server = app.Services.GetRequiredService<IServer>();
            string[] addresses = server.Features.Get<IServerAddressesFeature>()!.Addresses.ToArray();
            Uri httpUri = new(addresses.First(static a => a.StartsWith("http://", StringComparison.OrdinalIgnoreCase)));
            Uri grpcUri = new(addresses.First(static a => a.StartsWith("https://", StringComparison.OrdinalIgnoreCase)));
            ReceivePipelineState receiveState = app.Services.GetRequiredService<ReceivePipelineState>();

            return new E2ESecurityServerHost(app, httpUri, grpcUri, receiveState);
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
                ServiceDescriptor d = services[i];
                if (d.ServiceType == typeof(IHostedService)
                    && (d.ImplementationType == typeof(THostedService) || d.ImplementationFactory?.Method.ReturnType == typeof(THostedService)))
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

        public string ServiceInstanceId { get; } = "e2e-security-node";
        public ITopologyModel CurrentModel { get; }
        public bool IsInitialized => true;

        public Task InitializeAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task<EndpointTopologyModel> RegisterEndpointAsync(
            string endpointName,
            bool enableNativePoisonHandling = true,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(FindEndpoint(endpointName));

        public string ResolveTargetServiceUri(string endpointName) =>
            FindEndpoint(endpointName).ServiceUri;

        public bool TryExtractEndpointName(string serviceUri, [NotNullWhen(true)] out string? endpointName) =>
            TopologyModel.TryExtractEndpointSlugFromServiceUri(serviceUri, out endpointName);

        private EndpointTopologyModel FindEndpoint(string endpointName) =>
            CurrentModel.Endpoints.FirstOrDefault(e => string.Equals(e.EndpointName, endpointName, StringComparison.OrdinalIgnoreCase))
            ?? throw new InvalidOperationException($"Unknown endpoint '{endpointName}'.");
    }

    private sealed class FakeBrokerMessageDispatcher : IBrokerMessageDispatcher
    {
        public Task SendAsync(string endpointName, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task SendBatchAsync(IReadOnlyList<(string EndpointName, ReadOnlyMemory<byte> EnvelopeUtf8Bytes, string? PartitionKey)> messages, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task SendOnTransactionAsync(IBrokerTransactionContext transaction, string targetServiceUri, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task<PublishDispatchResult> PublishAsync(IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(new PublishDispatchResult(1, RoutedToAlternate: false));

        public Task PublishBatchAsync(IReadOnlyList<PublishBatchItem> messages, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task<PublishDispatchResult> PublishOnTransactionAsync(IBrokerTransactionContext transaction, IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(new PublishDispatchResult(1, RoutedToAlternate: false));
    }

    private sealed class FakeScheduledMessageService : IScheduledMessageService
    {
        private readonly ConcurrentDictionary<Guid, bool> _tokens = new();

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
            Task.FromResult<IReadOnlyList<SubscriptionDto>>([]);

        public Task<bool> DeleteSubscriptionAsync(string schemaName, string messageType, string subscriberService, string? bindingKey = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(false);

        public Task<int> DeleteSubscriptionsForServiceAsync(string schemaName, string subscriberService, CancellationToken cancellationToken = default) =>
            Task.FromResult(0);
    }

    private sealed class FakeRequestCoordinator(IMessageSerializer serializer) : IRequestCoordinator
    {
        public string? ReplyQueueName => "q_reply_e2e";
        public string? ReplyServiceUri => "//servicebroker.net/services/reply/e2e";
        public bool IsDynamicReplyEndpoint => false;

        public Task<BrokerRequestResult> SendRequestAsync(
            string? destinationEndpoint,
            ReadOnlyMemory<byte> requestEnvelopeJsonUtf8,
            TimeSpan timeout,
            CancellationToken cancellationToken = default)
        {
            ReadOnlyMemory<byte> replyBytes = CreateEnvelopeBytes(serializer, ["urn:message:orders:order-reply:v1"], destinationEndpoint);
            return Task.FromResult(new BrokerRequestResult(IsFault: false, replyBytes));
        }
    }

    private sealed class FakeReceiveCoordinator(ReceivePipelineState pipelineState) : IEndpointReceiveCoordinator
    {
        public void SetPoisonRollbackThreshold(string endpointName, int threshold) =>
            pipelineState.SetPoisonRollbackThreshold(endpointName, threshold);

        public async Task RunStreamSessionAsync(IConsumeDeliverySession session, CancellationToken callCancellationToken)
        {
            string streamId = Guid.NewGuid().ToString("N");
            BrokerPrincipal principal = session.Init.Principal ?? BrokerPrincipal.Anonymous;
            pipelineState.RegisterConnectedStream(new ConnectedClientStreamDto(
                streamId,
                session.Init.ClientInstanceId,
                session.Init.ApplicationName,
                session.Init.EndpointName,
                session.Init.InitialCredits,
                session.Init.ReceiveBatchSize,
                DateTimeOffset.UtcNow,
                principal.IsAuthenticated ? principal.PrincipalId : null,
                principal.IsAuthenticated ? principal.AuthenticationScheme : null));

            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, callCancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (callCancellationToken.IsCancellationRequested)
            {
                // Expected stream shutdown.
            }
            finally
            {
                pipelineState.UnregisterConnectedStream(streamId);
            }
        }
    }

    private sealed class FakeBrokerCatalogStore : IBrokerCatalogStore
    {
        public string TargetDescription => "in-memory-e2e";

        public Task<BrokerDiagnosticsCatalogSnapshot> ReadDiagnosticsSnapshotAsync(
            string schemaName,
            int maxTransmissionQueueErrors,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(new BrokerDiagnosticsCatalogSnapshot(
                IsBrokerEnabled: true,
                QueueStats: new Dictionary<string, (bool IsReceiveEnabled, long RowCount)>(StringComparer.OrdinalIgnoreCase),
                QueueServiceUris: new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
                ConversationStates: [],
                TransmissionErrors: []));

        public Task<BrokerReadinessCatalogSnapshot> ReadReadinessSnapshotAsync(
            string schemaName,
            bool checkTransmissionQueue,
            bool checkDeadLetterDepth,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(new BrokerReadinessCatalogSnapshot(
                IsBrokerEnabled: true,
                QueueStatuses: new Dictionary<string, bool>(StringComparer.OrdinalIgnoreCase),
                TransmissionQueueStats: (0, 0),
                DeadLetterQueueDepth: 0));
    }

    private sealed class FakeScheduledMessageStore : IScheduledMessageStore
    {
        public Task InsertAsync(IBrokerTransactionContext transaction, string schemaName, Guid tokenId, Guid conversationHandle, ScheduledMessageOperationKind operationKind, string? targetEndpoint, string? partitionKey, IReadOnlyList<string>? messageTypes, ReadOnlyMemory<byte> envelopeJsonUtf8, DateTime scheduledEnqueueTimeUtc, DateTime createdAtUtc, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task<ScheduledMessageEntry?> ClaimForDispatchAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, bool deleteOnCompletion, DateTime dispatchedAtUtc, CancellationToken cancellationToken = default) =>
            Task.FromResult<ScheduledMessageEntry?>(null);

        public Task<Guid?> CancelAsync(IBrokerTransactionContext transaction, string schemaName, Guid tokenId, bool deleteOnCompletion, CancellationToken cancellationToken = default) =>
            Task.FromResult<Guid?>(null);

        public Task<IReadOnlyList<ScheduledMessageRecord>> ListPendingAsync(string schemaName, int maxCount, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<ScheduledMessageRecord>>([]);

        public Task<long> CountPendingAsync(string schemaName, CancellationToken cancellationToken = default) =>
            Task.FromResult(0L);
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
