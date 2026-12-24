using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Security.Claims;
using System.Security.Cryptography;
using System.Text;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Management;
using ServiceBroker.Net.Service.Security;

namespace ServiceBroker.Net.Tests.Unit;

[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class GrpcSecurityAclAndValidationTests
{
    [TestMethod]
    [DataRow("", "", StringComparison.Ordinal, true)]
    [DataRow("", "a", StringComparison.Ordinal, false)]
    [DataRow("*", "", StringComparison.Ordinal, true)]
    [DataRow("*", "orders", StringComparison.OrdinalIgnoreCase, true)]
    [DataRow("**", "orders-v1", StringComparison.OrdinalIgnoreCase, true)]
    [DataRow("orders", "orders", StringComparison.OrdinalIgnoreCase, true)]
    [DataRow("orders", "ORDERS", StringComparison.OrdinalIgnoreCase, true)]
    [DataRow("orders", "ORDERS", StringComparison.Ordinal, false)]
    [DataRow("orders-*", "orders-west", StringComparison.OrdinalIgnoreCase, true)]
    [DataRow("orders-*", "orders-", StringComparison.OrdinalIgnoreCase, true)]
    [DataRow("orders-*", "billing-west", StringComparison.OrdinalIgnoreCase, false)]
    [DataRow("order?", "orders", StringComparison.OrdinalIgnoreCase, true)]
    [DataRow("order?", "order", StringComparison.OrdinalIgnoreCase, false)]
    [DataRow("order?", "orderss", StringComparison.OrdinalIgnoreCase, false)]
    [DataRow("urn:message:orders:*", "urn:message:orders:OrderCreated", StringComparison.Ordinal, true)]
    [DataRow("urn:message:orders:*", "urn:message:Orders:OrderCreated", StringComparison.Ordinal, false)]
    [DataRow("a*b*c", "axxxbyyyczzz", StringComparison.Ordinal, false)]
    [DataRow("a*b*c", "axxxbyyyc", StringComparison.Ordinal, true)]
    public void GlobPatternMatcher_IsMatch_HandlesWildcardsEmptyAndCaseSensitivity(
        string pattern,
        string value,
        StringComparison comparison,
        bool expected)
    {
        bool actual = GlobPatternMatcher.IsMatch(pattern.AsSpan(), value.AsSpan(), comparison);

        Assert.AreEqual(expected, actual);
    }

    [TestMethod]
    public void GlobPatternMatcher_IsMatch_CompletesImmediatelyOnPathologicalInput()
    {
        string pattern = string.Concat(Enumerable.Repeat("*a", 40)) + "*b";
        string value = new string('a', 4000) + "c";

        var stopwatch = Stopwatch.StartNew();
        bool matched = GlobPatternMatcher.IsMatch(pattern.AsSpan(), value.AsSpan(), StringComparison.Ordinal);
        stopwatch.Stop();

        Assert.IsFalse(matched);
        Assert.IsLessThan(1000, stopwatch.ElapsedMilliseconds, $"Glob matching took unexpectedly long: {stopwatch.ElapsedMilliseconds} ms.");
    }

    [TestMethod]
    public void ApiKeyHashVerifier_TryVerify_SupportsLowercaseUppercaseLastKeyAndRejectsInvalidOrDisabled()
    {
        const string firstKey = "secret-key-alpha";
        const string secondKey = "secret-key-beta";
        const string disabledKey = "secret-key-disabled";
        string firstHashLower = ComputeSha256HexLower(firstKey);
        string secondHashUpper = ComputeSha256HexLower(secondKey).ToUpperInvariant();
        string disabledHash = ComputeSha256HexLower(disabledKey);

        List<ApiKeyCredentialOptions> keys =
        [
            new() { Principal = "invalid-len", KeySha256 = "abcd", Enabled = true },
            new() { Principal = "invalid-chars", KeySha256 = new string('z', 64), Enabled = true },
            new() { Principal = "disabled-app", KeySha256 = disabledHash, Enabled = false },
            new() { Principal = "alpha-app", KeySha256 = firstHashLower, Enabled = true },
            new() { Principal = "beta-app", KeySha256 = secondHashUpper, Roles = ["worker"], Enabled = true },
        ];

        Assert.IsTrue(ApiKeyHashVerifier.TryVerify(firstKey, keys, out ApiKeyCredentialOptions? alphaMatch));
        Assert.AreEqual("alpha-app", alphaMatch?.Principal);

        Assert.IsTrue(ApiKeyHashVerifier.TryVerify(secondKey, keys, out ApiKeyCredentialOptions? betaMatch));
        Assert.AreEqual("beta-app", betaMatch?.Principal);

        Assert.IsFalse(ApiKeyHashVerifier.TryVerify(disabledKey, keys, out ApiKeyCredentialOptions? disabledMatch));
        Assert.IsNull(disabledMatch);

        Assert.IsFalse(ApiKeyHashVerifier.TryVerify("unknown-key", keys, out ApiKeyCredentialOptions? unknownMatch));
        Assert.IsNull(unknownMatch);

        Assert.IsFalse(ApiKeyHashVerifier.TryVerify(string.Empty, keys, out _));
        Assert.IsFalse(ApiKeyHashVerifier.TryVerify(null, keys, out _));

        Span<byte> dest = stackalloc byte[SHA256.HashSizeInBytes];
        Assert.IsTrue(ApiKeyHashVerifier.TryParseSha256Hex(firstHashLower, dest));
        Assert.IsTrue(ApiKeyHashVerifier.TryParseSha256Hex(secondHashUpper, dest));
        Assert.IsFalse(ApiKeyHashVerifier.TryParseSha256Hex(firstHashLower[..63], dest));
        Assert.IsFalse(ApiKeyHashVerifier.TryParseSha256Hex(firstHashLower + "0", dest));
        Assert.IsFalse(ApiKeyHashVerifier.TryParseSha256Hex(firstHashLower[..63] + "g", dest));
        Assert.IsFalse(ApiKeyHashVerifier.TryParseSha256Hex(firstHashLower, dest[..16]));
    }

    [TestMethod]
    public void EndpointAclEvaluator_AnonymousMode_AllowsAllOperationsAndHasAnyAllowRule()
    {
        var evaluator = CreateEvaluator(new GrpcSecurityOptions { Mode = GrpcAuthMode.None });

        foreach (BrokerAclOperation operation in Enum.GetValues<BrokerAclOperation>())
        {
            AclEvaluationResult result = evaluator.Evaluate(BrokerPrincipal.Anonymous, operation, target: null);
            Assert.IsTrue(result.IsAllowed, $"Expected Anonymous mode to allow {operation}.");
            Assert.IsTrue(evaluator.HasAnyAllowRule(BrokerPrincipal.Anonymous, operation));
        }
    }

    [TestMethod]
    [DataRow(GrpcAuthMode.ApiKey)]
    [DataRow(GrpcAuthMode.JwtBearer)]
    [DataRow(GrpcAuthMode.MutualTls)]
    public void EndpointAclEvaluator_AuthenticatedModes_DenyByDefaultAndRejectUnauthenticated(GrpcAuthMode mode)
    {
        var evaluator = CreateEvaluator(new GrpcSecurityOptions { Mode = mode });
        var principal = CreatePrincipal("orders-app");

        Assert.IsFalse(evaluator.Evaluate(BrokerPrincipal.Anonymous, BrokerAclOperation.Send, "orders").IsAllowed);
        Assert.IsFalse(evaluator.HasAnyAllowRule(BrokerPrincipal.Anonymous, BrokerAclOperation.Send));

        foreach (BrokerAclOperation operation in Enum.GetValues<BrokerAclOperation>())
        {
            Assert.IsFalse(evaluator.Evaluate(principal, operation, "orders").IsAllowed);
            Assert.IsFalse(evaluator.HasAnyAllowRule(principal, operation));
        }
    }

    [TestMethod]
    public void EndpointAclEvaluator_SupportsAdditivePrincipalRoleWildcardAndAllEightOperations()
    {
        var evaluator = CreateEvaluator(new GrpcSecurityOptions
        {
            Mode = GrpcAuthMode.JwtBearer,
            ImplicitRegisterEndpointForConsumers = true,
            Policies =
            [
                new EndpointAclRule
                {
                    Principal = "orders-api",
                    AllowSend = ["orders", "payments-*"],
                    AllowScheduleSend = ["orders"],
                },
                new EndpointAclRule
                {
                    Role = "Publisher",
                    AllowPublish = ["urn:message:orders:*"],
                    AllowSchedulePublish = ["urn:message:orders:Scheduled*"],
                },
                new EndpointAclRule
                {
                    Principal = "*",
                    AllowConsume = ["shared-events"],
                    AllowRequest = ["lookup-*"],
                },
                new EndpointAclRule
                {
                    Principal = "ORDERS-API",
                    AllowCancelSchedule = true,
                },
            ],
        });

        // Use Ordinal comparer to verify case-insensitive role matching regardless of caller's HashSet comparer.
        var principal = new BrokerPrincipal(
            IsAuthenticated: true,
            PrincipalId: "orders-api",
            AuthenticationScheme: "ServiceBrokerGrpcJwtBearer",
            Roles: new HashSet<string>(["publisher"], StringComparer.Ordinal));

        Assert.IsTrue(evaluator.Evaluate(principal, BrokerAclOperation.Send, "ORDERS").IsAllowed);
        Assert.IsTrue(evaluator.Evaluate(principal, BrokerAclOperation.Send, "payments-eu").IsAllowed);
        Assert.IsFalse(evaluator.Evaluate(principal, BrokerAclOperation.Send, "billing").IsAllowed);

        Assert.IsTrue(evaluator.Evaluate(principal, BrokerAclOperation.Publish, "urn:message:orders:OrderCreated").IsAllowed);
        Assert.IsFalse(evaluator.Evaluate(principal, BrokerAclOperation.Publish, "urn:message:Orders:OrderCreated").IsAllowed);

        Assert.IsTrue(evaluator.Evaluate(principal, BrokerAclOperation.Consume, "SHARED-EVENTS").IsAllowed);
        Assert.IsFalse(evaluator.Evaluate(principal, BrokerAclOperation.Consume, "orders").IsAllowed);

        Assert.IsTrue(evaluator.Evaluate(principal, BrokerAclOperation.Request, "lookup-zip").IsAllowed);
        Assert.IsFalse(evaluator.Evaluate(principal, BrokerAclOperation.Request, "admin").IsAllowed);

        Assert.IsTrue(evaluator.Evaluate(principal, BrokerAclOperation.RegisterEndpoint, "shared-events").IsAllowed);
        Assert.IsFalse(evaluator.Evaluate(principal, BrokerAclOperation.RegisterEndpoint, "orders").IsAllowed);

        Assert.IsTrue(evaluator.Evaluate(principal, BrokerAclOperation.ScheduleSend, "orders").IsAllowed);
        Assert.IsFalse(evaluator.Evaluate(principal, BrokerAclOperation.ScheduleSend, "payments-eu").IsAllowed);

        Assert.IsTrue(evaluator.Evaluate(principal, BrokerAclOperation.SchedulePublish, "urn:message:orders:ScheduledReminder").IsAllowed);
        Assert.IsFalse(evaluator.Evaluate(principal, BrokerAclOperation.SchedulePublish, "urn:message:orders:OrderCreated").IsAllowed);

        Assert.IsTrue(evaluator.Evaluate(principal, BrokerAclOperation.CancelSchedule, target: null).IsAllowed);

        Assert.IsFalse(evaluator.Evaluate(principal, BrokerAclOperation.Send, target: "   ").IsAllowed);
        Assert.IsTrue(evaluator.HasAnyAllowRule(principal, BrokerAclOperation.Request));
        Assert.IsTrue(evaluator.HasAnyAllowRule(principal, BrokerAclOperation.CancelSchedule));

        var restricted = CreatePrincipal("other-service");
        Assert.IsFalse(evaluator.Evaluate(restricted, BrokerAclOperation.CancelSchedule, target: null).IsAllowed);
        Assert.IsFalse(evaluator.HasAnyAllowRule(restricted, BrokerAclOperation.CancelSchedule));
    }

    [TestMethod]
    public void EndpointAclEvaluator_ImplicitRegisterEndpointForConsumers_FalseRequiresExplicitGrant()
    {
        var evaluator = CreateEvaluator(new GrpcSecurityOptions
        {
            Mode = GrpcAuthMode.ApiKey,
            ImplicitRegisterEndpointForConsumers = false,
            Policies =
            [
                new EndpointAclRule
                {
                    Principal = "worker-a",
                    AllowConsume = ["orders"],
                },
                new EndpointAclRule
                {
                    Principal = "worker-b",
                    AllowConsume = ["orders"],
                    AllowRegisterEndpoint = ["orders"],
                },
            ],
        });

        var workerA = CreatePrincipal("worker-a");
        var workerB = CreatePrincipal("worker-b");

        Assert.IsFalse(evaluator.Evaluate(workerA, BrokerAclOperation.RegisterEndpoint, "orders").IsAllowed);
        Assert.IsFalse(evaluator.HasAnyAllowRule(workerA, BrokerAclOperation.RegisterEndpoint));

        Assert.IsTrue(evaluator.Evaluate(workerB, BrokerAclOperation.RegisterEndpoint, "orders").IsAllowed);
        Assert.IsTrue(evaluator.HasAnyAllowRule(workerB, BrokerAclOperation.RegisterEndpoint));
    }

    [TestMethod]
    public void BrokerAuthorizer_DenialLogsEvent6005RecordsMetricAndThrowsGenericMessage()
    {
        var evaluator = CreateEvaluator(new GrpcSecurityOptions
        {
            Mode = GrpcAuthMode.ApiKey,
            Policies =
            [
                new EndpointAclRule
                {
                    Principal = "orders-api",
                    AllowSend = ["secret-internal-queue"],
                },
            ],
        });
        var logger = new CapturingLogger<BrokerAuthorizer>();
        var authorizer = new BrokerAuthorizer(evaluator, logger);
        var principal = CreatePrincipal("orders-api", "ServiceBrokerGrpcApiKey");

        long deniedCount = 0;
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, meterListener) =>
        {
            if (instrument.Meter.Name == ServiceBrokerMetrics.MeterName
                && instrument.Name == "servicebroker.authz.denied")
            {
                meterListener.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((_, measurement, tags, _) =>
        {
            string? op = null;
            string? scheme = null;
            foreach (KeyValuePair<string, object?> tag in tags)
            {
                if (tag.Key == ServiceBrokerDiagnostics.Tags.ServiceBrokerAclOperation)
                {
                    op = tag.Value?.ToString();
                }
                else if (tag.Key == ServiceBrokerDiagnostics.Tags.ServiceBrokerAuthScheme)
                {
                    scheme = tag.Value?.ToString();
                }
            }

            if (op == nameof(BrokerAclOperation.Send) && scheme == "ServiceBrokerGrpcApiKey")
            {
                deniedCount += measurement;
            }
        });
        listener.Start();

        BrokerAuthorizationException ex = Assert.ThrowsExactly<BrokerAuthorizationException>(() =>
            authorizer.Authorize(principal, BrokerAclOperation.Send, "billing"));

        Assert.AreEqual("Permission denied for requested broker operation.", ex.Message);
        Assert.IsFalse(ex.Message.Contains("secret-internal-queue", StringComparison.Ordinal));
        Assert.IsGreaterThanOrEqualTo(1L, deniedCount);

        Assert.HasCount(1, logger.Entries);
        Assert.AreEqual(ServiceBrokerLogEventIds.GrpcAuthorizationDenied, logger.Entries[0].EventId.Id);
        Assert.AreEqual(LogLevel.Warning, logger.Entries[0].Level);
        Assert.IsFalse(logger.Entries[0].Message.Contains("secret-internal-queue", StringComparison.Ordinal));

        Assert.ThrowsExactly<BrokerAuthorizationException>(() =>
            authorizer.AuthorizeAllMessageTypes(principal, BrokerAclOperation.Publish, []));
        Assert.ThrowsExactly<BrokerAuthorizationException>(() =>
            authorizer.AuthorizeAllMessageTypes(principal, BrokerAclOperation.Publish, ["urn:message:orders:A", "urn:message:admin:B"]));
    }

    [TestMethod]
    public void BrokerPrincipalResolver_ResolvesClaimPrecedenceRolesAndSpaceDelimitedScopes()
    {
        var resolver = new BrokerPrincipalResolver(Options.Create(new BrokerSecurityOptions
        {
            Grpc = new GrpcSecurityOptions
            {
                Mode = GrpcAuthMode.JwtBearer,
                JwtBearer = new JwtBearerSecurityOptions(),
            },
        }));

        Assert.AreSame(BrokerPrincipal.Anonymous, resolver.Resolve(null));
        Assert.AreSame(BrokerPrincipal.Anonymous, resolver.Resolve(new ClaimsPrincipal(new ClaimsIdentity())));
        Assert.AreSame(BrokerPrincipal.Anonymous, resolver.Resolve(new ClaimsPrincipal(new ClaimsIdentity([], "TestScheme"))));

        var allClaims = new ClaimsIdentity(
            [
                new Claim("sub", "user-sub"),
                new Claim("azp", "azp-app"),
                new Claim("client_id", "client-app"),
                new Claim("role", "worker"),
                new Claim(ClaimTypes.Role, "reader"),
                new Claim("scope", "orders.send  orders.consume   "),
            ],
            "ServiceBrokerGrpcJwtBearer");
        BrokerPrincipal resolvedClient = resolver.Resolve(new ClaimsPrincipal(allClaims));
        Assert.IsTrue(resolvedClient.IsAuthenticated);
        Assert.AreEqual("client-app", resolvedClient.PrincipalId);
        Assert.AreEqual("ServiceBrokerGrpcJwtBearer", resolvedClient.AuthenticationScheme);
        Assert.IsTrue(resolvedClient.Roles.Contains("worker"));
        Assert.IsTrue(resolvedClient.Roles.Contains("reader"));
        Assert.IsTrue(resolvedClient.Roles.Contains("orders.send"));
        Assert.IsTrue(resolvedClient.Roles.Contains("orders.consume"));

        var azpFallback = new ClaimsIdentity([new Claim("sub", "user-sub"), new Claim("azp", "azp-app")], "Bearer");
        Assert.AreEqual("azp-app", resolver.Resolve(new ClaimsPrincipal(azpFallback)).PrincipalId);

        var subFallback = new ClaimsIdentity([new Claim("sub", "user-sub")], "Bearer");
        Assert.AreEqual("user-sub", resolver.Resolve(new ClaimsPrincipal(subFallback)).PrincipalId);

        var apiKeyFallback = new ClaimsIdentity([new Claim(ClaimTypes.NameIdentifier, "billing-worker")], "ServiceBrokerGrpcApiKey");
        BrokerPrincipal apiKeyPrincipal = resolver.Resolve(new ClaimsPrincipal(apiKeyFallback));
        Assert.AreEqual("billing-worker", apiKeyPrincipal.PrincipalId);
        Assert.AreEqual("ServiceBrokerGrpcApiKey", apiKeyPrincipal.AuthenticationScheme);
    }

    [TestMethod]
    public void BrokerSecurityOptionsValidator_ValidatesAllModesAndNeverLeaksSecrets()
    {
        var validator = new BrokerSecurityOptionsValidator();
        string tempDir = Path.Combine(Path.GetTempPath(), $"sb-sec-tests-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);
        string certPath = Path.Combine(tempDir, "server.pfx");
        string keyPath = Path.Combine(tempDir, "server.key");
        string caPath = Path.Combine(tempDir, "ca.pem");
        File.WriteAllText(certPath, "stub");
        File.WriteAllText(keyPath, "stub");
        File.WriteAllText(caPath, "stub");

        try
        {
            // Valid None mode
            Assert.IsTrue(validator.Validate(null, new BrokerSecurityOptions()).Succeeded);

            // Undefined enum
            Assert.IsTrue(validator.Validate(null, new BrokerSecurityOptions
            {
                Grpc = new GrpcSecurityOptions { Mode = (GrpcAuthMode)999 },
            }).Failed);

            // Missing TLS files & password never leaked
            ValidateOptionsResult missingTlsResult = validator.Validate(null, new BrokerSecurityOptions
            {
                Grpc = new GrpcSecurityOptions
                {
                    Tls = new GrpcTlsOptions
                    {
                        CertificatePath = Path.Combine(tempDir, "missing.pfx"),
                        CertificateKeyPath = Path.Combine(tempDir, "missing.key"),
                        CertificatePassword = "super-secret-cert-password",
                    },
                },
            });
            Assert.IsTrue(missingTlsResult.Failed);
            Assert.IsFalse(missingTlsResult.FailureMessage!.Contains("super-secret-cert-password", StringComparison.Ordinal));

            // ApiKey mode: RequireTls without Tls, missing enabled key, invalid hash not leaked
            const string badHash = "not-a-valid-sha256-hash-secret-value";
            ValidateOptionsResult badApiKey = validator.Validate(null, new BrokerSecurityOptions
            {
                Grpc = new GrpcSecurityOptions
                {
                    Mode = GrpcAuthMode.ApiKey,
                    RequireTls = true,
                    ApiKeys = [new ApiKeyCredentialOptions { Principal = "", KeySha256 = badHash, Enabled = false }],
                },
            });
            Assert.IsTrue(badApiKey.Failed);
            Assert.IsFalse(badApiKey.FailureMessage!.Contains(badHash, StringComparison.Ordinal));

            // ApiKey mode: valid
            string validHash = ComputeSha256HexLower("top-secret-api-key");
            Assert.IsTrue(validator.Validate(null, new BrokerSecurityOptions
            {
                Grpc = new GrpcSecurityOptions
                {
                    Mode = GrpcAuthMode.ApiKey,
                    RequireTls = true,
                    Tls = new GrpcTlsOptions { CertificatePath = certPath, CertificateKeyPath = keyPath },
                    ApiKeys = [new ApiKeyCredentialOptions { Principal = "billing", KeySha256 = validHash }],
                },
            }).Succeeded);

            // JwtBearer mode: missing section, RequireTls without Tls, invalid fields
            Assert.IsTrue(validator.Validate(null, new BrokerSecurityOptions
            {
                Grpc = new GrpcSecurityOptions { Mode = GrpcAuthMode.JwtBearer, RequireTls = true },
            }).Failed);

            Assert.IsTrue(validator.Validate(null, new BrokerSecurityOptions
            {
                Grpc = new GrpcSecurityOptions
                {
                    Mode = GrpcAuthMode.JwtBearer,
                    JwtBearer = new JwtBearerSecurityOptions
                    {
                        Authority = "not-a-uri",
                        Audience = "",
                        PrincipalClaimTypes = [],
                    },
                },
            }).Failed);

            // JwtBearer mode: valid
            Assert.IsTrue(validator.Validate(null, new BrokerSecurityOptions
            {
                Grpc = new GrpcSecurityOptions
                {
                    Mode = GrpcAuthMode.JwtBearer,
                    JwtBearer = new JwtBearerSecurityOptions
                    {
                        Authority = "https://idp.example.com",
                        Audience = "servicebroker-api",
                    },
                },
            }).Succeeded);

            // MutualTls mode: missing Tls/MutualTls/selectors/CA
            Assert.IsTrue(validator.Validate(null, new BrokerSecurityOptions
            {
                Grpc = new GrpcSecurityOptions { Mode = GrpcAuthMode.MutualTls },
            }).Failed);

            Assert.IsTrue(validator.Validate(null, new BrokerSecurityOptions
            {
                Grpc = new GrpcSecurityOptions
                {
                    Mode = GrpcAuthMode.MutualTls,
                    Tls = new GrpcTlsOptions { CertificatePath = certPath },
                    MutualTls = new MutualTlsSecurityOptions
                    {
                        TrustedCaCertificatePaths = [Path.Combine(tempDir, "missing-ca.pem")],
                        ClientCertificateMappings = [new ClientCertificatePrincipalMapping { Principal = "" }],
                    },
                },
            }).Failed);

            // MutualTls mode: valid
            Assert.IsTrue(validator.Validate(null, new BrokerSecurityOptions
            {
                Grpc = new GrpcSecurityOptions
                {
                    Mode = GrpcAuthMode.MutualTls,
                    Tls = new GrpcTlsOptions { CertificatePath = certPath },
                    MutualTls = new MutualTlsSecurityOptions
                    {
                        TrustedCaCertificatePaths = [caPath],
                        ClientCertificateMappings =
                        [
                            new ClientCertificatePrincipalMapping
                            {
                                Principal = "orders-worker",
                                SanDnsName = "orders-worker.internal",
                            },
                        ],
                    },
                },
            }).Succeeded);

            // Policies: empty Principal/Role and whitespace patterns rejected
            Assert.IsTrue(validator.Validate(null, new BrokerSecurityOptions
            {
                Grpc = new GrpcSecurityOptions
                {
                    Policies =
                    [
                        new EndpointAclRule { AllowSend = ["   "] },
                    ],
                },
            }).Failed);
        }
        finally
        {
            Directory.Delete(tempDir, recursive: true);
        }
    }

    [TestMethod]
    public void ManagementHeaderSanitizer_DelegatesToSensitiveDataRedactorAndIncludesFaultStackTrace()
    {
        Assert.IsTrue(ManagementHeaderSanitizer.IsSensitiveHeaderKey("x-sb-api-key"));
        Assert.IsTrue(ManagementHeaderSanitizer.IsSensitiveHeaderKey("authorization"));
        Assert.IsTrue(ManagementHeaderSanitizer.IsSensitiveHeaderKey("x-custom-apikey"));
        Assert.IsTrue(ManagementHeaderSanitizer.IsSensitiveHeaderKey(ServiceBrokerHeaders.FaultStackTrace));
        Assert.IsFalse(ManagementHeaderSanitizer.IsSensitiveHeaderKey("x-correlation-id"));
    }

    private static EndpointAclEvaluator CreateEvaluator(GrpcSecurityOptions grpcOptions) =>
        new(Options.Create(new BrokerSecurityOptions { Grpc = grpcOptions }));

    private static BrokerPrincipal CreatePrincipal(string principalId, string scheme = "ServiceBrokerGrpcApiKey", params string[] roles) =>
        new(
            IsAuthenticated: true,
            PrincipalId: principalId,
            AuthenticationScheme: scheme,
            Roles: new HashSet<string>(roles, StringComparer.OrdinalIgnoreCase));

    private static string ComputeSha256HexLower(string input) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(input)));

    private sealed class CapturingLogger<T> : ILogger<T>
    {
        public List<(LogLevel Level, EventId EventId, string Message)> Entries { get; } = [];

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter) =>
            Entries.Add((logLevel, eventId, formatter(state, exception)));
    }
}
