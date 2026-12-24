using System.Diagnostics.Metrics;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Security;

namespace ServiceBroker.Net.Tests.Unit;

[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class SecurityAbstractionsAndRedactionTests
{
    [TestMethod]
    public void SecurityExceptions_InheritServiceBrokerExceptionAndPreserveMessageAndInnerException()
    {
        var inner = new InvalidOperationException("inner failure");

        var authEx = new BrokerAuthenticationException("Authentication failed.", inner);
        var authzEx = new BrokerAuthorizationException("Authorization denied.", inner);

        Assert.IsInstanceOfType<ServiceBrokerException>(authEx);
        Assert.AreEqual("Authentication failed.", authEx.Message);
        Assert.AreSame(inner, authEx.InnerException);

        Assert.IsInstanceOfType<ServiceBrokerException>(authzEx);
        Assert.AreEqual("Authorization denied.", authzEx.Message);
        Assert.AreSame(inner, authzEx.InnerException);

        Assert.ThrowsExactly<ArgumentException>(() => new BrokerAuthenticationException("   "));
        Assert.ThrowsExactly<ArgumentException>(() => new BrokerAuthorizationException(string.Empty));
    }

    [TestMethod]
    public void BrokerSecurityHeaders_ExposeCanonicalHttp2SafeValues()
    {
        Assert.AreEqual("x-sb-api-key", BrokerSecurityHeaders.ApiKeyHeaderName);
        Assert.AreEqual("x-api-key", BrokerSecurityHeaders.ManagementApiKeyHeaderName);
        Assert.AreEqual("authorization", BrokerSecurityHeaders.AuthorizationHeaderName);
        Assert.AreEqual("Bearer ", BrokerSecurityHeaders.BearerSchemePrefix);

        Assert.AreEqual(BrokerSecurityHeaders.ApiKeyHeaderName, BrokerSecurityHeaders.ApiKeyHeaderName.ToLowerInvariant());
        Assert.AreEqual(BrokerSecurityHeaders.ManagementApiKeyHeaderName, BrokerSecurityHeaders.ManagementApiKeyHeaderName.ToLowerInvariant());
        Assert.AreEqual(BrokerSecurityHeaders.AuthorizationHeaderName, BrokerSecurityHeaders.AuthorizationHeaderName.ToLowerInvariant());
    }

    [TestMethod]
    public void ConnectedClientStreamDto_DefaultsPrincipalFieldsToNullAndSupportsPopulatedValues()
    {
        var connectedAt = new DateTimeOffset(2026, 12, 24, 10, 0, 0, TimeSpan.Zero);

        var anonymous = new ConnectedClientStreamDto(
            "stream-1",
            "client-1",
            "orders-app",
            "orders",
            10,
            5,
            connectedAt);

        Assert.IsNull(anonymous.PrincipalId);
        Assert.IsNull(anonymous.AuthenticationScheme);

        var authenticated = new ConnectedClientStreamDto(
            "stream-2",
            "client-2",
            "billing-app",
            "billing",
            20,
            10,
            connectedAt,
            PrincipalId: "billing-worker",
            AuthenticationScheme: "ServiceBrokerGrpcApiKey");

        Assert.AreEqual("billing-worker", authenticated.PrincipalId);
        Assert.AreEqual("ServiceBrokerGrpcApiKey", authenticated.AuthenticationScheme);
    }

    [TestMethod]
    [DataRow("authorization", true)]
    [DataRow("Authorization", true)]
    [DataRow("PROXY-AUTHORIZATION", true)]
    [DataRow("cookie", true)]
    [DataRow("set-cookie", true)]
    [DataRow("x-sb-api-key", true)]
    [DataRow("X-Sb-Api-Key", true)]
    [DataRow("x-api-key", true)]
    [DataRow("api-key", true)]
    [DataRow("x-auth-token", true)]
    [DataRow("x-access-token", true)]
    [DataRow("x-custom-secret-header", true)]
    [DataRow("db-password", true)]
    [DataRow("x-session-token", true)]
    [DataRow("x-service-api-key", true)]
    [DataRow("x-tenant-apikey", true)]
    [DataRow("content-type", false)]
    [DataRow("traceparent", false)]
    [DataRow("tracestate", false)]
    [DataRow("x-correlation-id", false)]
    [DataRow(null, false)]
    [DataRow("", false)]
    [DataRow("   ", false)]
    public void SensitiveDataRedactor_IsSensitiveHeaderName_ClassifiesHeadersAccurately(string? headerName, bool expected)
    {
        bool actual = SensitiveDataRedactor.IsSensitiveHeaderName(headerName);

        Assert.AreEqual(expected, actual);
    }

    [TestMethod]
    public void SensitiveDataRedactor_ScrubSecrets_RedactsHeadersJsonJwtAndPreservesExistingPatterns()
    {
        const string jwt = "eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiJvcmRlcnMtYXBpIn0.SflKxwRJSMeKKF2QT4fwpMeJf36POk6yJV_adQssw5c";

        string colonSbKey = SensitiveDataRedactor.ScrubSecrets("x-sb-api-key: super-secret-key-1");
        Assert.AreEqual("x-sb-api-key: [REDACTED]", colonSbKey);

        string equalsSbKey = SensitiveDataRedactor.ScrubSecrets("x-sb-api-key=super-secret-key-2;endpoint=orders");
        Assert.AreEqual("x-sb-api-key=[REDACTED];endpoint=orders", equalsSbKey);

        string colonApiKey = SensitiveDataRedactor.ScrubSecrets("x-api-key: mgmt-secret-3");
        Assert.AreEqual("x-api-key: [REDACTED]", colonApiKey);

        string colonGenericApiKey = SensitiveDataRedactor.ScrubSecrets("api-key: generic-secret-4");
        Assert.AreEqual("api-key: [REDACTED]", colonGenericApiKey);

        string proxyAuthOpaque = SensitiveDataRedactor.ScrubSecrets("proxy-authorization: opaque-proxy-secret");
        Assert.AreEqual("proxy-authorization: [REDACTED]", proxyAuthOpaque);

        string authBearerJwt = SensitiveDataRedactor.ScrubSecrets($"authorization: Bearer {jwt}");
        Assert.DoesNotContain(jwt, authBearerJwt, StringComparison.Ordinal);
        Assert.AreEqual("authorization: Bearer [REDACTED]", authBearerJwt);

        string authEqualsBearerJwt = SensitiveDataRedactor.ScrubSecrets($"authorization=Bearer {jwt}");
        Assert.DoesNotContain(jwt, authEqualsBearerJwt, StringComparison.Ordinal);
        Assert.AreEqual("authorization=Bearer [REDACTED]", authEqualsBearerJwt);

        string authBasic = SensitiveDataRedactor.ScrubSecrets("Authorization: Basic QWxhZGRpbjpvcGVuIHNlc2FtZQ==");
        Assert.DoesNotContain("QWxhZGRpbjpvcGVuIHNlc2FtZQ==", authBasic, StringComparison.Ordinal);
        Assert.AreEqual("Authorization: Basic [REDACTED]", authBasic);

        string jsonHeaders = SensitiveDataRedactor.ScrubSecrets(
            $$"""{"x-sb-api-key":"json-sb-key","X-Api-Key":"json-mgmt-key","Authorization":"Bearer {{jwt}}","Proxy-Authorization":"Basic dXNlcjpwYXNz","user":"alice"}""");
        Assert.DoesNotContain("json-sb-key", jsonHeaders, StringComparison.Ordinal);
        Assert.DoesNotContain("json-mgmt-key", jsonHeaders, StringComparison.Ordinal);
        Assert.DoesNotContain(jwt, jsonHeaders, StringComparison.Ordinal);
        Assert.DoesNotContain("dXNlcjpwYXNz", jsonHeaders, StringComparison.Ordinal);
        Assert.Contains("\"x-sb-api-key\":\"[REDACTED]\"", jsonHeaders, StringComparison.Ordinal);
        Assert.Contains("\"X-Api-Key\":\"[REDACTED]\"", jsonHeaders, StringComparison.Ordinal);
        Assert.Contains("\"Authorization\":\"[REDACTED]\"", jsonHeaders, StringComparison.Ordinal);
        Assert.Contains("\"Proxy-Authorization\":\"[REDACTED]\"", jsonHeaders, StringComparison.Ordinal);
        Assert.Contains("\"user\":\"alice\"", jsonHeaders, StringComparison.Ordinal);

        string sqlAndUri = SensitiveDataRedactor.ScrubSecrets(
            "Password=leading;Server=db;Pwd=trailing;Uri=https://svc:p@ss@broker:5001/v1");
        Assert.DoesNotContain("leading", sqlAndUri, StringComparison.Ordinal);
        Assert.DoesNotContain("trailing", sqlAndUri, StringComparison.Ordinal);
        Assert.DoesNotContain("svc:p@ss", sqlAndUri, StringComparison.Ordinal);
        Assert.AreEqual("Password=[REDACTED];Server=db;Pwd=[REDACTED];Uri=https://[REDACTED]@broker:5001/v1", sqlAndUri);

        // Idempotency check
        Assert.AreEqual(authBearerJwt, SensitiveDataRedactor.ScrubSecrets(authBearerJwt));
        Assert.AreEqual(colonSbKey, SensitiveDataRedactor.ScrubSecrets(colonSbKey));
    }

    [TestMethod]
    public void ServiceBrokerDiagnostics_ExposesExpectedAuthTagNames()
    {
        Assert.AreEqual("servicebroker.auth.scheme", ServiceBrokerDiagnostics.Tags.ServiceBrokerAuthScheme);
        Assert.AreEqual("servicebroker.auth.outcome", ServiceBrokerDiagnostics.Tags.ServiceBrokerAuthOutcome);
        Assert.AreEqual("servicebroker.acl.operation", ServiceBrokerDiagnostics.Tags.ServiceBrokerAclOperation);
    }

    [TestMethod]
    public void ServiceBrokerMetrics_RecordsAuthenticationAttemptsAndAuthorizationDenialsWithBoundedTags()
    {
        var recordedAuthAttempts = new List<(long Value, Dictionary<string, object?> Tags)>();
        var recordedAuthzDenials = new List<(long Value, Dictionary<string, object?> Tags)>();
        var gate = new object();

        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, meterListener) =>
        {
            if (instrument.Meter.Name == ServiceBrokerMetrics.MeterName
                && instrument.Name is "servicebroker.auth.attempts" or "servicebroker.authz.denied")
            {
                meterListener.EnableMeasurementEvents(instrument);
            }
        };

        listener.SetMeasurementEventCallback<long>((instrument, measurement, tags, _) =>
        {
            var tagMap = new Dictionary<string, object?>(StringComparer.Ordinal);
            foreach (KeyValuePair<string, object?> tag in tags)
            {
                tagMap[tag.Key] = tag.Value;
            }

            lock (gate)
            {
                if (instrument.Name == "servicebroker.auth.attempts")
                {
                    recordedAuthAttempts.Add((measurement, tagMap));
                }
                else if (instrument.Name == "servicebroker.authz.denied")
                {
                    recordedAuthzDenials.Add((measurement, tagMap));
                }
            }
        });

        listener.Start();

        string uniqueScheme = $"test-apikey-{Guid.NewGuid():N}";
        string uniqueOutcome = "succeeded";
        string uniqueOperation = $"test-send-{Guid.NewGuid():N}";

        ServiceBrokerMetrics.RecordAuthenticationAttempt(uniqueScheme, uniqueOutcome);
        ServiceBrokerMetrics.RecordAuthorizationDenied(uniqueOperation, uniqueScheme);

        lock (gate)
        {
            (long Value, Dictionary<string, object?> Tags) attempt = recordedAuthAttempts.Single(x =>
                Equals(x.Tags.GetValueOrDefault(ServiceBrokerDiagnostics.Tags.ServiceBrokerAuthScheme), uniqueScheme));
            Assert.AreEqual(1L, attempt.Value);
            Assert.AreEqual(2, attempt.Tags.Count);
            Assert.AreEqual(uniqueOutcome, attempt.Tags[ServiceBrokerDiagnostics.Tags.ServiceBrokerAuthOutcome]);

            (long Value, Dictionary<string, object?> Tags) denial = recordedAuthzDenials.Single(x =>
                Equals(x.Tags.GetValueOrDefault(ServiceBrokerDiagnostics.Tags.ServiceBrokerAuthScheme), uniqueScheme));
            Assert.AreEqual(1L, denial.Value);
            Assert.AreEqual(2, denial.Tags.Count);
            Assert.AreEqual(uniqueOperation, denial.Tags[ServiceBrokerDiagnostics.Tags.ServiceBrokerAclOperation]);
        }
    }
}
