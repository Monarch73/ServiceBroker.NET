extern alias ServiceAsm;

using System.Diagnostics.CodeAnalysis;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Google.Protobuf;
using Grpc.Core;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Security;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Grpc;
using ServiceBroker.Net.Service.Security;
using ServiceBroker.Net.Service.Topology;
using ServiceProto = ServiceAsm::ServiceBroker.Net.Protocol.V1;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests for Feature #20 Wave 3 recurring schedule gRPC ACL rules, validator checks,
/// and <see cref="BrokerAuthorizationInterceptor"/> dual-permission enforcement.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class RecurringScheduleAclTests
{
    private const string TestApiKey = "sb-rec-acl-test-key-0123456789";
    private const string PrincipalId = "svc-scheduler";
    private const string OrdersEndpoint = "orders";
    private const string BillingEndpoint = "billing";
    private const string OrdersEventUrn = "urn:message:orders:nightly-report:v1";
    private const string AdminEventUrn = "urn:message:admin:audit-export:v1";

    [TestMethod]
    public void Evaluator_ManageRecurringSchedule_MatchesCaseInsensitiveGlob()
    {
        BrokerSecurityOptions options = CreateApiKeyOptions(
        [
            new EndpointAclRule
            {
                Principal = PrincipalId,
                AllowManageRecurringSchedules = ["nightly-*"],
            },
        ]);
        var evaluator = new EndpointAclEvaluator(Options.Create(options));
        var principal = new BrokerPrincipal(
            IsAuthenticated: true,
            PrincipalId,
            "ApiKey",
            new HashSet<string>(StringComparer.OrdinalIgnoreCase));

        Assert.IsTrue(evaluator.Evaluate(principal, BrokerAclOperation.ManageRecurringSchedule, "nightly-billing").IsAllowed);
        Assert.IsTrue(evaluator.Evaluate(principal, BrokerAclOperation.ManageRecurringSchedule, "NIGHTLY-ORDERS").IsAllowed);
        Assert.IsFalse(evaluator.Evaluate(principal, BrokerAclOperation.ManageRecurringSchedule, "hourly-billing").IsAllowed);
        Assert.IsTrue(evaluator.HasAnyAllowRule(principal, BrokerAclOperation.ManageRecurringSchedule));
    }

    [TestMethod]
    public void Validator_EmptyOrWhitespaceRecurringPattern_FailsValidation()
    {
        BrokerSecurityOptions options = CreateApiKeyOptions(
        [
            new EndpointAclRule
            {
                Principal = PrincipalId,
                AllowManageRecurringSchedules = ["nightly-*", "   "],
            },
        ]);
        var validator = new BrokerSecurityOptionsValidator();

        ValidateOptionsResult result = validator.Validate(name: null, options);

        Assert.IsTrue(result.Failed);
        Assert.IsTrue(result.Failures.Any(static f => f.Contains("AllowManageRecurringSchedules[1]", StringComparison.Ordinal)));
    }

    [TestMethod]
    public async Task Interceptor_UpsertSend_RequiresBothManageAndScheduleSend()
    {
        var serializer = new SystemTextJsonMessageSerializer();
        ReadOnlyMemory<byte> envelopeBytes = SerializeEnvelope(serializer, [OrdersEventUrn], OrdersEndpoint);

        // 1. Only AllowManageRecurringSchedules -> denied (missing AllowScheduleSend).
        BrokerAuthorizationInterceptor manageOnly = CreateInterceptor(CreateApiKeyOptions(
        [
            new EndpointAclRule
            {
                Principal = PrincipalId,
                AllowManageRecurringSchedules = ["nightly-*"],
            },
        ]));
        RpcException missingSendEx = await Assert.ThrowsExactlyAsync<RpcException>(() =>
            InvokeUpsertAsync(manageOnly, BuildSendUpsertRequest("nightly-orders", OrdersEndpoint, envelopeBytes), CreateApiKeyOptions([])));
        Assert.AreEqual(StatusCode.PermissionDenied, missingSendEx.StatusCode);

        // 2. Only AllowScheduleSend -> denied (missing AllowManageRecurringSchedules).
        BrokerAuthorizationInterceptor sendOnly = CreateInterceptor(CreateApiKeyOptions(
        [
            new EndpointAclRule
            {
                Principal = PrincipalId,
                AllowScheduleSend = [OrdersEndpoint],
            },
        ]));
        RpcException missingManageEx = await Assert.ThrowsExactlyAsync<RpcException>(() =>
            InvokeUpsertAsync(sendOnly, BuildSendUpsertRequest("nightly-orders", OrdersEndpoint, envelopeBytes), CreateApiKeyOptions([])));
        Assert.AreEqual(StatusCode.PermissionDenied, missingManageEx.StatusCode);

        // 3. Both match -> allowed; wrong endpoint or wrong key -> denied.
        BrokerSecurityOptions bothOptions = CreateApiKeyOptions(
        [
            new EndpointAclRule
            {
                Principal = PrincipalId,
                AllowManageRecurringSchedules = ["nightly-*"],
                AllowScheduleSend = [OrdersEndpoint],
            },
        ]);
        BrokerAuthorizationInterceptor both = CreateInterceptor(bothOptions);

        Assert.IsTrue(await InvokeUpsertAsync(both, BuildSendUpsertRequest("NIGHTLY-orders", OrdersEndpoint, envelopeBytes), bothOptions));

        RpcException wrongEndpointEx = await Assert.ThrowsExactlyAsync<RpcException>(() =>
            InvokeUpsertAsync(both, BuildSendUpsertRequest("nightly-billing", BillingEndpoint, envelopeBytes), bothOptions));
        Assert.AreEqual(StatusCode.PermissionDenied, wrongEndpointEx.StatusCode);

        RpcException wrongKeyEx = await Assert.ThrowsExactlyAsync<RpcException>(() =>
            InvokeUpsertAsync(both, BuildSendUpsertRequest("hourly-orders", OrdersEndpoint, envelopeBytes), bothOptions));
        Assert.AreEqual(StatusCode.PermissionDenied, wrongKeyEx.StatusCode);
    }

    [TestMethod]
    public async Task Interceptor_UpsertPublish_RequiresBothManageAndSchedulePublish()
    {
        var serializer = new SystemTextJsonMessageSerializer();
        ReadOnlyMemory<byte> allowedEnvelope = SerializeEnvelope(serializer, [OrdersEventUrn]);
        ReadOnlyMemory<byte> deniedEnvelope = SerializeEnvelope(serializer, [AdminEventUrn]);

        BrokerSecurityOptions options = CreateApiKeyOptions(
        [
            new EndpointAclRule
            {
                Principal = PrincipalId,
                AllowManageRecurringSchedules = ["nightly-*"],
                AllowSchedulePublish = ["urn:message:orders:*"],
            },
        ]);
        BrokerAuthorizationInterceptor interceptor = CreateInterceptor(options);

        var allowedRequest = new ServiceProto.UpsertRecurringScheduleRequest
        {
            ScheduleKey = "nightly-event",
            CronExpression = "0 0 * * *",
            TimeZoneId = "UTC",
            OperationKind = ServiceProto.ScheduledOperationKind.Publish,
            Message = new ServiceProto.OutgoingMessage
            {
                EnvelopeJsonUtf8 = ByteString.CopyFrom(allowedEnvelope.Span),
            },
        };
        allowedRequest.Message.MessageTypes.Add(OrdersEventUrn);

        var deniedRequest = new ServiceProto.UpsertRecurringScheduleRequest
        {
            ScheduleKey = "nightly-admin-event",
            CronExpression = "0 0 * * *",
            TimeZoneId = "UTC",
            OperationKind = ServiceProto.ScheduledOperationKind.Publish,
            Message = new ServiceProto.OutgoingMessage
            {
                EnvelopeJsonUtf8 = ByteString.CopyFrom(deniedEnvelope.Span),
            },
        };
        deniedRequest.Message.MessageTypes.Add(AdminEventUrn);

        Assert.IsTrue(await InvokeUpsertAsync(interceptor, allowedRequest, options));

        RpcException deniedEx = await Assert.ThrowsExactlyAsync<RpcException>(() =>
            InvokeUpsertAsync(interceptor, deniedRequest, options));
        Assert.AreEqual(StatusCode.PermissionDenied, deniedEx.StatusCode);
    }

    [TestMethod]
    public async Task Interceptor_UpsertMalformedRequest_FailsClosedWithoutScheduleGrants()
    {
        BrokerSecurityOptions options = CreateApiKeyOptions(
        [
            new EndpointAclRule
            {
                Principal = PrincipalId,
                AllowManageRecurringSchedules = ["nightly-*"],
            },
        ]);
        BrokerAuthorizationInterceptor interceptor = CreateInterceptor(options);

        var malformed = new ServiceProto.UpsertRecurringScheduleRequest
        {
            ScheduleKey = "nightly-bad",
            CronExpression = "0 0 * * *",
            OperationKind = ServiceProto.ScheduledOperationKind.Unspecified,
            Message = null,
        };

        RpcException ex = await Assert.ThrowsExactlyAsync<RpcException>(() =>
            InvokeUpsertAsync(interceptor, malformed, options));
        Assert.AreEqual(StatusCode.PermissionDenied, ex.StatusCode);
    }

    [TestMethod]
    public async Task Interceptor_KeyScopedControlRpcs_EnforceManageRecurringSchedules()
    {
        BrokerSecurityOptions options = CreateApiKeyOptions(
        [
            new EndpointAclRule
            {
                Principal = PrincipalId,
                AllowManageRecurringSchedules = ["nightly-*"],
            },
        ]);
        BrokerAuthorizationInterceptor interceptor = CreateInterceptor(options);

        string[] methods =
        [
            "/servicebroker.v1.BrokerService/PauseRecurringSchedule",
            "/servicebroker.v1.BrokerService/ResumeRecurringSchedule",
            "/servicebroker.v1.BrokerService/TriggerRecurringSchedule",
            "/servicebroker.v1.BrokerService/DeleteRecurringSchedule",
        ];

        foreach (string method in methods)
        {
            bool allowed = false;
            TestServerCallContext allowCtx = CreateAuthenticatedCallContext(method, options);
            await interceptor.UnaryServerHandler(
                new ServiceProto.RecurringScheduleKeyRequest { ScheduleKey = "nightly-sync" },
                allowCtx,
                (_, _) =>
                {
                    allowed = true;
                    return Task.FromResult(new ServiceProto.RecurringScheduleActionResponse());
                });
            Assert.IsTrue(allowed, $"Expected '{method}' to be allowed for 'nightly-sync'.");

            bool deniedContinuationCalled = false;
            TestServerCallContext denyCtx = CreateAuthenticatedCallContext(method, options);
            RpcException ex = await Assert.ThrowsExactlyAsync<RpcException>(() =>
                interceptor.UnaryServerHandler(
                    new ServiceProto.RecurringScheduleKeyRequest { ScheduleKey = "hourly-sync" },
                    denyCtx,
                    (_, _) =>
                    {
                        deniedContinuationCalled = true;
                        return Task.FromResult(new ServiceProto.RecurringScheduleActionResponse());
                    }));
            Assert.AreEqual(StatusCode.PermissionDenied, ex.StatusCode, method);
            Assert.IsFalse(deniedContinuationCalled, method);
        }
    }

    private static async Task<bool> InvokeUpsertAsync(
        BrokerAuthorizationInterceptor interceptor,
        ServiceProto.UpsertRecurringScheduleRequest request,
        BrokerSecurityOptions options)
    {
        bool called = false;
        TestServerCallContext ctx = CreateAuthenticatedCallContext(
            "/servicebroker.v1.BrokerService/UpsertRecurringSchedule",
            options);
        await interceptor.UnaryServerHandler(
            request,
            ctx,
            (_, _) =>
            {
                called = true;
                return Task.FromResult(new ServiceProto.UpsertRecurringScheduleResponse());
            });
        return called;
    }

    private static ServiceProto.UpsertRecurringScheduleRequest BuildSendUpsertRequest(
        string scheduleKey,
        string endpointName,
        ReadOnlyMemory<byte> envelopeBytes) =>
        new()
        {
            ScheduleKey = scheduleKey,
            CronExpression = "0 0 * * *",
            TimeZoneId = "UTC",
            MisfirePolicy = ServiceProto.RecurringMisfirePolicyProto.SkipMissed,
            OperationKind = ServiceProto.ScheduledOperationKind.Send,
            Message = new ServiceProto.OutgoingMessage
            {
                EndpointName = endpointName,
                EnvelopeJsonUtf8 = ByteString.CopyFrom(envelopeBytes.Span),
            },
        };

    private static BrokerSecurityOptions CreateApiKeyOptions(List<EndpointAclRule> policies) =>
        new()
        {
            Grpc = new GrpcSecurityOptions
            {
                Mode = GrpcAuthMode.ApiKey,
                RequireTls = false,
                ApiKeys =
                [
                    new ApiKeyCredentialOptions
                    {
                        Principal = PrincipalId,
                        KeySha256 = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(TestApiKey))),
                        Enabled = true,
                    },
                ],
                Policies = policies,
            },
        };

    private static TestServerCallContext CreateAuthenticatedCallContext(string method, BrokerSecurityOptions securityOptions)
    {
        var httpContext = new DefaultHttpContext();
        httpContext.Request.Scheme = "https";
        httpContext.Request.Headers[BrokerSecurityHeaders.ApiKeyHeaderName] = TestApiKey;

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddOptions<BrokerSecurityOptions>()
            .Configure(opt => opt.Grpc = securityOptions.Grpc);
        services.AddAuthentication()
            .AddScheme<GrpcApiKeyAuthenticationOptions, GrpcApiKeyAuthenticationHandler>(
                BrokerSecuritySchemes.GrpcApiKey,
                configureOptions: null);
        httpContext.RequestServices = services.BuildServiceProvider();

        var callContext = new TestServerCallContext(method);
        callContext.UserState["__HttpContext"] = httpContext;
        return callContext;
    }

    private static BrokerAuthorizationInterceptor CreateInterceptor(BrokerSecurityOptions options)
    {
        IOptions<BrokerSecurityOptions> wrapped = Options.Create(options);
        var evaluator = new EndpointAclEvaluator(wrapped);
        var authorizer = new BrokerAuthorizer(evaluator, NullLogger<BrokerAuthorizer>.Instance);
        var resolver = new BrokerPrincipalResolver(wrapped);
        TopologyModel topology = TopologyModel.Build(new TopologyOptions
        {
            Endpoints =
            {
                new EndpointTopologyDefinition(OrdersEndpoint),
                new EndpointTopologyDefinition(BillingEndpoint),
            },
        });
        return new BrokerAuthorizationInterceptor(
            wrapped,
            resolver,
            authorizer,
            new StubSubscriptionRegistry(),
            new StubTopologyStateProvider(topology),
            new SystemTextJsonMessageSerializer(),
            NullLogger<BrokerAuthorizationInterceptor>.Instance);
    }

    private static ReadOnlyMemory<byte> SerializeEnvelope(
        SystemTextJsonMessageSerializer serializer,
        IReadOnlyList<string> messageTypes,
        string? endpoint = null)
    {
        var envelope = new MessageEnvelope
        {
            MessageId = Guid.CreateVersion7(),
            MessageType = messageTypes[0],
            MessageTypes = messageTypes,
            SourceService = "sb://client",
            DestinationService = endpoint is null ? null : $"sb://{endpoint}",
            SentAt = DateTimeOffset.UtcNow,
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
            Payload = JsonSerializer.SerializeToElement(new { id = 1 }),
        };
        return serializer.SerializeEnvelope(envelope);
    }

    private sealed class TestServerCallContext(string method) : ServerCallContext
    {
        private readonly Dictionary<object, object> _userState = [];
        protected override string MethodCore => method;
        protected override string HostCore => "localhost:5001";
        protected override string PeerCore => "ipv4:127.0.0.1:12345";
        protected override DateTime DeadlineCore => DateTime.MaxValue;
        protected override Metadata RequestHeadersCore { get; } = [];
        protected override CancellationToken CancellationTokenCore => CancellationToken.None;
        protected override Metadata ResponseTrailersCore { get; } = [];
        protected override Status StatusCore { get; set; }
        protected override WriteOptions? WriteOptionsCore { get; set; }
        protected override AuthContext AuthContextCore => new(null, new Dictionary<string, List<AuthProperty>>());
        protected override IDictionary<object, object> UserStateCore => _userState;

        protected override ContextPropagationToken CreatePropagationTokenCore(ContextPropagationOptions? options) =>
            throw new NotSupportedException();

        protected override Task WriteResponseHeadersAsyncCore(Metadata responseHeaders) => Task.CompletedTask;
    }

    private sealed class StubTopologyStateProvider(TopologyModel model) : ITopologyStateProvider
    {
        public string ServiceInstanceId => "rec-acl-ut";
        public ITopologyModel CurrentModel { get; } = model;
        public bool IsInitialized => true;
        public Task InitializeAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<EndpointTopologyModel> RegisterEndpointAsync(
            string endpointName,
            bool enableNativePoisonHandling = true,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(CurrentModel.Endpoints.Single(e => string.Equals(e.EndpointName, endpointName, StringComparison.OrdinalIgnoreCase)));
        public string ResolveTargetServiceUri(string endpointName) =>
            TopologyModel.FormatEndpointServiceUri(CurrentModel.ServicePrefix, endpointName);
        public bool TryExtractEndpointName(string serviceUri, [NotNullWhen(true)] out string? endpointName) =>
            TopologyModel.TryExtractEndpointSlugFromServiceUri(serviceUri, out endpointName);
    }

    private sealed class StubSubscriptionRegistry : ISubscriptionRegistry
    {
        public void ValidateBindingsForService(string subscriberServiceUri, IReadOnlyList<SubscriptionBinding> bindings)
        {
        }

        public Task UpsertSubscriptionBindingsAsync(
            string schemaName,
            string subscriberServiceUri,
            string endpointName,
            IReadOnlyList<SubscriptionBinding> bindings,
            CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task<IReadOnlyList<string>> ResolveSubscriberServicesAsync(
            string schemaName,
            IReadOnlyList<string> messageTypes,
            Func<MessageRoutingContext> getRoutingContext,
            CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<string>>([]);

        public void InvalidateCache()
        {
        }

        public Task<IReadOnlyList<SubscriptionDto>> ListSubscriptionsAsync(
            string schemaName,
            CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<SubscriptionDto>>([]);

        public Task<bool> DeleteSubscriptionAsync(
            string schemaName,
            string messageType,
            string subscriberService,
            string? bindingKey = null,
            CancellationToken cancellationToken = default) => Task.FromResult(false);

        public Task<int> DeleteSubscriptionsForServiceAsync(
            string schemaName,
            string subscriberService,
            CancellationToken cancellationToken = default) => Task.FromResult(0);
    }
}
