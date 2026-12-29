extern alias ServiceAsm;

using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Security.Claims;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Threading.Channels;
using Google.Protobuf;
using Grpc.Core;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Security;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Grpc;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Security;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;
using ServiceProto = ServiceAsm::ServiceBroker.Net.Protocol.V1;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests for Wave 3 gRPC authentication handlers, <see cref="BrokerAuthorizationInterceptor"/>,
/// atomic <c>DeliveryAck</c> downstream ACL enforcement, poison-guard protection during auth teardown,
/// principal attribution, and <c>WebUi/monitoring.html</c>.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class BrokerAuthorizationInterceptorAndSettlementTests
{
    private const string OrdersEndpoint = "orders";
    private const string BillingEndpoint = "billing";
    private const string SecretAclEndpoint = "secret-admin-ops";
    private const string OrdersEventUrn = "urn:message:orders:order-created:v1";
    private const string AdminEventUrn = "urn:message:admin:privilege-changed:v1";
    private const string TestApiKey = "sb-live-test-key-0123456789";

    private static string ComputeSha256Hex(string rawKey) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(rawKey)));

    private static BrokerSecurityOptions CreateApiKeySecurityOptions(
        List<EndpointAclRule> policies,
        bool requireTls = false,
        bool implicitRegisterForConsumers = true,
        bool enableKey = true) =>
        new()
        {
            Grpc = new GrpcSecurityOptions
            {
                Mode = GrpcAuthMode.ApiKey,
                RequireTls = requireTls,
                ImplicitRegisterEndpointForConsumers = implicitRegisterForConsumers,
                ApiKeys =
                [
                    new ApiKeyCredentialOptions
                    {
                        Principal = "svc-checkout",
                        KeySha256 = ComputeSha256Hex(TestApiKey),
                        Roles = ["worker"],
                        Enabled = enableKey,
                    },
                ],
                Policies = policies,
            },
        };

    private static ReadOnlyMemory<byte> SerializeEnvelope(
        IMessageSerializer serializer,
        IReadOnlyList<string> messageTypes,
        string? endpoint = null)
    {
        var envelope = new MessageEnvelope
        {
            MessageId = Guid.CreateVersion7(),
            MessageType = messageTypes.Count > 0 ? messageTypes[0] : "urn:message:test:Empty",
            MessageTypes = messageTypes,
            SourceService = "sb://client",
            DestinationService = endpoint is null ? null : $"sb://{endpoint}",
            SentAt = DateTimeOffset.UtcNow,
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
            Payload = JsonSerializer.SerializeToElement(new { Id = 1 }),
        };
        return serializer.SerializeEnvelope(envelope);
    }

    private static TestServerCallContext CreateAuthenticatedCallContext(
        string method,
        string apiKey = TestApiKey,
        bool isHttps = true,
        BrokerSecurityOptions? securityOptions = null)
    {
        var httpContext = new DefaultHttpContext();
        httpContext.Request.Scheme = isHttps ? "https" : "http";
        httpContext.Request.Headers[BrokerSecurityHeaders.ApiKeyHeaderName] = apiKey;

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddOptions<BrokerSecurityOptions>()
            .Configure(opt =>
            {
                if (securityOptions is not null)
                {
                    opt.Grpc = securityOptions.Grpc;
                }
            });
        services.AddAuthentication()
            .AddScheme<GrpcApiKeyAuthenticationOptions, GrpcApiKeyAuthenticationHandler>(
                BrokerSecuritySchemes.GrpcApiKey,
                configureOptions: null);
        httpContext.RequestServices = services.BuildServiceProvider();

        var callContext = new TestServerCallContext(method);
        callContext.UserState["__HttpContext"] = httpContext;
        return callContext;
    }

    private static (
        BrokerAuthorizationInterceptor Interceptor,
        StubSubscriptionRegistry Subscriptions,
        RecordingLoggerProvider Logs) CreateInterceptor(
            BrokerSecurityOptions securityOptions,
            TopologyModel? model = null)
    {
        var logs = new RecordingLoggerProvider();
        IOptions<BrokerSecurityOptions> wrapped = Options.Create(securityOptions);
        var evaluator = new EndpointAclEvaluator(wrapped);
        var authorizer = new BrokerAuthorizer(evaluator, logs.CreateTypedLogger<BrokerAuthorizer>());
        var resolver = new BrokerPrincipalResolver(wrapped);
        var subscriptions = new StubSubscriptionRegistry();
        TopologyModel topology = model ?? TopologyModel.Build(new TopologyOptions
        {
            Endpoints =
            {
                new EndpointTopologyDefinition(OrdersEndpoint),
                new EndpointTopologyDefinition(BillingEndpoint),
            },
        });
        var topologyProvider = new StubTopologyStateProvider(topology);
        var serializer = new SystemTextJsonMessageSerializer();
        var interceptor = new BrokerAuthorizationInterceptor(
            wrapped,
            resolver,
            authorizer,
            subscriptions,
            topologyProvider,
            serializer,
            logs.CreateTypedLogger<BrokerAuthorizationInterceptor>());
        return (interceptor, subscriptions, logs);
    }

    private static ReceivedBrokerMessage CreateReceivedMessage(
        IMessageSerializer serializer,
        IReadOnlyList<string> messageTypes,
        long seq = 1)
    {
        ReadOnlyMemory<byte> body = SerializeEnvelope(serializer, messageTypes, OrdersEndpoint);
        return new ReceivedBrokerMessage(
            ConversationHandle: Guid.CreateVersion7(),
            ConversationGroupId: Guid.CreateVersion7(),
            MessageSequenceNumber: seq,
            MessageTypeName: "//servicebroker.net/messages/envelope",
            MessageBody: body,
            ServiceName: $"//servicebroker.net/services/{OrdersEndpoint}",
            ContractName: "//servicebroker.net/contracts/envelope",
            QueuingOrder: seq);
    }

    [TestMethod]
    public async Task Interceptor_RequireTlsTrue_RejectsPlainHttpBeforePayloadValidation()
    {
        BrokerSecurityOptions options = CreateApiKeySecurityOptions(
            policies: [new EndpointAclRule { Principal = "svc-checkout", AllowSend = ["*"] }],
            requireTls: true);
        (BrokerAuthorizationInterceptor interceptor, _, RecordingLoggerProvider logs) = CreateInterceptor(options);

        // Intentionally null Message payload — must fail with Unauthenticated (TLS required), not InvalidArgument.
        var request = new ServiceProto.SendRequest { Message = null };
        TestServerCallContext context = CreateAuthenticatedCallContext(
            "/servicebroker.v1.BrokerService/Send",
            isHttps: false,
            securityOptions: options);
        bool continuationCalled = false;

        RpcException ex = await Assert.ThrowsExactlyAsync<RpcException>(() =>
            interceptor.UnaryServerHandler(
                request,
                context,
                (_, _) =>
                {
                    continuationCalled = true;
                    return Task.FromResult(new ServiceProto.SendResponse());
                }));

        Assert.AreEqual(StatusCode.Unauthenticated, ex.StatusCode);
        Assert.IsFalse(continuationCalled);
        Assert.IsTrue(logs.Entries.Any(static e => e.EventId.Id == ServiceBrokerLogEventIds.GrpcAuthenticationFailed));
    }

    [TestMethod]
    public async Task Interceptor_InvalidAndDisabledApiKey_ReturnUnauthenticatedWithoutLeakingSecrets()
    {
        BrokerSecurityOptions disabledOptions = CreateApiKeySecurityOptions(
            policies: [new EndpointAclRule { Principal = "svc-checkout", AllowSend = ["*"] }],
            enableKey: false);
        (BrokerAuthorizationInterceptor interceptor, _, RecordingLoggerProvider logs) = CreateInterceptor(disabledOptions);

        TestServerCallContext context = CreateAuthenticatedCallContext(
            "/servicebroker.v1.BrokerService/Send",
            apiKey: TestApiKey,
            securityOptions: disabledOptions);

        RpcException ex = await Assert.ThrowsExactlyAsync<RpcException>(() =>
            interceptor.UnaryServerHandler(
                new ServiceProto.SendRequest(),
                context,
                (_, _) => Task.FromResult(new ServiceProto.SendResponse())));

        Assert.AreEqual(StatusCode.Unauthenticated, ex.StatusCode);
        Assert.IsFalse(ex.Status.Detail.Contains(TestApiKey, StringComparison.Ordinal));
        Assert.IsFalse(logs.Entries.Any(e => e.Message.Contains(TestApiKey, StringComparison.Ordinal)));
    }

    [TestMethod]
    public async Task Interceptor_RegisterEndpoint_HonorsImplicitConsumerToggle()
    {
        var policies = new List<EndpointAclRule>
        {
            new() { Principal = "svc-checkout", AllowConsume = [OrdersEndpoint] },
        };

        BrokerSecurityOptions implicitOn = CreateApiKeySecurityOptions(policies, implicitRegisterForConsumers: true);
        (BrokerAuthorizationInterceptor onInterceptor, _, _) = CreateInterceptor(implicitOn);
        bool onCalled = false;
        await onInterceptor.UnaryServerHandler(
            new ServiceProto.RegisterEndpointRequest { EndpointName = OrdersEndpoint },
            CreateAuthenticatedCallContext("/servicebroker.v1.BrokerService/RegisterEndpoint", securityOptions: implicitOn),
            (_, _) =>
            {
                onCalled = true;
                return Task.FromResult(new ServiceProto.RegisterEndpointResponse());
            });
        Assert.IsTrue(onCalled);

        BrokerSecurityOptions implicitOff = CreateApiKeySecurityOptions(policies, implicitRegisterForConsumers: false);
        (BrokerAuthorizationInterceptor offInterceptor, _, _) = CreateInterceptor(implicitOff);
        bool offCalled = false;
        RpcException ex = await Assert.ThrowsExactlyAsync<RpcException>(() =>
            offInterceptor.UnaryServerHandler(
                new ServiceProto.RegisterEndpointRequest { EndpointName = OrdersEndpoint },
                CreateAuthenticatedCallContext("/servicebroker.v1.BrokerService/RegisterEndpoint", securityOptions: implicitOff),
                (_, _) =>
                {
                    offCalled = true;
                    return Task.FromResult(new ServiceProto.RegisterEndpointResponse());
                }));

        Assert.AreEqual(StatusCode.PermissionDenied, ex.StatusCode);
        Assert.IsFalse(offCalled);
    }

    [TestMethod]
    public async Task Interceptor_SendAndSendBatch_AllOrNothingBlocksEntireBatchOnPartialDenial()
    {
        BrokerSecurityOptions options = CreateApiKeySecurityOptions(
            [new EndpointAclRule { Principal = "svc-checkout", AllowSend = [OrdersEndpoint] }]);
        (BrokerAuthorizationInterceptor interceptor, _, _) = CreateInterceptor(options);

        // Allowed single Send
        bool sendCalled = false;
        await interceptor.UnaryServerHandler(
            new ServiceProto.SendRequest { Message = new ServiceProto.OutgoingMessage { EndpointName = OrdersEndpoint } },
            CreateAuthenticatedCallContext("/servicebroker.v1.BrokerService/Send", securityOptions: options),
            (_, _) =>
            {
                sendCalled = true;
                return Task.FromResult(new ServiceProto.SendResponse());
            });
        Assert.IsTrue(sendCalled);

        // Mixed batch: orders (allowed) + billing (denied) => blocks entire batch
        var batch = new ServiceProto.SendBatchRequest();
        batch.Messages.Add(new ServiceProto.OutgoingMessage { EndpointName = OrdersEndpoint });
        batch.Messages.Add(new ServiceProto.OutgoingMessage { EndpointName = BillingEndpoint });
        bool batchCalled = false;

        RpcException ex = await Assert.ThrowsExactlyAsync<RpcException>(() =>
            interceptor.UnaryServerHandler(
                batch,
                CreateAuthenticatedCallContext("/servicebroker.v1.BrokerService/SendBatch", securityOptions: options),
                (_, _) =>
                {
                    batchCalled = true;
                    return Task.FromResult(new ServiceProto.SendBatchResponse());
                }));

        Assert.AreEqual(StatusCode.PermissionDenied, ex.StatusCode);
        Assert.IsFalse(batchCalled);
    }

    [TestMethod]
    public async Task Interceptor_PublishAndPublishBatch_EnvelopeFallbackAndAllUrnCheck()
    {
        var serializer = new SystemTextJsonMessageSerializer();
        BrokerSecurityOptions options = CreateApiKeySecurityOptions(
            [new EndpointAclRule { Principal = "svc-checkout", AllowPublish = ["urn:message:orders:*"] }]);
        (BrokerAuthorizationInterceptor interceptor, _, _) = CreateInterceptor(options);

        // Empty proto MessageTypes falls back to envelope URNs; allowed + unauthorized URN must deny.
        ReadOnlyMemory<byte> piggybackedBytes = SerializeEnvelope(serializer, [OrdersEventUrn, AdminEventUrn]);
        var publishReq = new ServiceProto.PublishRequest
        {
            Message = new ServiceProto.OutgoingMessage
            {
                EnvelopeJsonUtf8 = UnsafeByteOperations.UnsafeWrap(piggybackedBytes),
            },
        };
        bool publishCalled = false;
        RpcException pubEx = await Assert.ThrowsExactlyAsync<RpcException>(() =>
            interceptor.UnaryServerHandler(
                publishReq,
                CreateAuthenticatedCallContext("/servicebroker.v1.BrokerService/Publish", securityOptions: options),
                (_, _) =>
                {
                    publishCalled = true;
                    return Task.FromResult(new ServiceProto.PublishResponse());
                }));

        Assert.AreEqual(StatusCode.PermissionDenied, pubEx.StatusCode);
        Assert.IsFalse(publishCalled);

        // PublishBatch: one allowed + one denied (via envelope fallback) blocks entire batch.
        var batch = new ServiceProto.PublishBatchRequest();
        batch.Messages.Add(new ServiceProto.OutgoingMessage
        {
            EnvelopeJsonUtf8 = UnsafeByteOperations.UnsafeWrap(SerializeEnvelope(serializer, [OrdersEventUrn])),
        });
        batch.Messages.Add(new ServiceProto.OutgoingMessage
        {
            EnvelopeJsonUtf8 = UnsafeByteOperations.UnsafeWrap(SerializeEnvelope(serializer, [AdminEventUrn])),
        });
        bool batchCalled = false;
        RpcException batchEx = await Assert.ThrowsExactlyAsync<RpcException>(() =>
            interceptor.UnaryServerHandler(
                batch,
                CreateAuthenticatedCallContext("/servicebroker.v1.BrokerService/PublishBatch", securityOptions: options),
                (_, _) =>
                {
                    batchCalled = true;
                    return Task.FromResult(new ServiceProto.PublishBatchResponse());
                }));

        Assert.AreEqual(StatusCode.PermissionDenied, batchEx.StatusCode);
        Assert.IsFalse(batchCalled);
    }

    [TestMethod]
    public async Task Interceptor_Request_ExplicitAutoResolvedAndZeroRuleFastDeny()
    {
        var serializer = new SystemTextJsonMessageSerializer();
        MessageEnvelope envelope = serializer.DeserializeEnvelope(SerializeEnvelope(serializer, [OrdersEventUrn]));
        ReadOnlyMemory<byte> envelopeBytes = serializer.SerializeEnvelope(envelope with
        {
            RoutingKey = "orders.eu",
            Headers = new Dictionary<string, string> { ["region"] = "EU" },
        });

        // Zero AllowRequest rules => fast-deny without touching ISubscriptionRegistry.
        BrokerSecurityOptions noRequestOptions = CreateApiKeySecurityOptions(
            [new EndpointAclRule { Principal = "svc-checkout", AllowSend = [OrdersEndpoint] }]);
        (BrokerAuthorizationInterceptor denyInterceptor, StubSubscriptionRegistry denySubs, _) = CreateInterceptor(noRequestOptions);

        RpcException fastDenyEx = await Assert.ThrowsExactlyAsync<RpcException>(() =>
            denyInterceptor.UnaryServerHandler(
                new ServiceProto.BrokerRequestMessage { EnvelopeJsonUtf8 = UnsafeByteOperations.UnsafeWrap(envelopeBytes) },
                CreateAuthenticatedCallContext("/servicebroker.v1.BrokerService/Request", securityOptions: noRequestOptions),
                (_, _) => Task.FromResult(new ServiceProto.BrokerResponseMessage())));

        Assert.AreEqual(StatusCode.PermissionDenied, fastDenyEx.StatusCode);
        Assert.AreEqual(0, denySubs.ResolveCalls);

        // Explicit DestinationEndpoint allowed, auto-resolved denied when subscriber resolves to unauthorized endpoint.
        BrokerSecurityOptions ordersRequestOptions = CreateApiKeySecurityOptions(
            [new EndpointAclRule { Principal = "svc-checkout", AllowRequest = [OrdersEndpoint] }]);
        (BrokerAuthorizationInterceptor allowInterceptor, StubSubscriptionRegistry allowSubs, _) = CreateInterceptor(ordersRequestOptions);

        bool explicitCalled = false;
        await allowInterceptor.UnaryServerHandler(
            new ServiceProto.BrokerRequestMessage
            {
                DestinationEndpoint = OrdersEndpoint,
                EnvelopeJsonUtf8 = UnsafeByteOperations.UnsafeWrap(envelopeBytes),
            },
            CreateAuthenticatedCallContext("/servicebroker.v1.BrokerService/Request", securityOptions: ordersRequestOptions),
            (_, _) =>
            {
                explicitCalled = true;
                return Task.FromResult(new ServiceProto.BrokerResponseMessage());
            });
        Assert.IsTrue(explicitCalled);

        allowSubs.SubscriberServiceUris = [$"//servicebroker.net/services/{BillingEndpoint}"];
        RpcException autoDenyEx = await Assert.ThrowsExactlyAsync<RpcException>(() =>
            allowInterceptor.UnaryServerHandler(
                new ServiceProto.BrokerRequestMessage { EnvelopeJsonUtf8 = UnsafeByteOperations.UnsafeWrap(envelopeBytes) },
                CreateAuthenticatedCallContext("/servicebroker.v1.BrokerService/Request", securityOptions: ordersRequestOptions),
                (_, _) => Task.FromResult(new ServiceProto.BrokerResponseMessage())));

        Assert.AreEqual(StatusCode.PermissionDenied, autoDenyEx.StatusCode);
        Assert.AreEqual(1, allowSubs.ResolveCalls);
        Assert.AreEqual("orders.eu", allowSubs.LastRoutingContext!.Value.RoutingKey);
        Assert.AreEqual("EU", allowSubs.LastRoutingContext.Value.Headers!["region"]);

        allowSubs.SubscriberServiceUris = [$"//servicebroker.net/services/{OrdersEndpoint}"];
        bool autoAllowed = false;
        await allowInterceptor.UnaryServerHandler(
            new ServiceProto.BrokerRequestMessage { EnvelopeJsonUtf8 = UnsafeByteOperations.UnsafeWrap(envelopeBytes) },
            CreateAuthenticatedCallContext("/servicebroker.v1.BrokerService/Request", securityOptions: ordersRequestOptions),
            (_, _) =>
            {
                autoAllowed = true;
                return Task.FromResult(new ServiceProto.BrokerResponseMessage());
            });
        Assert.IsTrue(autoAllowed);
    }

    [TestMethod]
    public async Task Interceptor_RequestAutoResolve_MapsCorruptSubscriptionAndBrokerUnavailable()
    {
        var serializer = new SystemTextJsonMessageSerializer();
        ReadOnlyMemory<byte> envelopeBytes = SerializeEnvelope(serializer, [OrdersEventUrn]);

        BrokerSecurityOptions options = CreateApiKeySecurityOptions(
            [new EndpointAclRule { Principal = "svc-checkout", AllowRequest = [OrdersEndpoint] }]);
        (BrokerAuthorizationInterceptor interceptor, StubSubscriptionRegistry subs, _) = CreateInterceptor(options);

        subs.ResolveException = new CorruptSubscriptionException(OrdersEventUrn, $"//servicebroker.net/services/{OrdersEndpoint}");
        RpcException corruptEx = await Assert.ThrowsExactlyAsync<RpcException>(() =>
            interceptor.UnaryServerHandler(
                new ServiceProto.BrokerRequestMessage { EnvelopeJsonUtf8 = UnsafeByteOperations.UnsafeWrap(envelopeBytes) },
                CreateAuthenticatedCallContext("/servicebroker.v1.BrokerService/Request", securityOptions: options),
                (_, _) => Task.FromResult(new ServiceProto.BrokerResponseMessage())));
        Assert.AreEqual(StatusCode.FailedPrecondition, corruptEx.StatusCode);

        subs.ResolveException = new BrokerUnavailableException("Subscription store lock timeout.");
        RpcException unavailableEx = await Assert.ThrowsExactlyAsync<RpcException>(() =>
            interceptor.UnaryServerHandler(
                new ServiceProto.BrokerRequestMessage { EnvelopeJsonUtf8 = UnsafeByteOperations.UnsafeWrap(envelopeBytes) },
                CreateAuthenticatedCallContext("/servicebroker.v1.BrokerService/Request", securityOptions: options),
                (_, _) => Task.FromResult(new ServiceProto.BrokerResponseMessage())));
        Assert.AreEqual(StatusCode.Unavailable, unavailableEx.StatusCode);
    }

    [TestMethod]
    public async Task Interceptor_ScheduleMessageAndCancelScheduledMessage_EnforceSeparateAcls()
    {
        var serializer = new SystemTextJsonMessageSerializer();
        BrokerSecurityOptions options = CreateApiKeySecurityOptions(
            [
                new EndpointAclRule
                {
                    Principal = "svc-checkout",
                    AllowScheduleSend = [OrdersEndpoint],
                    AllowSchedulePublish = ["urn:message:orders:*"],
                    AllowCancelSchedule = false,
                },
            ]);
        (BrokerAuthorizationInterceptor interceptor, _, _) = CreateInterceptor(options);

        // Schedule Send allowed for orders, denied for billing
        bool schedSendAllowed = false;
        await interceptor.UnaryServerHandler(
            new ServiceProto.ScheduleMessageRequest
            {
                ScheduledMessage = new ServiceProto.ScheduledOutgoingMessage
                {
                    OperationKind = ServiceProto.ScheduledOperationKind.Send,
                    Message = new ServiceProto.OutgoingMessage { EndpointName = OrdersEndpoint },
                },
            },
            CreateAuthenticatedCallContext("/servicebroker.v1.BrokerService/ScheduleMessage", securityOptions: options),
            (_, _) =>
            {
                schedSendAllowed = true;
                return Task.FromResult(new ServiceProto.ScheduleMessageResponse());
            });
        Assert.IsTrue(schedSendAllowed);

        RpcException schedPublishDenied = await Assert.ThrowsExactlyAsync<RpcException>(() =>
            interceptor.UnaryServerHandler(
                new ServiceProto.ScheduleMessageRequest
                {
                    ScheduledMessage = new ServiceProto.ScheduledOutgoingMessage
                    {
                        OperationKind = ServiceProto.ScheduledOperationKind.Publish,
                        Message = new ServiceProto.OutgoingMessage
                        {
                            EnvelopeJsonUtf8 = UnsafeByteOperations.UnsafeWrap(SerializeEnvelope(serializer, [AdminEventUrn])),
                        },
                    },
                },
                CreateAuthenticatedCallContext("/servicebroker.v1.BrokerService/ScheduleMessage", securityOptions: options),
                (_, _) => Task.FromResult(new ServiceProto.ScheduleMessageResponse())));
        Assert.AreEqual(StatusCode.PermissionDenied, schedPublishDenied.StatusCode);

        // Cancel denied when AllowCancelSchedule == false
        RpcException cancelDenied = await Assert.ThrowsExactlyAsync<RpcException>(() =>
            interceptor.UnaryServerHandler(
                new ServiceProto.CancelScheduledMessageRequest { TokenId = Guid.CreateVersion7().ToString("D") },
                CreateAuthenticatedCallContext("/servicebroker.v1.BrokerService/CancelScheduledMessage", securityOptions: options),
                (_, _) => Task.FromResult(new ServiceProto.CancelScheduledMessageResponse())));
        Assert.AreEqual(StatusCode.PermissionDenied, cancelDenied.StatusCode);

        // Cancel allowed when AllowCancelSchedule == true
        BrokerSecurityOptions cancelAllowedOptions = CreateApiKeySecurityOptions(
            [new EndpointAclRule { Principal = "svc-checkout", AllowCancelSchedule = true }]);
        (BrokerAuthorizationInterceptor allowCancelInterceptor, _, _) = CreateInterceptor(cancelAllowedOptions);
        bool cancelCalled = false;
        await allowCancelInterceptor.UnaryServerHandler(
            new ServiceProto.CancelScheduledMessageRequest { TokenId = Guid.CreateVersion7().ToString("D") },
            CreateAuthenticatedCallContext("/servicebroker.v1.BrokerService/CancelScheduledMessage", securityOptions: cancelAllowedOptions),
            (_, _) =>
            {
                cancelCalled = true;
                return Task.FromResult(new ServiceProto.CancelScheduledMessageResponse());
            });
        Assert.IsTrue(cancelCalled);
    }

    [TestMethod]
    public async Task Interceptor_ConsumeStream_DeniesUnauthorizedBeforeContinuationAndPreloadsAllowedFrame()
    {
        BrokerSecurityOptions options = CreateApiKeySecurityOptions(
            [new EndpointAclRule { Principal = "svc-checkout", AllowConsume = [OrdersEndpoint] }]);
        (BrokerAuthorizationInterceptor interceptor, _, _) = CreateInterceptor(options);

        // Denied endpoint never invokes continuation.
        var deniedFrames = new StubAsyncStreamReader<ServiceProto.ConsumeClientFrame>(
        [
            new ServiceProto.ConsumeClientFrame
            {
                Init = new ServiceProto.ConsumeStreamInit { EndpointName = BillingEndpoint, InitialCredits = 4 },
            },
        ]);
        bool deniedContinuationCalled = false;
        RpcException deniedEx = await Assert.ThrowsExactlyAsync<RpcException>(() =>
            interceptor.DuplexStreamingServerHandler(
                deniedFrames,
                new StubServerStreamWriter<ServiceProto.ConsumeServerFrame>(),
                CreateAuthenticatedCallContext("/servicebroker.v1.BrokerService/ConsumeStream", securityOptions: options),
                (_, _, _) =>
                {
                    deniedContinuationCalled = true;
                    return Task.CompletedTask;
                }));
        Assert.AreEqual(StatusCode.PermissionDenied, deniedEx.StatusCode);
        Assert.IsFalse(deniedContinuationCalled);

        // Allowed endpoint replays exact initial frame followed by subsequent frames.
        var allowedFrames = new StubAsyncStreamReader<ServiceProto.ConsumeClientFrame>(
        [
            new ServiceProto.ConsumeClientFrame
            {
                Init = new ServiceProto.ConsumeStreamInit { EndpointName = OrdersEndpoint, InitialCredits = 4 },
            },
            new ServiceProto.ConsumeClientFrame
            {
                Credits = new ServiceProto.GrantCredits { AdditionalCredits = 2 },
            },
        ]);
        var receivedFrames = new List<ServiceProto.ConsumeClientFrame>();
        await interceptor.DuplexStreamingServerHandler(
            allowedFrames,
            new StubServerStreamWriter<ServiceProto.ConsumeServerFrame>(),
            CreateAuthenticatedCallContext("/servicebroker.v1.BrokerService/ConsumeStream", securityOptions: options),
            async (stream, _, ctx) =>
            {
                Assert.AreEqual("svc-checkout", ctx.GetBrokerPrincipal().PrincipalId);
                while (await stream.MoveNext(ctx.CancellationToken))
                {
                    receivedFrames.Add(stream.Current);
                }
            });

        Assert.AreEqual(2, receivedFrames.Count);
        Assert.AreEqual(OrdersEndpoint, receivedFrames[0].Init.EndpointName);
        Assert.AreEqual(2, receivedFrames[1].Credits.AdditionalCredits);
    }

    [TestMethod]
    public async Task Coordinator_DeliveryAckDenied_RollsBackZeroPoisonRecordsLogsAndPropagatesAuthz()
    {
        var serializer = new SystemTextJsonMessageSerializer();
        ReadOnlyMemory<byte> unauthorizedPublishBytes = SerializeEnvelope(serializer, [AdminEventUrn]);
        ReadOnlyMemory<byte> authorizedSendBytes = SerializeEnvelope(serializer, [OrdersEventUrn]);

        var ackCases = new (string Name, DeliveryAckPayload Ack)[]
        {
            (
                "downstream_sends",
                new DeliveryAckPayload(
                    "d-send",
                    DownstreamSends:
                    [
                        new DownstreamSendItem(OrdersEndpoint, null, authorizedSendBytes),
                        new DownstreamSendItem(SecretAclEndpoint, null, authorizedSendBytes),
                    ],
                    DownstreamPublishes: [],
                    ResponseEnvelopeJsonUtf8: ReadOnlyMemory<byte>.Empty)),
            (
                "downstream_publishes_envelope_fallback",
                new DeliveryAckPayload(
                    "d-pub",
                    DownstreamSends: [new DownstreamSendItem(OrdersEndpoint, null, authorizedSendBytes)],
                    DownstreamPublishes: [new DownstreamPublishItem([], null, unauthorizedPublishBytes, Envelope: null)],
                    ResponseEnvelopeJsonUtf8: ReadOnlyMemory<byte>.Empty)),
            (
                "downstream_schedules_send",
                new DeliveryAckPayload(
                    "d-sched-send",
                    DownstreamSends: [new DownstreamSendItem(OrdersEndpoint, null, authorizedSendBytes)],
                    DownstreamPublishes: [],
                    ResponseEnvelopeJsonUtf8: ReadOnlyMemory<byte>.Empty,
                    DownstreamSchedules:
                    [
                        new DownstreamScheduleItem(
                            Guid.CreateVersion7(),
                            ScheduledMessageOperationKind.Send,
                            SecretAclEndpoint,
                            null,
                            [],
                            authorizedSendBytes,
                            DateTimeOffset.UtcNow.AddMinutes(5),
                            Envelope: null),
                    ])),
            (
                "downstream_schedules_publish_envelope_fallback",
                new DeliveryAckPayload(
                    "d-sched-pub",
                    DownstreamSends: [],
                    DownstreamPublishes: [],
                    ResponseEnvelopeJsonUtf8: ReadOnlyMemory<byte>.Empty,
                    DownstreamSchedules:
                    [
                        new DownstreamScheduleItem(
                            Guid.CreateVersion7(),
                            ScheduledMessageOperationKind.Publish,
                            null,
                            null,
                            [],
                            unauthorizedPublishBytes,
                            DateTimeOffset.UtcNow.AddMinutes(5),
                            Envelope: null),
                    ])),
        };

        foreach ((string caseName, DeliveryAckPayload ackPayload) in ackCases)
        {
            var logs = new RecordingLoggerProvider();
            var deniedEvents = new ConcurrentQueue<KeyValuePair<string, object?>>();
            using var meterListener = new MeterListener();
            meterListener.InstrumentPublished = (instrument, listener) =>
            {
                if (string.Equals(instrument.Name, "servicebroker.authz.denied", StringComparison.Ordinal))
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            };
            meterListener.SetMeasurementEventCallback<long>((_, measurement, tags, _) =>
            {
                if (measurement > 0)
                {
                    foreach (KeyValuePair<string, object?> tag in tags)
                    {
                        deniedEvents.Enqueue(tag);
                    }
                }
            });
            meterListener.Start();

            IOptions<BrokerSecurityOptions> securityOptions = Options.Create(CreateApiKeySecurityOptions(
                [
                    new EndpointAclRule
                    {
                        Principal = "svc-checkout",
                        AllowConsume = [OrdersEndpoint],
                        AllowSend = [OrdersEndpoint],
                        AllowPublish = ["urn:message:orders:*"],
                        AllowScheduleSend = [OrdersEndpoint],
                        AllowSchedulePublish = ["urn:message:orders:*"],
                    },
                ]));
            var authorizer = new BrokerAuthorizer(
                new EndpointAclEvaluator(securityOptions),
                logs.CreateTypedLogger<BrokerAuthorizer>());

            TopologyModel model = TopologyModel.Build(new TopologyOptions
            {
                Endpoints = { new EndpointTopologyDefinition(OrdersEndpoint) },
            });
            var topologyProvider = new StubTopologyStateProvider(model);
            var transport = new StubReceiveTransport();
            ReceivedBrokerMessage msg1 = CreateReceivedMessage(serializer, [OrdersEventUrn], seq: 1);
            ReceivedBrokerMessage msg2 = CreateReceivedMessage(serializer, [OrdersEventUrn], seq: 2);
            transport.EnqueueBatch([msg1]);
            transport.EnqueueBatch([msg2]);

            var txFactory = new StubTransactionFactory();
            var dispatcher = new RecordingDispatcher();
            var scheduler = new RecordingScheduledMessageService();
            var poisonGuard = new PoisonMessageGuard();
            IOptions<SqlServerTransportOptions> transportOptions = Options.Create(new SqlServerTransportOptions
            {
                ConnectionString = "Server=localhost;Database=sb;Integrated Security=true;",
                MaxClientCreditsPerStream = 4,
                MaxTotalSqlReceiveWorkers = 4,
            });
            using var pipelineState = new ReceivePipelineState(transportOptions);
            using var lifetime = new StubHostApplicationLifetime();

            var settlementProcessor = new MessageSettlementProcessor(
                topologyProvider,
                transport,
                dispatcher,
                scheduler,
                transportOptions,
                serializer,
                new DeadLetterRouter(new StubDialogPool()),
                new DelayedRetryScheduler(new StubDelayedRetryStore(), transport, serializer),
                poisonGuard,
                pipelineState,
                authorizer,
                logs.CreateTypedLogger<MessageSettlementProcessor>());
            var worker = new EndpointReceiveWorker(
                topologyProvider,
                txFactory,
                transport,
                transportOptions,
                serializer,
                new ServiceBrokerSystemMessageHandler(transport),
                poisonGuard,
                settlementProcessor,
                pipelineState,
                logs.CreateTypedLogger<EndpointReceiveWorker>());
            var coordinator = new EndpointReceiveCoordinator(
                topologyProvider,
                pipelineState,
                worker,
                transportOptions,
                lifetime,
                logs.CreateTypedLogger<EndpointReceiveCoordinator>());

            var principal = new BrokerPrincipal(
                IsAuthenticated: true,
                PrincipalId: "svc-checkout",
                AuthenticationScheme: BrokerSecuritySchemes.GrpcApiKey,
                Roles: new HashSet<string>(["worker"], StringComparer.OrdinalIgnoreCase));

            // 2 workers with initialCredits=2, batchSize=1 so sibling worker teardown is also verified!
            using var session = new FakeConsumeDeliverySession(
                new ConsumeSessionInit(OrdersEndpoint, InitialCredits: 2, ReceiveBatchSize: 1, "c-1", "ut-app", principal));
            session.OnDeliverySent = delivered =>
            {
                if (delivered.MessageSequenceNumber == 1)
                {
                    // Capture principal attribution while stream is active.
                    ConnectedClientStreamDto client = pipelineState.GetConnectedClients().Single();
                    Assert.AreEqual("svc-checkout", client.PrincipalId);
                    Assert.AreEqual(BrokerSecuritySchemes.GrpcApiKey, client.AuthenticationScheme);
                    session.EnqueueClientEvent(new ConsumeClientEvent(ConsumeClientEventKind.Ack, DeliveryId: delivered.DeliveryId, Ack: ackPayload));
                }
            };

            BrokerAuthorizationException ex = await Assert.ThrowsExactlyAsync<BrokerAuthorizationException>(
                () => coordinator.RunStreamSessionAsync(session, TestContext.CancellationToken));

            Assert.AreEqual(BrokerAuthorizer.GenericDeniedMessage, ex.Message, $"Case '{caseName}' leaked non-generic message.");
            Assert.IsFalse(ex.Message.Contains(SecretAclEndpoint, StringComparison.OrdinalIgnoreCase));
            Assert.IsFalse(ex.Message.Contains("AllowSend", StringComparison.OrdinalIgnoreCase));
            Assert.AreEqual(0, dispatcher.SendCount, $"Case '{caseName}' executed downstream send.");
            Assert.AreEqual(0, dispatcher.PublishCount, $"Case '{caseName}' executed downstream publish.");
            Assert.AreEqual(0, scheduler.ScheduleCount, $"Case '{caseName}' executed downstream schedule.");
            Assert.AreEqual(0, txFactory.CommitCount, $"Case '{caseName}' committed SQL transaction.");
            Assert.IsTrue(txFactory.RollbackCount >= 1, $"Case '{caseName}' must roll back SQL transaction.");
            Assert.IsFalse(poisonGuard.ShouldQuarantine(msg1.ConversationHandle, msg1.MessageSequenceNumber, 1, out _, out _));
            Assert.IsFalse(poisonGuard.ShouldQuarantine(msg2.ConversationHandle, msg2.MessageSequenceNumber, 1, out _, out _));
            Assert.AreEqual(0, pipelineState.GetConnectedClients().Count, $"Case '{caseName}' leaked active connected client.");
            Assert.IsTrue(logs.Entries.Any(static e => e.EventId.Id == ServiceBrokerLogEventIds.GrpcAuthorizationDenied));
            Assert.IsTrue(logs.Entries.Any(static e => e.EventId.Id == ServiceBrokerLogEventIds.GrpcConsumeStreamTerminatedForAuthz));
            Assert.IsTrue(deniedEvents.Any(static tag => tag.Key == ServiceBrokerDiagnostics.Tags.ServiceBrokerAclOperation));

            RpcException? rpcEx = BrokerGrpcService.MapToRpcException(ex);
            Assert.IsNotNull(rpcEx);
            Assert.AreEqual(StatusCode.PermissionDenied, rpcEx.StatusCode);

            RpcException? authRpcEx = BrokerGrpcService.MapToRpcException(new BrokerAuthenticationException("bad token"));
            Assert.IsNotNull(authRpcEx);
            Assert.AreEqual(StatusCode.Unauthenticated, authRpcEx.StatusCode);
        }
    }

    [TestMethod]
    public async Task StartupHostedService_Emits6001And6002WarningsInExpectedModes()
    {
        var logs = new RecordingLoggerProvider();
        var noneSvc = new GrpcSecurityStartupHostedService(
            Options.Create(new BrokerSecurityOptions()),
            logs.CreateTypedLogger<GrpcSecurityStartupHostedService>(),
            new StubHostEnvironment { EnvironmentName = Environments.Production });
        await noneSvc.StartAsync(TestContext.CancellationToken);
        Assert.IsTrue(logs.Entries.Any(static e => e.EventId.Id == ServiceBrokerLogEventIds.AnonymousGrpcAuthWarning));

        var insecureLogs = new RecordingLoggerProvider();
        var insecureApiKeySvc = new GrpcSecurityStartupHostedService(
            Options.Create(CreateApiKeySecurityOptions([], requireTls: false)),
            insecureLogs.CreateTypedLogger<GrpcSecurityStartupHostedService>(),
            new StubHostEnvironment { EnvironmentName = Environments.Development });
        await insecureApiKeySvc.StartAsync(TestContext.CancellationToken);
        Assert.IsTrue(insecureLogs.Entries.Any(static e => e.EventId.Id == ServiceBrokerLogEventIds.InsecureGrpcCredentialsWarning));
    }

    [TestMethod]
    public void SecurityRegistration_DoesNotSetGlobalDefaultChallengeSchemeOrFallbackPolicy()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddOptions<BrokerSecurityOptions>()
            .Configure(opt => opt.Grpc.Mode = GrpcAuthMode.ApiKey);
        services.AddServiceBrokerGrpcSecurity(GrpcAuthMode.ApiKey);

        using ServiceProvider sp = services.BuildServiceProvider();
        IOptions<AuthenticationOptions> authOptions = sp.GetRequiredService<IOptions<AuthenticationOptions>>();
        Assert.IsNull(authOptions.Value.DefaultScheme);
        Assert.IsNull(authOptions.Value.DefaultAuthenticateScheme);
        Assert.IsNull(authOptions.Value.DefaultChallengeScheme);
        Assert.IsNull(authOptions.Value.DefaultForbidScheme);
        Assert.IsTrue(authOptions.Value.Schemes.Any(static s => s.Name == BrokerSecuritySchemes.GrpcApiKey));
        Assert.IsFalse(authOptions.Value.Schemes.Any(static s => s.Name == BrokerSecuritySchemes.GrpcJwtBearer));
        Assert.IsFalse(authOptions.Value.Schemes.Any(static s => s.Name == BrokerSecuritySchemes.GrpcCertificate));
    }

    [TestMethod]
    public void MutualTlsCertificateValidator_ValidatesSelfSignedPinningAndMapping()
    {
        using var rsa = RSA.Create(2048);
        var req = new CertificateRequest("CN=orders-worker", rsa, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
        var sanBuilder = new SubjectAlternativeNameBuilder();
        sanBuilder.AddDnsName("orders-worker.internal");
        req.CertificateExtensions.Add(sanBuilder.Build());
        using X509Certificate2 cert = req.CreateSelfSigned(
            DateTimeOffset.UtcNow.AddDays(-1),
            DateTimeOffset.UtcNow.AddDays(30));

        // Disallowed self-signed fails.
        var disallowed = new MutualTlsCertificateValidator(Options.Create(new BrokerSecurityOptions
        {
            Grpc = new GrpcSecurityOptions
            {
                Mode = GrpcAuthMode.MutualTls,
                MutualTls = new MutualTlsSecurityOptions
                {
                    AllowSelfSignedCertificates = false,
                    ClientCertificateMappings =
                    [
                        new ClientCertificatePrincipalMapping
                        {
                            Principal = "orders-worker",
                            Thumbprint = cert.GetCertHashString(HashAlgorithmName.SHA256),
                        },
                    ],
                },
            },
        }));
        Assert.IsFalse(disallowed.TryValidate(cert, out _, out _));

        // Allowed self-signed pinned by SHA-256 thumbprint + CN + SAN DNS succeeds.
        var allowed = new MutualTlsCertificateValidator(Options.Create(new BrokerSecurityOptions
        {
            Grpc = new GrpcSecurityOptions
            {
                Mode = GrpcAuthMode.MutualTls,
                MutualTls = new MutualTlsSecurityOptions
                {
                    AllowSelfSignedCertificates = true,
                    CheckCertificateRevocation = false,
                    ClientCertificateMappings =
                    [
                        new ClientCertificatePrincipalMapping
                        {
                            Principal = "orders-worker",
                            Thumbprint = cert.GetCertHashString(HashAlgorithmName.SHA256),
                            SubjectCommonName = "orders-worker",
                            SanDnsName = "orders-worker.internal",
                            Roles = ["consumer"],
                        },
                    ],
                },
            },
        }));
        Assert.IsTrue(allowed.TryValidate(cert, out ClaimsPrincipal? principal, out string? error), error);
        Assert.IsNotNull(principal);
        Assert.AreEqual("orders-worker", principal.FindFirstValue(ClaimTypes.NameIdentifier));
        Assert.IsTrue(principal.IsInRole("consumer"));
    }

    [TestMethod]
    public void MonitoringHtml_ContainsPrincipalColumnEscapedRenderingColspan6AndNoExternalResources()
    {
        Assembly serviceAssembly = typeof(ServiceBroker.Net.Service.ServiceBrokerServiceExtensions).Assembly;
        using Stream? stream = serviceAssembly.GetManifestResourceStream("ServiceBroker.Net.Service.WebUi.monitoring.html");
        Assert.IsNotNull(stream);
        using var reader = new StreamReader(stream, Encoding.UTF8);
        string html = reader.ReadToEnd();

        Assert.IsTrue(html.Contains("<th>Principal</th>", StringComparison.Ordinal));
        Assert.IsTrue(html.Contains("colspan=\"6\"", StringComparison.Ordinal));
        Assert.IsTrue(html.Contains("esc(c.authenticationScheme || 'None')", StringComparison.Ordinal));
        Assert.IsTrue(html.Contains("esc(c.principalId || '(anonymous)')", StringComparison.Ordinal));
        Assert.IsFalse(html.Contains("<script src=", StringComparison.OrdinalIgnoreCase));
        Assert.IsFalse(html.Contains("href=\"http", StringComparison.OrdinalIgnoreCase));
    }

    public TestContext TestContext { get; set; } = null!;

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

    private sealed class StubHostEnvironment : IHostEnvironment
    {
        public string EnvironmentName { get; set; } = Environments.Development;
        public string ApplicationName { get; set; } = "ServiceBroker.Net.Tests";
        public string ContentRootPath { get; set; } = AppContext.BaseDirectory;
        public Microsoft.Extensions.FileProviders.IFileProvider ContentRootFileProvider { get; set; } =
            new Microsoft.Extensions.FileProviders.NullFileProvider();
    }

    private sealed class StubHostApplicationLifetime : IHostApplicationLifetime, IDisposable
    {
        private readonly CancellationTokenSource _stopping = new();
        public CancellationToken ApplicationStarted => CancellationToken.None;
        public CancellationToken ApplicationStopping => _stopping.Token;
        public CancellationToken ApplicationStopped => CancellationToken.None;
        public void StopApplication() => _stopping.Cancel();
        public void Dispose() => _stopping.Dispose();
    }

    private sealed class StubTopologyStateProvider(TopologyModel model) : ITopologyStateProvider
    {
        public string ServiceInstanceId => "wave3-ut-svc";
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
        public int ResolveCalls { get; private set; }
        public MessageRoutingContext? LastRoutingContext { get; private set; }
        public IReadOnlyList<string> SubscriberServiceUris { get; set; } = [];
        public Exception? ResolveException { get; set; }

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
            CancellationToken cancellationToken = default)
        {
            ResolveCalls++;
            if (ResolveException is not null)
            {
                throw ResolveException;
            }

            LastRoutingContext = getRoutingContext();
            return Task.FromResult(SubscriberServiceUris);
        }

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

    private sealed class StubAsyncStreamReader<T>(IReadOnlyList<T> items) : IAsyncStreamReader<T>
    {
        private int _index = -1;
        public T Current => items[_index];
        public Task<bool> MoveNext(CancellationToken cancellationToken)
        {
            _index++;
            return Task.FromResult(_index < items.Count);
        }
    }

    private sealed class StubServerStreamWriter<T> : IServerStreamWriter<T>
    {
        public WriteOptions? WriteOptions { get; set; }
        public Task WriteAsync(T message) => Task.CompletedTask;
        public Task WriteAsync(T message, CancellationToken cancellationToken) => Task.CompletedTask;
    }

    private sealed class FakeConsumeDeliverySession(ConsumeSessionInit init) : IConsumeDeliverySession
    {
        private readonly Channel<ConsumeClientEvent> _events = Channel.CreateUnbounded<ConsumeClientEvent>();
        public ConsumeSessionInit Init { get; } = init;
        public Action<DeliveredBrokerMessage>? OnDeliverySent { get; set; }

        public void EnqueueClientEvent(ConsumeClientEvent clientEvent) => _events.Writer.TryWrite(clientEvent);

        public async IAsyncEnumerable<ConsumeClientEvent> ReadClientEventsAsync(
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await foreach (ConsumeClientEvent item in _events.Reader.ReadAllAsync(cancellationToken).ConfigureAwait(false))
            {
                yield return item;
            }
        }

        public Task SendDeliveryAsync(DeliveredBrokerMessage delivery, CancellationToken cancellationToken)
        {
            OnDeliverySent?.Invoke(delivery);
            return Task.CompletedTask;
        }

        public Task SendLeaseExtendedAsync(string deliveryId, DateTimeOffset newLeaseExpiresAt, CancellationToken cancellationToken) =>
            Task.CompletedTask;

        public Task TrySendDrainingAsync(string reason, CancellationToken cancellationToken) => Task.CompletedTask;

        public void Dispose() => _events.Writer.TryComplete();
    }

    private sealed class StubTransactionFactory : IBrokerTransactionFactory
    {
        private int _commits;
        private int _rollbacks;
        public int CommitCount => Volatile.Read(ref _commits);
        public int RollbackCount => Volatile.Read(ref _rollbacks);

        public ValueTask<IBrokerConnectionSession> OpenSessionAsync(bool ensureXactAbortOff = false, CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerConnectionSession>(new StubSession(this));

        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new StubTransaction(this));

        public ValueTask<IBrokerTransactionContext> BeginAutonomousTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new StubTransaction(this));

        public async Task ExecuteAutonomousAsync(Func<IBrokerTransactionContext, CancellationToken, Task> action, CancellationToken cancellationToken = default)
        {
            await using IBrokerTransactionContext tx = await BeginAutonomousTransactionAsync(cancellationToken).ConfigureAwait(false);
            await action(tx, cancellationToken).ConfigureAwait(false);
            await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
        }

        public async Task<TResult> ExecuteAutonomousAsync<TResult>(Func<IBrokerTransactionContext, CancellationToken, Task<TResult>> action, CancellationToken cancellationToken = default)
        {
            await using IBrokerTransactionContext tx = await BeginAutonomousTransactionAsync(cancellationToken).ConfigureAwait(false);
            TResult result = await action(tx, cancellationToken).ConfigureAwait(false);
            await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
            return result;
        }

        private sealed class StubSession(StubTransactionFactory owner) : IBrokerConnectionSession
        {
            public bool IsOpen => true;
            public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
                ValueTask.FromResult<IBrokerTransactionContext>(new StubTransaction(owner));
            public void ClearPoolOnTransientError(Exception exception)
            {
            }
            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }

        private sealed class StubTransaction(StubTransactionFactory owner) : IBrokerTransactionContext
        {
            private int _completed;
            public Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.CompletedTask;
            public Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.FromResult(true);
            public Task CommitAsync(CancellationToken cancellationToken = default)
            {
                if (Interlocked.Exchange(ref _completed, 1) == 0)
                {
                    Interlocked.Increment(ref owner._commits);
                }

                return Task.CompletedTask;
            }
            public Task RollbackAsync(CancellationToken cancellationToken = default) => SafeRollbackAsync();
            public Task SafeRollbackAsync()
            {
                if (Interlocked.Exchange(ref _completed, 1) == 0)
                {
                    Interlocked.Increment(ref owner._rollbacks);
                }

                return Task.CompletedTask;
            }
            public ValueTask DisposeAsync()
            {
                if (Interlocked.Exchange(ref _completed, 1) == 0)
                {
                    Interlocked.Increment(ref owner._rollbacks);
                }

                return ValueTask.CompletedTask;
            }
        }
    }

    private sealed class StubReceiveTransport : IServiceBrokerTransport
    {
        private readonly ConcurrentQueue<IReadOnlyList<ReceivedBrokerMessage>> _batches = new();
        public void EnqueueBatch(IReadOnlyList<ReceivedBrokerMessage> batch) => _batches.Enqueue(batch);

        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public async Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(
            IBrokerTransactionContext transaction,
            string schemaName,
            string queueName,
            int batchSize,
            int waitTimeoutMs,
            CancellationToken cancellationToken = default)
        {
            if (_batches.TryDequeue(out IReadOnlyList<ReceivedBrokerMessage>? batch))
            {
                return batch;
            }

            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken).ConfigureAwait(false);
            return [];
        }

        public Task<Guid> BeginDialogAsync(
            IBrokerTransactionContext transaction,
            string fromServiceUri,
            string toServiceUri,
            string contractUri,
            bool enableEncryption = false,
            int? lifetimeSeconds = null,
            string? brokerInstanceSpecifier = null,
            Guid? relatedConversationGroupId = null,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(Guid.CreateVersion7());
        public Task SendAsync(
            IBrokerTransactionContext transaction,
            Guid conversationHandle,
            string messageTypeUri,
            ReadOnlyMemory<byte> messageBody,
            CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task SendMulticastAsync(
            IBrokerTransactionContext transaction,
            IReadOnlyList<Guid> conversationHandles,
            string messageTypeUri,
            ReadOnlyMemory<byte> messageBody,
            CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task EndConversationAsync(
            IBrokerTransactionContext transaction,
            Guid conversationHandle,
            int? errorCode = null,
            string? errorDescription = null,
            CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task BeginConversationTimerAsync(
            IBrokerTransactionContext transaction,
            Guid conversationHandle,
            int timeoutSeconds,
            CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class RecordingDispatcher : IBrokerMessageDispatcher
    {
        private int _sends;
        private int _publishes;
        public int SendCount => Volatile.Read(ref _sends);
        public int PublishCount => Volatile.Read(ref _publishes);

        public Task SendAsync(string endpointName, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _sends);
            return Task.CompletedTask;
        }
        public Task SendOnTransactionAsync(IBrokerTransactionContext transaction, string targetServiceUri, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _sends);
            return Task.CompletedTask;
        }
        public Task<PublishDispatchResult> PublishAsync(IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _publishes);
            return Task.FromResult(new PublishDispatchResult(1, RoutedToAlternate: false));
        }
        public Task<PublishDispatchResult> PublishOnTransactionAsync(IBrokerTransactionContext transaction, IReadOnlyList<string> messageTypes, ReadOnlyMemory<byte> envelopeUtf8Bytes, string? partitionKey = null, MessageEnvelope? parsedEnvelope = null, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _publishes);
            return Task.FromResult(new PublishDispatchResult(1, RoutedToAlternate: false));
        }
        public Task SendBatchAsync(IReadOnlyList<(string EndpointName, ReadOnlyMemory<byte> EnvelopeUtf8Bytes, string? PartitionKey)> messages, CancellationToken cancellationToken = default)
        {
            Interlocked.Add(ref _sends, messages.Count);
            return Task.CompletedTask;
        }
        public Task PublishBatchAsync(IReadOnlyList<PublishBatchItem> messages, CancellationToken cancellationToken = default)
        {
            Interlocked.Add(ref _publishes, messages.Count);
            return Task.CompletedTask;
        }
    }

    private sealed class RecordingScheduledMessageService : IScheduledMessageService
    {
        private int _schedules;
        public int ScheduleCount => Volatile.Read(ref _schedules);

        public Task<ScheduledMessageResult> ScheduleAsync(ScheduleMessageCommand command, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _schedules);
            return Task.FromResult(new ScheduledMessageResult(Guid.CreateVersion7(), Guid.CreateVersion7(), command.ScheduledEnqueueTimeUtc, DispatchedImmediately: false));
        }

        public Task<ScheduledMessageResult> ScheduleOnTransactionAsync(IBrokerTransactionContext transaction, ScheduleMessageCommand command, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _schedules);
            return Task.FromResult(new ScheduledMessageResult(Guid.CreateVersion7(), Guid.CreateVersion7(), command.ScheduledEnqueueTimeUtc, DispatchedImmediately: false));
        }

        public Task<bool> CancelAsync(Guid tokenId, CancellationToken cancellationToken = default) => Task.FromResult(false);
    }

    private sealed class StubDialogPool : IDialogPool
    {
        public long RotationCount => 0;
        public long NewBrokerRecoveryCount => 0;
        public int SelectSlot(string? partitionKey, string? targetServiceOrEndpoint = null) => 0;
        public Task CaptureServiceBrokerGuidAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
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

    private sealed class StubDelayedRetryStore : IDelayedRetryStore
    {
        public Task InsertAsync(
            IBrokerTransactionContext transaction,
            string schemaName,
            Guid conversationHandle,
            string targetService,
            string? partitionKey,
            ReadOnlyMemory<byte> envelopeBody,
            DateTime scheduledAtUtc,
            DateTime dueAtUtc,
            int attemptNumber,
            CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task<DelayedRetryEntry?> DeleteAndReturnAsync(
            IBrokerTransactionContext transaction,
            string schemaName,
            Guid conversationHandle,
            CancellationToken cancellationToken = default) =>
            Task.FromResult<DelayedRetryEntry?>(null);
    }

    private sealed class RecordingLoggerProvider : ILoggerProvider
    {
        public ConcurrentQueue<(LogLevel Level, EventId EventId, string Message)> Entries { get; } = new();
        public ILogger CreateLogger(string categoryName) => new RecordingLogger(Entries);
        public ILogger<T> CreateTypedLogger<T>() => new TypedRecordingLogger<T>(Entries);
        public void Dispose()
        {
        }

        private sealed class RecordingLogger(ConcurrentQueue<(LogLevel, EventId, string)> entries) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => true;
            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
                entries.Enqueue((logLevel, eventId, formatter(state, exception)));
        }

        private sealed class TypedRecordingLogger<T>(ConcurrentQueue<(LogLevel, EventId, string)> entries) : ILogger<T>
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => true;
            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
                entries.Enqueue((logLevel, eventId, formatter(state, exception)));
        }
    }
}
