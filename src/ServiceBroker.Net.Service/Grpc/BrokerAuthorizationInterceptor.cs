using Google.Protobuf.Collections;
using Grpc.Core;
using Grpc.Core.Interceptors;
using Microsoft.AspNetCore.Authentication;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Protocol.V1;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Security;

namespace ServiceBroker.Net.Service.Grpc;

/// <summary>
/// gRPC server interceptor that authenticates requests using the active named ASP.NET Core scheme
/// and enforces per-endpoint and per-message-type ACLs across all 9 <c>BrokerService</c> RPCs.
/// </summary>
internal sealed partial class BrokerAuthorizationInterceptor(
    IOptions<BrokerSecurityOptions> securityOptions,
    BrokerPrincipalResolver principalResolver,
    IBrokerAuthorizer authorizer,
    ISubscriptionRegistry subscriptionRegistry,
    ITopologyStateProvider topologyStateProvider,
    IMessageSerializer serializer,
    ILogger<BrokerAuthorizationInterceptor> logger) : Interceptor
{
    private const string GenericUnauthenticatedMessage = "Authentication required.";

    private readonly IOptions<BrokerSecurityOptions> _securityOptions =
        securityOptions ?? throw new ArgumentNullException(nameof(securityOptions));
    private readonly BrokerPrincipalResolver _principalResolver =
        principalResolver ?? throw new ArgumentNullException(nameof(principalResolver));
    private readonly IBrokerAuthorizer _authorizer =
        authorizer ?? throw new ArgumentNullException(nameof(authorizer));
    private readonly ISubscriptionRegistry _subscriptionRegistry =
        subscriptionRegistry ?? throw new ArgumentNullException(nameof(subscriptionRegistry));
    private readonly ITopologyStateProvider _topologyStateProvider =
        topologyStateProvider ?? throw new ArgumentNullException(nameof(topologyStateProvider));
    private readonly IMessageSerializer _serializer =
        serializer ?? throw new ArgumentNullException(nameof(serializer));
    private readonly ILogger<BrokerAuthorizationInterceptor> _logger =
        logger ?? throw new ArgumentNullException(nameof(logger));

    public override async Task<TResponse> UnaryServerHandler<TRequest, TResponse>(
        TRequest request,
        ServerCallContext context,
        UnaryServerMethod<TRequest, TResponse> continuation)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(continuation);

        GrpcSecurityOptions grpcOptions = _securityOptions.Value.Grpc;
        if (grpcOptions.Mode == GrpcAuthMode.None)
        {
            context.SetBrokerPrincipal(BrokerPrincipal.Anonymous);
            return await continuation(request, context).ConfigureAwait(false);
        }

        // Authenticate strictly BEFORE inspecting or validating any payload fields.
        BrokerPrincipal principal = await AuthenticateAsync(grpcOptions, context).ConfigureAwait(false);

        try
        {
            await AuthorizeUnaryRequestAsync(request, principal, context.CancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (BrokerGrpcService.MapToRpcException(ex) is { } rpcEx)
        {
            if (rpcEx.StatusCode == StatusCode.Unavailable && SqlTransientErrorDetector.IsSqlException(ex) && _logger.IsEnabled(LogLevel.Warning))
            {
                string summary = SqlTransientErrorDetector.FormatSafeSummary(ex);
                LogGrpcSqlUnavailable(_logger, context.Method, summary);
            }

            throw rpcEx;
        }

        return await continuation(request, context).ConfigureAwait(false);
    }

    public override async Task DuplexStreamingServerHandler<TRequest, TResponse>(
        IAsyncStreamReader<TRequest> requestStream,
        IServerStreamWriter<TResponse> responseStream,
        ServerCallContext context,
        DuplexStreamingServerMethod<TRequest, TResponse> continuation)
    {
        ArgumentNullException.ThrowIfNull(requestStream);
        ArgumentNullException.ThrowIfNull(responseStream);
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(continuation);

        GrpcSecurityOptions grpcOptions = _securityOptions.Value.Grpc;
        if (grpcOptions.Mode == GrpcAuthMode.None)
        {
            context.SetBrokerPrincipal(BrokerPrincipal.Anonymous);
            await continuation(requestStream, responseStream, context).ConfigureAwait(false);
            return;
        }

        // Authenticate strictly BEFORE reading any stream frame.
        BrokerPrincipal principal = await AuthenticateAsync(grpcOptions, context).ConfigureAwait(false);

        if (requestStream is not IAsyncStreamReader<ConsumeClientFrame> frameStream)
        {
            await continuation(requestStream, responseStream, context).ConfigureAwait(false);
            return;
        }

        if (!await frameStream.MoveNext(context.CancellationToken).ConfigureAwait(false))
        {
            return;
        }

        ConsumeClientFrame firstFrame = frameStream.Current;
        if (firstFrame.FrameCase != ConsumeClientFrame.FrameOneofCase.Init || firstFrame.Init is null)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "First ConsumeStream frame must be ConsumeStreamInit."));
        }

        try
        {
            _authorizer.Authorize(principal, BrokerAclOperation.Consume, firstFrame.Init.EndpointName);
        }
        catch (BrokerAuthorizationException)
        {
            throw new RpcException(new Status(StatusCode.PermissionDenied, BrokerAuthorizer.GenericDeniedMessage));
        }

        var preloadedStream = (IAsyncStreamReader<TRequest>)(object)new PreloadedAsyncStreamReader<ConsumeClientFrame>(firstFrame, frameStream);
        await continuation(preloadedStream, responseStream, context).ConfigureAwait(false);
    }

    private async Task<BrokerPrincipal> AuthenticateAsync(GrpcSecurityOptions grpcOptions, ServerCallContext context)
    {
        string activeScheme = BrokerSecuritySchemes.ResolveScheme(grpcOptions.Mode)
            ?? throw new RpcException(new Status(StatusCode.Unauthenticated, GenericUnauthenticatedMessage));

        HttpContext httpContext = context.GetHttpContext()
            ?? throw CreateAuthenticationFailure(activeScheme, context.Method, "Missing HTTP context.");

        if (grpcOptions.RequireTls && !httpContext.Request.IsHttps)
        {
            throw CreateAuthenticationFailure(activeScheme, context.Method, "TLS is required.");
        }

        AuthenticateResult authResult = await httpContext.AuthenticateAsync(activeScheme).ConfigureAwait(false);
        if (!authResult.Succeeded || authResult.Principal is null)
        {
            throw CreateAuthenticationFailure(activeScheme, context.Method, "Authentication failed.");
        }

        BrokerPrincipal principal = _principalResolver.Resolve(authResult.Principal, activeScheme);
        if (!principal.IsAuthenticated)
        {
            throw CreateAuthenticationFailure(activeScheme, context.Method, "Principal could not be resolved.");
        }

        context.SetBrokerPrincipal(principal);
        ServiceBrokerMetrics.RecordAuthenticationAttempt(activeScheme, "succeeded");
        LogAuthenticationSucceeded(_logger, principal.PrincipalId, principal.AuthenticationScheme, context.Method);
        return principal;
    }

    private RpcException CreateAuthenticationFailure(string scheme, string method, string safeReason)
    {
        ServiceBrokerMetrics.RecordAuthenticationAttempt(scheme, "failed");
        LogAuthenticationFailed(_logger, scheme, method, safeReason);
        return new RpcException(new Status(StatusCode.Unauthenticated, GenericUnauthenticatedMessage));
    }

    private async Task AuthorizeUnaryRequestAsync<TRequest>(
        TRequest request,
        BrokerPrincipal principal,
        CancellationToken cancellationToken)
    {
        switch (request)
        {
            case RegisterEndpointRequest registerRequest:
                _authorizer.Authorize(principal, BrokerAclOperation.RegisterEndpoint, registerRequest.EndpointName);
                break;

            case UnregisterEndpointRequest unregisterRequest:
                _authorizer.Authorize(principal, BrokerAclOperation.RegisterEndpoint, unregisterRequest.EndpointName);
                break;

            case SendRequest sendRequest:
                if (sendRequest.Message is not null)
                {
                    _authorizer.Authorize(principal, BrokerAclOperation.Send, sendRequest.Message.EndpointName);
                }

                break;

            case SendBatchRequest sendBatchRequest:
                for (int i = 0; i < sendBatchRequest.Messages.Count; i++)
                {
                    _authorizer.Authorize(principal, BrokerAclOperation.Send, sendBatchRequest.Messages[i].EndpointName);
                }

                break;

            case PublishRequest publishRequest:
                if (publishRequest.Message is not null)
                {
                    AuthorizePublishMessage(principal, BrokerAclOperation.Publish, publishRequest.Message);
                }

                break;

            case PublishBatchRequest publishBatchRequest:
                for (int i = 0; i < publishBatchRequest.Messages.Count; i++)
                {
                    AuthorizePublishMessage(principal, BrokerAclOperation.Publish, publishBatchRequest.Messages[i]);
                }

                break;

            case BrokerRequestMessage brokerRequest:
                await AuthorizeRequestRpcAsync(principal, brokerRequest, cancellationToken).ConfigureAwait(false);
                break;

            case ScheduleMessageRequest scheduleRequest:
                AuthorizeScheduleRpc(principal, scheduleRequest);
                break;

            case CancelScheduledMessageRequest:
                _authorizer.Authorize(principal, BrokerAclOperation.CancelSchedule, target: null);
                break;

            case UpsertRecurringScheduleRequest upsertRequest:
                AuthorizeUpsertRecurringScheduleRpc(principal, upsertRequest);
                break;

            case RecurringScheduleKeyRequest keyRequest:
                _authorizer.Authorize(principal, BrokerAclOperation.ManageRecurringSchedule, keyRequest.ScheduleKey);
                break;
        }
    }

    private void AuthorizePublishMessage(
        BrokerPrincipal principal,
        BrokerAclOperation operation,
        OutgoingMessage message)
    {
        IReadOnlyList<string> effectiveTypes = ResolveEffectiveMessageTypes(
            message.MessageTypes,
            message.EnvelopeJsonUtf8.Memory);
        _authorizer.AuthorizeAllMessageTypes(principal, operation, effectiveTypes);
    }

    private async Task AuthorizeRequestRpcAsync(
        BrokerPrincipal principal,
        BrokerRequestMessage brokerRequest,
        CancellationToken cancellationToken)
    {
        if (!string.IsNullOrWhiteSpace(brokerRequest.DestinationEndpoint))
        {
            _authorizer.Authorize(principal, BrokerAclOperation.Request, brokerRequest.DestinationEndpoint);
            return;
        }

        // Fast-deny before subscription lookup so unauthorized callers cannot probe registered endpoints.
        if (!_authorizer.HasAnyAllowRule(principal, BrokerAclOperation.Request))
        {
            _authorizer.Authorize(principal, BrokerAclOperation.Request, target: null);
        }

        if (brokerRequest.EnvelopeJsonUtf8.IsEmpty)
        {
            return;
        }

        MessageEnvelope? envelope = EnvelopeRoutingKeyReconciler.TryPeekEnvelope(_serializer, brokerRequest.EnvelopeJsonUtf8.Memory);
        if (envelope is null || envelope.MessageTypes.Count == 0)
        {
            return;
        }

        IReadOnlyList<string> subscriberServiceUris = await _subscriptionRegistry
            .ResolveSubscriberServicesAsync(
                _topologyStateProvider.CurrentModel.SchemaName,
                envelope.MessageTypes,
                () => new MessageRoutingContext(
                    SubscriptionRouteMatcher.ResolveEffectiveRoutingKey(explicitRoutingKey: null, envelope),
                    envelope.Headers),
                cancellationToken)
            .ConfigureAwait(false);

        for (int i = 0; i < subscriberServiceUris.Count; i++)
        {
            string? endpointName = _topologyStateProvider.TryExtractEndpointName(subscriberServiceUris[i], out string? extracted)
                ? extracted
                : null;
            _authorizer.Authorize(principal, BrokerAclOperation.Request, endpointName);
        }
    }

    private void AuthorizeScheduleRpc(BrokerPrincipal principal, ScheduleMessageRequest scheduleRequest)
    {
        ScheduledOutgoingMessage? scheduled = scheduleRequest.ScheduledMessage;
        if (scheduled?.Message is null)
        {
            return;
        }

        if (scheduled.OperationKind == ScheduledOperationKind.Send)
        {
            _authorizer.Authorize(principal, BrokerAclOperation.ScheduleSend, scheduled.Message.EndpointName);
        }
        else if (scheduled.OperationKind == ScheduledOperationKind.Publish)
        {
            AuthorizePublishMessage(principal, BrokerAclOperation.SchedulePublish, scheduled.Message);
        }
    }

    private void AuthorizeUpsertRecurringScheduleRpc(BrokerPrincipal principal, UpsertRecurringScheduleRequest upsertRequest)
    {
        _authorizer.Authorize(principal, BrokerAclOperation.ManageRecurringSchedule, upsertRequest.ScheduleKey);

        if (upsertRequest.OperationKind == ScheduledOperationKind.Send && upsertRequest.Message is not null)
        {
            _authorizer.Authorize(principal, BrokerAclOperation.ScheduleSend, upsertRequest.Message.EndpointName);
            return;
        }

        if (upsertRequest.OperationKind == ScheduledOperationKind.Publish && upsertRequest.Message is not null)
        {
            AuthorizePublishMessage(principal, BrokerAclOperation.SchedulePublish, upsertRequest.Message);
            return;
        }

        // Fail closed on malformed/missing operation kind or message payload before reaching handler validation.
        if (!_authorizer.HasAnyAllowRule(principal, BrokerAclOperation.ScheduleSend)
            && !_authorizer.HasAnyAllowRule(principal, BrokerAclOperation.SchedulePublish))
        {
            _authorizer.Authorize(principal, BrokerAclOperation.ScheduleSend, target: null);
        }
    }

    private IReadOnlyList<string> ResolveEffectiveMessageTypes(
        RepeatedField<string> protoMessageTypes,
        ReadOnlyMemory<byte> envelopeJsonUtf8)
    {
        if (protoMessageTypes.Count > 0)
        {
            return protoMessageTypes;
        }

        MessageEnvelope? envelope = EnvelopeRoutingKeyReconciler.TryPeekEnvelope(_serializer, envelopeJsonUtf8);
        return envelope?.MessageTypes ?? [];
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.GrpcSqlUnavailable,
        EventName = "GrpcSqlUnavailable",
        Level = LogLevel.Warning,
        Message = "gRPC call '{Method}' failed because SQL Server is unavailable. Returned neutral Unavailable status to client. Cause: {Summary}")]
    private static partial void LogGrpcSqlUnavailable(ILogger logger, string method, string summary);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.GrpcAuthenticationSucceeded,
        EventName = "GrpcAuthenticationSucceeded",
        Level = LogLevel.Debug,
        Message = "gRPC authentication succeeded for principal '{PrincipalId}' (scheme '{AuthenticationScheme}') invoking '{Method}'.")]
    private static partial void LogAuthenticationSucceeded(
        ILogger logger,
        string principalId,
        string authenticationScheme,
        string method);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.GrpcAuthenticationFailed,
        EventName = "GrpcAuthenticationFailed",
        Level = LogLevel.Warning,
        Message = "gRPC authentication failed for scheme '{AuthenticationScheme}' invoking '{Method}': {Reason}")]
    private static partial void LogAuthenticationFailed(
        ILogger logger,
        string authenticationScheme,
        string method,
        string reason);
}
