using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using Grpc.Core;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Protocol.V1;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Security;

namespace ServiceBroker.Net.Service.Grpc;

/// <summary>
/// gRPC server implementation of <c>servicebroker.v1.BrokerService</c> (<c>ADR-011</c>, <c>SPEC-05</c> Section 8).
/// </summary>
internal sealed partial class BrokerGrpcService : BrokerService.BrokerServiceBase
{
    private readonly ITopologyStateProvider _topologyStateProvider;
    private readonly IBrokerMessageDispatcher _dispatcher;
    private readonly IScheduledMessageService _scheduledMessageService;
    private readonly ISubscriptionRegistry _subscriptionRegistry;
    private readonly IRequestCoordinator _requestCoordinator;
    private readonly IEndpointReceiveCoordinator _receiveCoordinator;
    private readonly ITemporaryEndpointManager? _temporaryEndpointManager;
    private readonly IRecurringScheduleService? _recurringScheduleService;
    private readonly SqlServerTransportOptions _options;
    private readonly IMessageSerializer _serializer;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<BrokerGrpcService>? _logger;

    public BrokerGrpcService(
        ITopologyStateProvider topologyStateProvider,
        IBrokerMessageDispatcher dispatcher,
        IScheduledMessageService scheduledMessageService,
        ISubscriptionRegistry subscriptionRegistry,
        IRequestCoordinator requestCoordinator,
        IEndpointReceiveCoordinator receiveCoordinator,
        IOptions<SqlServerTransportOptions> options,
        IMessageSerializer serializer,
        TimeProvider? timeProvider = null,
        ITemporaryEndpointManager? temporaryEndpointManager = null,
        IRecurringScheduleService? recurringScheduleService = null,
        ILogger<BrokerGrpcService>? logger = null)
    {
        ArgumentNullException.ThrowIfNull(topologyStateProvider);
        ArgumentNullException.ThrowIfNull(dispatcher);
        ArgumentNullException.ThrowIfNull(scheduledMessageService);
        ArgumentNullException.ThrowIfNull(subscriptionRegistry);
        ArgumentNullException.ThrowIfNull(requestCoordinator);
        ArgumentNullException.ThrowIfNull(receiveCoordinator);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(serializer);

        _topologyStateProvider = topologyStateProvider;
        _dispatcher = dispatcher;
        _scheduledMessageService = scheduledMessageService;
        _subscriptionRegistry = subscriptionRegistry;
        _requestCoordinator = requestCoordinator;
        _receiveCoordinator = receiveCoordinator;
        _options = options.Value;
        _serializer = serializer;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _temporaryEndpointManager = temporaryEndpointManager;
        _recurringScheduleService = recurringScheduleService;
        _logger = logger;
    }

    public override async Task<RegisterEndpointResponse> RegisterEndpoint(
        RegisterEndpointRequest request,
        ServerCallContext context)
    {
        ThrowIfStartupWaitingForSql();
        try
        {
            // Validated first so that an invalid binding does not leave a provisioned endpoint behind.
            IReadOnlyList<SubscriptionBinding> bindings = SubscriptionBindingProtoMapper.MapBindings(request);
            if (bindings.Count > 0)
            {
                _subscriptionRegistry.ValidateBindingsForService(
                    _topologyStateProvider.ResolveTargetServiceUri(request.EndpointName),
                    bindings);
            }

            var endpoint = await (request.IsTemporary
                ? (_temporaryEndpointManager ?? throw new InvalidOperationException("TemporaryEndpointManager is required for temporary endpoint registration."))
                    .RegisterAsync(
                        request.EndpointName,
                        request.ClientInstanceId,
                        request.ApplicationName,
                        request.OrphanTtlSeconds,
                        request.EnableNativePoisonHandling,
                        request.EnableDeadLetterQueue,
                        context.GetBrokerPrincipal(),
                        context.CancellationToken)
                : _topologyStateProvider.RegisterEndpointAsync(
                    request.EndpointName,
                    request.EnableNativePoisonHandling,
                    context.CancellationToken)).ConfigureAwait(false);

            if (request.PoisonRollbackThreshold > 0)
            {
                _receiveCoordinator.SetPoisonRollbackThreshold(endpoint.EndpointName, request.PoisonRollbackThreshold);
            }

            if (bindings.Count > 0)
            {
                await _subscriptionRegistry.UpsertSubscriptionBindingsAsync(
                    _topologyStateProvider.CurrentModel.SchemaName,
                    endpoint.ServiceUri,
                    endpoint.EndpointName,
                    bindings,
                    context.CancellationToken).ConfigureAwait(false);
            }

            return new RegisterEndpointResponse
            {
                ProvisionedOrValidated = true,
                ServiceInstanceId = _topologyStateProvider.ServiceInstanceId,
            };
        }
        catch (Exception ex) when (TryMapToRpcException(ex, context, out RpcException? rpcEx))
        {
            throw rpcEx;
        }
    }

    public override async Task<UnregisterEndpointResponse> UnregisterEndpoint(
        UnregisterEndpointRequest request,
        ServerCallContext context)
    {
        ThrowIfStartupWaitingForSql();
        try
        {
            if (_temporaryEndpointManager is null)
            {
                throw new InvalidOperationException("TemporaryEndpointManager is required for temporary endpoint unregistration.");
            }

            (bool unregistered, bool deferredDrop) = await _temporaryEndpointManager.UnregisterAsync(
                request.EndpointName,
                request.ClientInstanceId,
                context.GetBrokerPrincipal(),
                context.CancellationToken).ConfigureAwait(false);

            return new UnregisterEndpointResponse
            {
                Unregistered = unregistered,
                DeferredDrop = deferredDrop,
            };
        }
        catch (Exception ex) when (TryMapToRpcException(ex, context, out RpcException? rpcEx))
        {
            throw rpcEx;
        }
    }

    public override async Task<SendResponse> Send(SendRequest request, ServerCallContext context)
    {
        ThrowIfStartupWaitingForSql();
        if (request.Message is null)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "SendRequest.Message is required."));
        }

        try
        {
            (MessageEnvelope envelope, ReadOnlyMemory<byte> bytes) =
                ReadEnvelope(request.Message.EnvelopeJsonUtf8.Memory, request.Message.RoutingKey);
            ActivityContext? grpcParent = ExtractGrpcTraceContext(context.RequestHeaders);
            using Activity? activity = ServiceBrokerDiagnostics.StartServiceIngestActivity(
                ServiceBrokerDiagnostics.Operations.Send,
                request.Message.EndpointName,
                envelope,
                grpcParent,
                bytes.Length);
            activity?.SetTag(ServiceBrokerDiagnostics.Tags.ServiceBrokerRoutingKey, envelope.RoutingKey);

            string? partitionKey = string.IsNullOrEmpty(request.Message.PartitionKey)
                ? null
                : request.Message.PartitionKey;

            await _dispatcher.SendAsync(
                request.Message.EndpointName,
                bytes,
                partitionKey,
                context.CancellationToken).ConfigureAwait(false);

            ServiceBrokerMetrics.RecordMessageSent(
                GetMetricDestinationName(request.Message.EndpointName),
                ServiceBrokerDiagnostics.Components.Service);
            return new SendResponse { MessageId = envelope.MessageId.ToString("D") };
        }
        catch (Exception ex) when (TryMapToRpcException(ex, context, out RpcException? rpcEx))
        {
            throw rpcEx;
        }
    }

    public override async Task<SendBatchResponse> SendBatch(SendBatchRequest request, ServerCallContext context)
    {
        ThrowIfStartupWaitingForSql();
        try
        {
            var items = new List<(string EndpointName, ReadOnlyMemory<byte> EnvelopeUtf8Bytes, string? PartitionKey)>(request.Messages.Count);
            var response = new SendBatchResponse();

            foreach (OutgoingMessage msg in request.Messages)
            {
                (MessageEnvelope envelope, ReadOnlyMemory<byte> bytes) =
                    ReadEnvelope(msg.EnvelopeJsonUtf8.Memory, msg.RoutingKey);
                string? partitionKey = string.IsNullOrEmpty(msg.PartitionKey) ? null : msg.PartitionKey;
                items.Add((msg.EndpointName, bytes, partitionKey));
                response.MessageIds.Add(envelope.MessageId.ToString("D"));
            }

            await _dispatcher.SendBatchAsync(items, context.CancellationToken).ConfigureAwait(false);
            foreach ((string endpointName, _, _) in items)
            {
                ServiceBrokerMetrics.RecordMessageSent(
                    GetMetricDestinationName(endpointName),
                    ServiceBrokerDiagnostics.Components.Service);
            }

            return response;
        }
        catch (Exception ex) when (TryMapToRpcException(ex, context, out RpcException? rpcEx))
        {
            throw rpcEx;
        }
    }

    public override async Task<PublishResponse> Publish(PublishRequest request, ServerCallContext context)
    {
        ThrowIfStartupWaitingForSql();
        if (request.Message is null)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "PublishRequest.Message is required."));
        }

        try
        {
            (MessageEnvelope envelope, ReadOnlyMemory<byte> bytes) =
                ReadEnvelope(request.Message.EnvelopeJsonUtf8.Memory, request.Message.RoutingKey);
            ActivityContext? grpcParent = ExtractGrpcTraceContext(context.RequestHeaders);
            using Activity? activity = ServiceBrokerDiagnostics.StartServiceIngestActivity(
                ServiceBrokerDiagnostics.Operations.Publish,
                envelope.MessageType,
                envelope,
                grpcParent,
                bytes.Length);
            activity?.SetTag(ServiceBrokerDiagnostics.Tags.ServiceBrokerRoutingKey, envelope.RoutingKey);

            IReadOnlyList<string> messageTypes = request.Message.MessageTypes.Count > 0
                ? request.Message.MessageTypes
                : envelope.MessageTypes;
            string? partitionKey = string.IsNullOrEmpty(request.Message.PartitionKey)
                ? null
                : request.Message.PartitionKey;

            PublishDispatchResult result = await _dispatcher.PublishAsync(
                messageTypes,
                bytes,
                partitionKey,
                envelope,
                context.CancellationToken).ConfigureAwait(false);
            activity?.SetTag(ServiceBrokerDiagnostics.Tags.ServiceBrokerAlternateEndpoint, result.AlternateEndpoint);

            ServiceBrokerMetrics.RecordMessagePublished(envelope.MessageType, ServiceBrokerDiagnostics.Components.Service);
            return new PublishResponse
            {
                MessageId = envelope.MessageId.ToString("D"),
                SubscriberCount = result.SubscriberCount,
                RoutedToAlternate = result.RoutedToAlternate,
            };
        }
        catch (Exception ex) when (TryMapToRpcException(ex, context, out RpcException? rpcEx))
        {
            throw rpcEx;
        }
    }

    public override async Task<PublishBatchResponse> PublishBatch(PublishBatchRequest request, ServerCallContext context)
    {
        ThrowIfStartupWaitingForSql();
        try
        {
            var items = new List<PublishBatchItem>(request.Messages.Count);
            var response = new PublishBatchResponse();

            foreach (OutgoingMessage msg in request.Messages)
            {
                (MessageEnvelope envelope, ReadOnlyMemory<byte> bytes) =
                    ReadEnvelope(msg.EnvelopeJsonUtf8.Memory, msg.RoutingKey);
                IReadOnlyList<string> messageTypes = msg.MessageTypes.Count > 0 ? msg.MessageTypes : envelope.MessageTypes;
                string? partitionKey = string.IsNullOrEmpty(msg.PartitionKey) ? null : msg.PartitionKey;
                items.Add(new PublishBatchItem(messageTypes, bytes, partitionKey, envelope));
                response.MessageIds.Add(envelope.MessageId.ToString("D"));
            }

            await _dispatcher.PublishBatchAsync(items, context.CancellationToken).ConfigureAwait(false);
            foreach (PublishBatchItem item in items)
            {
                string primaryType = item.MessageTypes.Count > 0 ? item.MessageTypes[0] : ServiceBrokerServiceDefaults.UnknownMessageType;
                ServiceBrokerMetrics.RecordMessagePublished(primaryType, ServiceBrokerDiagnostics.Components.Service);
            }

            return response;
        }
        catch (Exception ex) when (TryMapToRpcException(ex, context, out RpcException? rpcEx))
        {
            throw rpcEx;
        }
    }

    public override async Task<BrokerResponseMessage> Request(BrokerRequestMessage request, ServerCallContext context)
    {
        ThrowIfStartupWaitingForSql();
        if (request.EnvelopeJsonUtf8.IsEmpty)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "BrokerRequestMessage.EnvelopeJsonUtf8 is required."));
        }

        TimeSpan timeout = request.TimeoutMs > 0
            ? TimeSpan.FromMilliseconds(request.TimeoutMs)
            : _options.DefaultRequestTimeout;

        MessageEnvelope? requestEnvelope = null;
        try
        {
            (requestEnvelope, ReadOnlyMemory<byte> requestBytes) =
                ReadEnvelope(request.EnvelopeJsonUtf8.Memory, explicitRoutingKey: null);
            ActivityContext? grpcParent = ExtractGrpcTraceContext(context.RequestHeaders);
            string destination = string.IsNullOrWhiteSpace(request.DestinationEndpoint)
                ? requestEnvelope.MessageType
                : request.DestinationEndpoint;
            using Activity? activity = ServiceBrokerDiagnostics.StartServiceIngestActivity(
                ServiceBrokerDiagnostics.Operations.Request,
                destination,
                requestEnvelope,
                grpcParent,
                requestBytes.Length);
            activity?.SetTag(ServiceBrokerDiagnostics.Tags.ServiceBrokerRoutingKey, requestEnvelope.RoutingKey);

            BrokerRequestResult result = await _requestCoordinator.SendRequestAsync(
                string.IsNullOrWhiteSpace(request.DestinationEndpoint) ? null : request.DestinationEndpoint,
                requestBytes,
                timeout,
                context.CancellationToken).ConfigureAwait(false);

            ServiceBrokerMetrics.RecordMessageSent(
                GetMetricDestinationName(destination),
                ServiceBrokerDiagnostics.Components.Service);
            return new BrokerResponseMessage
            {
                IsFault = result.IsFault,
                EnvelopeJsonUtf8 = Google.Protobuf.UnsafeByteOperations.UnsafeWrap(result.EnvelopeJsonUtf8),
            };
        }
        catch (RequestFaultException faultEx)
        {
            BrokerRequestResult faultResult = CreateRequestFaultResult(requestEnvelope, faultEx);
            return new BrokerResponseMessage
            {
                IsFault = faultResult.IsFault,
                EnvelopeJsonUtf8 = Google.Protobuf.UnsafeByteOperations.UnsafeWrap(faultResult.EnvelopeJsonUtf8),
            };
        }
        catch (Exception ex) when (TryMapToRpcException(ex, context, out RpcException? rpcEx))
        {
            throw rpcEx;
        }
    }

    public override async Task<ScheduleMessageResponse> ScheduleMessage(
        ScheduleMessageRequest request,
        ServerCallContext context)
    {
        ThrowIfStartupWaitingForSql();
        DownstreamScheduleItem item = GrpcConsumeStreamSession.MapScheduledOutgoingMessage(request.ScheduledMessage, _serializer);

        try
        {
            ReadOnlyMemory<byte> bytes = item.EnvelopeJsonUtf8;
            MessageEnvelope envelope = item.Envelope ?? _serializer.DeserializeEnvelope(bytes);
            ActivityContext? grpcParent = ExtractGrpcTraceContext(context.RequestHeaders);
            string destination = item.OperationKind == ServiceBroker.Net.Management.ScheduledMessageOperationKind.Send
                ? item.EndpointName ?? string.Empty
                : envelope.MessageType;
            using Activity? activity = ServiceBrokerDiagnostics.StartServiceIngestActivity(
                ServiceBrokerDiagnostics.Operations.Schedule,
                destination,
                envelope,
                grpcParent,
                bytes.Length);
            activity?.SetTag(ServiceBrokerDiagnostics.Tags.ServiceBrokerRoutingKey, envelope.RoutingKey);

            ScheduledMessageResult result = await _scheduledMessageService.ScheduleAsync(
                new ScheduleMessageCommand(
                    TokenId: item.TokenId,
                    OperationKind: item.OperationKind,
                    EndpointName: item.EndpointName,
                    PartitionKey: item.PartitionKey,
                    MessageTypes: item.MessageTypes,
                    EnvelopeJsonUtf8: bytes,
                    ScheduledEnqueueTimeUtc: item.ScheduledEnqueueTimeUtc,
                    ParsedEnvelope: envelope),
                context.CancellationToken).ConfigureAwait(false);

            activity?.SetTag(ServiceBrokerDiagnostics.Tags.ServiceBrokerScheduleTokenId, result.TokenId.ToString("D"));
            return new ScheduleMessageResponse
            {
                TokenId = result.TokenId.ToString("D"),
                MessageId = result.MessageId.ToString("D"),
                ScheduledEnqueueUnixMs = result.ScheduledEnqueueTimeUtc.ToUnixTimeMilliseconds(),
            };
        }
        catch (Exception ex) when (TryMapToRpcException(ex, context, out RpcException? rpcEx))
        {
            throw rpcEx;
        }
    }

    public override async Task<CancelScheduledMessageResponse> CancelScheduledMessage(
        CancelScheduledMessageRequest request,
        ServerCallContext context)
    {
        ThrowIfStartupWaitingForSql();
        if (!Guid.TryParse(request.TokenId, out Guid tokenId) || tokenId == Guid.Empty)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "CancelScheduledMessageRequest.TokenId must be a valid non-empty GUID."));
        }

        try
        {
            bool cancelled = await _scheduledMessageService
                .CancelAsync(tokenId, context.CancellationToken)
                .ConfigureAwait(false);
            return new CancelScheduledMessageResponse { Cancelled = cancelled };
        }
        catch (Exception ex) when (TryMapToRpcException(ex, context, out RpcException? rpcEx))
        {
            throw rpcEx;
        }
    }

    public override async Task<UpsertRecurringScheduleResponse> UpsertRecurringSchedule(
        UpsertRecurringScheduleRequest request,
        ServerCallContext context)
    {
        ThrowIfStartupWaitingForSql();
        if (request.Message is null)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument, "UpsertRecurringScheduleRequest.Message is required."));
        }

        IRecurringScheduleService recurringService = RequireRecurringScheduleService();
        try
        {
            ServiceBroker.Net.Management.ScheduledMessageOperationKind operationKind = request.OperationKind switch
            {
                ScheduledOperationKind.Send => ServiceBroker.Net.Management.ScheduledMessageOperationKind.Send,
                ScheduledOperationKind.Publish => ServiceBroker.Net.Management.ScheduledMessageOperationKind.Publish,
                _ => throw new ServiceBrokerConfigurationException(
                    $"Unsupported scheduled operation kind '{request.OperationKind}' for recurring schedule '{request.ScheduleKey}'."),
            };

            RecurringMisfirePolicy misfirePolicy = request.MisfirePolicy switch
            {
                RecurringMisfirePolicyProto.Unspecified or RecurringMisfirePolicyProto.SkipMissed => RecurringMisfirePolicy.SkipMissed,
                RecurringMisfirePolicyProto.FireOnceIfMissed => RecurringMisfirePolicy.FireOnceIfMissed,
                _ => throw new ServiceBrokerConfigurationException(
                    $"Unsupported recurring misfire policy '{request.MisfirePolicy}' for recurring schedule '{request.ScheduleKey}'."),
            };

            (MessageEnvelope envelope, ReadOnlyMemory<byte> envelopeBytes) =
                ReadEnvelope(request.Message.EnvelopeJsonUtf8.Memory, request.Message.RoutingKey);
            ActivityContext? grpcParent = ExtractGrpcTraceContext(context.RequestHeaders);
            string destination = operationKind == ServiceBroker.Net.Management.ScheduledMessageOperationKind.Send
                ? request.Message.EndpointName
                : envelope.MessageType;
            using Activity? activity = ServiceBrokerDiagnostics.StartServiceIngestActivity(
                ServiceBrokerDiagnostics.Operations.UpsertRecurringSchedule,
                destination,
                envelope,
                grpcParent,
                envelopeBytes.Length);
            activity?.SetTag(ServiceBrokerDiagnostics.Tags.ServiceBrokerRoutingKey, envelope.RoutingKey);
            activity?.SetTag(ServiceBrokerDiagnostics.Tags.ServiceBrokerRecurringScheduleKey, request.ScheduleKey);

            string? partitionKey = string.IsNullOrEmpty(request.Message.PartitionKey)
                ? null
                : request.Message.PartitionKey;
            IReadOnlyList<string> messageTypes = request.Message.MessageTypes.Count > 0
                ? request.Message.MessageTypes
                : envelope.MessageTypes;
            long? timeToLiveMs = request.TimeToLiveMs > 0
                ? request.TimeToLiveMs
                : request.TimeToLiveMs < 0
                    ? throw new ServiceBrokerConfigurationException("Recurring schedule TimeToLiveMs must be non-negative.")
                    : null;

            RecurringScheduleUpsertOutcome outcome = await recurringService.UpsertAsync(
                new UpsertRecurringScheduleCommand(
                    ScheduleKey: request.ScheduleKey,
                    CronExpression: request.CronExpression,
                    TimeZoneId: request.TimeZoneId,
                    MisfirePolicy: misfirePolicy,
                    OperationKind: operationKind,
                    EndpointName: operationKind == ServiceBroker.Net.Management.ScheduledMessageOperationKind.Send ? request.Message.EndpointName : null,
                    PartitionKey: partitionKey,
                    MessageTypes: messageTypes,
                    EnvelopeJsonUtf8: envelopeBytes,
                    TimeToLiveMs: timeToLiveMs,
                    Origin: RecurringScheduleOrigin.Grpc),
                context.CancellationToken).ConfigureAwait(false);

            return new UpsertRecurringScheduleResponse
            {
                ScheduleKey = outcome.ScheduleKey,
                HasNextFireTime = outcome.NextFireTimeUtc.HasValue,
                NextFireUnixMs = outcome.NextFireTimeUtc?.ToUniversalTime().ToUnixTimeMilliseconds() ?? 0,
                IsPaused = outcome.IsPaused,
            };
        }
        catch (Exception ex) when (TryMapToRpcException(ex, context, out RpcException? rpcEx))
        {
            throw rpcEx;
        }
    }

    public override async Task<RecurringScheduleActionResponse> PauseRecurringSchedule(
        RecurringScheduleKeyRequest request,
        ServerCallContext context)
    {
        ThrowIfStartupWaitingForSql();
        IRecurringScheduleService recurringService = RequireRecurringScheduleService();
        try
        {
            using Activity? activity = StartRecurringControlActivity(
                ServiceBrokerDiagnostics.Operations.PauseRecurringSchedule,
                request.ScheduleKey,
                context.RequestHeaders);

            RecurringScheduleActionOutcome outcome = await recurringService
                .PauseAsync(request.ScheduleKey, context.CancellationToken)
                .ConfigureAwait(false);

            return new RecurringScheduleActionResponse
            {
                Found = outcome.Found,
                IsPaused = outcome.IsPaused,
                HasNextFireTime = outcome.NextFireTimeUtc.HasValue,
                NextFireUnixMs = outcome.NextFireTimeUtc?.ToUniversalTime().ToUnixTimeMilliseconds() ?? 0,
                Changed = outcome.Changed,
            };
        }
        catch (Exception ex) when (TryMapToRpcException(ex, context, out RpcException? rpcEx))
        {
            throw rpcEx;
        }
    }

    public override async Task<RecurringScheduleActionResponse> ResumeRecurringSchedule(
        RecurringScheduleKeyRequest request,
        ServerCallContext context)
    {
        ThrowIfStartupWaitingForSql();
        IRecurringScheduleService recurringService = RequireRecurringScheduleService();
        try
        {
            using Activity? activity = StartRecurringControlActivity(
                ServiceBrokerDiagnostics.Operations.ResumeRecurringSchedule,
                request.ScheduleKey,
                context.RequestHeaders);

            RecurringScheduleActionOutcome outcome = await recurringService
                .ResumeAsync(request.ScheduleKey, context.CancellationToken)
                .ConfigureAwait(false);

            return new RecurringScheduleActionResponse
            {
                Found = outcome.Found,
                IsPaused = outcome.IsPaused,
                HasNextFireTime = outcome.NextFireTimeUtc.HasValue,
                NextFireUnixMs = outcome.NextFireTimeUtc?.ToUniversalTime().ToUnixTimeMilliseconds() ?? 0,
                Changed = outcome.Changed,
            };
        }
        catch (Exception ex) when (TryMapToRpcException(ex, context, out RpcException? rpcEx))
        {
            throw rpcEx;
        }
    }

    public override async Task<TriggerRecurringScheduleResponse> TriggerRecurringSchedule(
        RecurringScheduleKeyRequest request,
        ServerCallContext context)
    {
        ThrowIfStartupWaitingForSql();
        IRecurringScheduleService recurringService = RequireRecurringScheduleService();
        try
        {
            using Activity? activity = StartRecurringControlActivity(
                ServiceBrokerDiagnostics.Operations.TriggerRecurringSchedule,
                request.ScheduleKey,
                context.RequestHeaders);

            RecurringScheduleTriggerOutcome outcome = await recurringService
                .TriggerNowAsync(request.ScheduleKey, context.CancellationToken)
                .ConfigureAwait(false);

            return new TriggerRecurringScheduleResponse
            {
                Found = outcome.Found,
                MessageId = outcome.MessageId?.ToString("D") ?? string.Empty,
                TriggeredAtUnixMs = outcome.TriggeredAtUtc?.ToUniversalTime().ToUnixTimeMilliseconds() ?? 0,
            };
        }
        catch (Exception ex) when (TryMapToRpcException(ex, context, out RpcException? rpcEx))
        {
            throw rpcEx;
        }
    }

    public override async Task<DeleteRecurringScheduleResponse> DeleteRecurringSchedule(
        RecurringScheduleKeyRequest request,
        ServerCallContext context)
    {
        ThrowIfStartupWaitingForSql();
        IRecurringScheduleService recurringService = RequireRecurringScheduleService();
        try
        {
            using Activity? activity = StartRecurringControlActivity(
                ServiceBrokerDiagnostics.Operations.DeleteRecurringSchedule,
                request.ScheduleKey,
                context.RequestHeaders);

            bool deleted = await recurringService
                .DeleteAsync(request.ScheduleKey, context.CancellationToken)
                .ConfigureAwait(false);

            return new DeleteRecurringScheduleResponse
            {
                Deleted = deleted,
            };
        }
        catch (Exception ex) when (TryMapToRpcException(ex, context, out RpcException? rpcEx))
        {
            throw rpcEx;
        }
    }

    public override async Task ConsumeStream(
        IAsyncStreamReader<ConsumeClientFrame> requestStream,
        IServerStreamWriter<ConsumeServerFrame> responseStream,
        ServerCallContext context)
    {
        ThrowIfStartupWaitingForSql();
        try
        {
            using GrpcConsumeStreamSession? session = await GrpcConsumeStreamSession
                .AcceptAsync(requestStream, responseStream, _serializer, context.CancellationToken, context.GetBrokerPrincipal())
                .ConfigureAwait(false);
            if (session is null)
            {
                return;
            }

            if (session.Init.AllowPipelinedBatchDelivery)
            {
                if (session.Init.InitialCredits > _options.MaxClientCreditsPerStream)
                {
                    throw new ServiceBrokerConfigurationException(
                        $"Endpoint '{session.Init.EndpointName}' requested {session.Init.InitialCredits} pipelined batch credits, " +
                        $"exceeding the broker's MaxClientCreditsPerStream limit ({_options.MaxClientCreditsPerStream}).");
                }

                await context.WriteResponseHeadersAsync(new Metadata { { "sb-stream-status", "ok" } }).ConfigureAwait(false);
            }

            await _receiveCoordinator
                .RunStreamSessionAsync(session, context.CancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception ex) when (TryMapToRpcException(ex, context, out RpcException? rpcEx))
        {
            throw rpcEx;
        }
    }

    internal const string EndpointNotFoundMetadataKey = "sb-endpoint-name";

    internal static RpcException? MapToRpcException(Exception exception) => exception switch
    {
        BrokerAuthenticationException =>
            new RpcException(new Status(StatusCode.Unauthenticated, "Authentication required.")),
        BrokerAuthorizationException =>
            new RpcException(new Status(StatusCode.PermissionDenied, BrokerAuthorizer.GenericDeniedMessage)),
        EndpointNotFoundException endpointNotFound =>
            new RpcException(
                new Status(StatusCode.NotFound, endpointNotFound.Message),
                new Metadata { { EndpointNotFoundMetadataKey, endpointNotFound.EndpointName } }),
        TemporaryEndpointLimitExceededException =>
            new RpcException(new Status(StatusCode.ResourceExhausted, exception.Message)),
        RequestTimeoutException => new RpcException(new Status(StatusCode.DeadlineExceeded, exception.Message)),
        ServiceBrokerConfigurationException or MessageTooLargeException or MessageSerializationException or FormatException or ArgumentException =>
            new RpcException(new Status(StatusCode.InvalidArgument, exception.Message)),
        CorruptSubscriptionException or RecurringScheduleOriginConflictException or TopologyValidationException or IncompatibleSchemaVersionException or ServiceBrokerNotEnabledException or ServiceBrokerUnsupportedEngineException =>
            new RpcException(new Status(StatusCode.FailedPrecondition, exception.Message)),
        BrokerUnavailableException => new RpcException(new Status(StatusCode.Unavailable, exception.Message)),
        Exception transientEx when SqlTransientErrorDetector.IsTransient(transientEx)
            || SqlTransientErrorDetector.IsAmbiguousLoginError(transientEx)
            || SqlTransientErrorDetector.IsCertificateOrTlsError(transientEx) =>
            new RpcException(new Status(StatusCode.Unavailable, SqlTransientErrorDetector.SqlUnavailableClientMessage)),
        _ => null,
    };

    internal BrokerRequestResult CreateRequestFaultResult(MessageEnvelope? requestEnvelope, RequestFaultException faultEx) =>
        new(
            IsFault: true,
            RequestFaultEnvelopeFactory.CreateBytes(
                _serializer,
                _timeProvider,
                requestEnvelope,
                _requestCoordinator.ReplyServiceUri ?? _topologyStateProvider.CurrentModel.BusInitiatorServiceUri,
                faultEx.RequestMessageId,
                faultEx.RemoteExceptionType,
                faultEx.RemoteMessage,
                faultEx.ErrorCode));

    private ReconciledEnvelope ReadEnvelope(ReadOnlyMemory<byte> envelopeUtf8Bytes, string? explicitRoutingKey) =>
        EnvelopeRoutingKeyReconciler.Reconcile(_serializer, explicitRoutingKey, envelopeUtf8Bytes);

    private IRecurringScheduleService RequireRecurringScheduleService() =>
        _recurringScheduleService
        ?? throw new InvalidOperationException("IRecurringScheduleService is required for recurring schedule operations.");

    private static Activity? StartRecurringControlActivity(string operationType, string scheduleKey, Metadata? headers)
    {
        ActivityContext? parentContext = ExtractGrpcTraceContext(headers);
        Activity? activity = parentContext is { } parent
            ? ServiceBrokerDiagnostics.ActivitySource.StartActivity($"{operationType} {scheduleKey}", ActivityKind.Server, parent)
            : ServiceBrokerDiagnostics.ActivitySource.StartActivity($"{operationType} {scheduleKey}", ActivityKind.Server);
        activity?.SetTag(ServiceBrokerDiagnostics.Tags.MessagingSystem, ServiceBrokerDiagnostics.MessagingSystem);
        activity?.SetTag(ServiceBrokerDiagnostics.Tags.MessagingOperationType, operationType);
        activity?.SetTag(ServiceBrokerDiagnostics.Tags.ServiceBrokerComponent, ServiceBrokerDiagnostics.Components.Service);
        activity?.SetTag(ServiceBrokerDiagnostics.Tags.ServiceBrokerRecurringScheduleKey, scheduleKey);
        return activity;
    }

    private static string GetMetricDestinationName(string destination) =>
        ServiceBrokerDiagnostics.GetMetricDestinationName(
            destination,
            destination.StartsWith(ServiceBrokerServiceDefaults.TemporaryEndpointPrefix, StringComparison.OrdinalIgnoreCase));

    private void ThrowIfStartupWaitingForSql()
    {
        if (!_topologyStateProvider.IsInitialized && SqlQueueReceiveLoop.IsStartupWaitingForSql(_topologyStateProvider))
        {
            throw new RpcException(new Status(StatusCode.Unavailable, SqlTransientErrorDetector.SqlUnavailableClientMessage));
        }
    }

    private bool TryMapToRpcException(Exception exception, ServerCallContext context, [NotNullWhen(true)] out RpcException? rpcException)
    {
        rpcException = MapToRpcException(exception);
        if (rpcException is not null && _logger is not null && _logger.IsEnabled(LogLevel.Warning))
        {
            if (exception is EndpointNotFoundException endpointNotFound)
            {
                LogGrpcEndpointNotFound(_logger, context.Method, endpointNotFound.EndpointName, endpointNotFound.TargetServiceUri);
            }
            else if (rpcException.StatusCode == StatusCode.Unavailable && SqlTransientErrorDetector.IsSqlException(exception))
            {
                string summary = SqlTransientErrorDetector.FormatSafeSummary(exception);
                LogGrpcSqlUnavailable(_logger, context.Method, summary);
            }
        }

        return rpcException is not null;
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.GrpcSqlUnavailable,
        EventName = "GrpcSqlUnavailable",
        Level = LogLevel.Warning,
        Message = "gRPC call '{Method}' failed because SQL Server is unavailable. Returned neutral Unavailable status to client. Cause: {Summary}")]
    private static partial void LogGrpcSqlUnavailable(ILogger logger, string method, string summary);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.GrpcEndpointNotFound,
        EventName = "GrpcEndpointNotFound",
        Level = LogLevel.Warning,
        Message = "gRPC call '{Method}' could not access endpoint '{EndpointName}' ('{ServiceUri}'). Either the Service Broker service does not exist in the current database or the SQL login lacks SEND and VIEW DEFINITION permissions on that service.")]
    private static partial void LogGrpcEndpointNotFound(ILogger logger, string method, string endpointName, string? serviceUri);

    private static ActivityContext? ExtractGrpcTraceContext(Metadata? headers)
    {
        if (headers is null || headers.Count == 0)
        {
            return null;
        }

        string? traceParent = headers.GetValue(ServiceBrokerHeaders.TraceParent);
        string? traceState = headers.GetValue(ServiceBrokerHeaders.TraceState);
        return ServiceBrokerDiagnostics.TryParseTraceContext(traceParent, traceState, out ActivityContext extracted)
            ? extracted
            : null;
    }
}
