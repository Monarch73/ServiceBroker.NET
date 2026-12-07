using System.Diagnostics;
using Google.Protobuf;
using Grpc.Core;
using Grpc.Net.Client;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Protocol.V1;

namespace ServiceBroker.Net.Client.Transport;

/// <summary>
/// Outgoing command/event envelope ready for transport submission or atomic <c>DeliveryAck</c> piggybacking.
/// </summary>
internal sealed record OutgoingTransportMessage(
    string EndpointName,
    string? PartitionKey,
    IReadOnlyList<string> MessageTypes,
    ReadOnlyMemory<byte> EnvelopeJsonUtf8);

/// <summary>
/// Incoming delivery received over the gRPC <c>ConsumeStream</c>.
/// </summary>
internal sealed record ReceivedClientDelivery(
    string DeliveryId,
    ReadOnlyMemory<byte> EnvelopeJsonUtf8,
    ServiceBrokerReceiveInfo BrokerInfo,
    bool ExpectsResponse);

/// <summary>
/// Client-side NACK action mapped 1-to-1 to <c>servicebroker.v1.NackAction</c> on the wire.
/// </summary>
internal enum ClientNackAction
{
    Unspecified = 0,
    DelayedRedelivery = 1,
    DeadLetter = 2,
    RequestFault = 3,
    Discard = 4,
}

/// <summary>
/// Raw response returned from a gRPC <c>BrokerService.Request</c> invocation.
/// </summary>
internal sealed record BrokerRequestTransportResponse(bool IsFault, ReadOnlyMemory<byte> EnvelopeJsonUtf8);

/// <summary>
/// Client settlement instruction returned to <c>ServiceBroker.Net.Service</c> for a streamed delivery.
/// </summary>
internal sealed record DeliverySettlementRequest(
    string DeliveryId,
    bool IsAck,
    IReadOnlyList<OutgoingTransportMessage>? DownstreamSends = null,
    IReadOnlyList<OutgoingTransportMessage>? DownstreamPublishes = null,
    ReadOnlyMemory<byte>? ResponseEnvelopeBytes = null,
    ClientNackAction NackAction = ClientNackAction.Unspecified,
    DeadLetterReason? DeadLetterReason = null,
    string? ExceptionType = null,
    string? FaultMessage = null,
    string? StackTrace = null,
    int RetryAttempts = 0,
    string? FaultErrorCode = null,
    int DelaySeconds = 0);

/// <summary>
/// Kind of frame surfaced by <see cref="IBrokerConsumeStream.ReadEventsAsync"/>.
/// </summary>
internal enum ConsumeServerEventKind
{
    Delivery = 0,
    ServerDraining = 1,
    LeaseExtended = 2,
}

/// <summary>
/// Server frame event yielded from the bidirectional gRPC <c>ConsumeStream</c>.
/// </summary>
internal sealed record ConsumeServerEvent(
    ConsumeServerEventKind Kind,
    ReceivedClientDelivery? Delivery = null,
    string? DrainingReason = null,
    string? DeliveryId = null,
    DateTimeOffset? NewLeaseExpiresAt = null);

/// <summary>
/// Active bidirectional consume stream abstraction enabling deterministic unit tests without network sockets.
/// </summary>
internal interface IBrokerConsumeStream : IAsyncDisposable
{
    IAsyncEnumerable<ReceivedClientDelivery> ReadDeliveriesAsync(CancellationToken cancellationToken);

    async IAsyncEnumerable<ConsumeServerEvent> ReadEventsAsync(
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
    {
        await foreach (ReceivedClientDelivery delivery in ReadDeliveriesAsync(cancellationToken).ConfigureAwait(false))
        {
            yield return new ConsumeServerEvent(ConsumeServerEventKind.Delivery, Delivery: delivery);
        }
    }

    Task SendSettlementAsync(DeliverySettlementRequest settlement, CancellationToken cancellationToken);
    Task GrantCreditsAsync(int additionalCredits, CancellationToken cancellationToken);
    Task SendHeartbeatAsync(string deliveryId, CancellationToken cancellationToken);
    Task SendDrainAsync(CancellationToken cancellationToken);
    Task CompleteRequestsAsync(CancellationToken cancellationToken);
}

/// <summary>
/// Internal transport boundary between <c>ServiceBroker.Net.Client</c> and <c>ServiceBroker.Net.Service</c> (<c>SPEC-03</c>).
/// </summary>
internal interface IBrokerGrpcTransport : IAsyncDisposable
{
    Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken);
    Task SendAsync(OutgoingTransportMessage message, CancellationToken cancellationToken);
    Task SendBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken);
    Task<int> PublishAsync(OutgoingTransportMessage message, CancellationToken cancellationToken);
    Task PublishBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken);
    Task<BrokerRequestTransportResponse> RequestAsync(
        string? destinationEndpoint,
        Guid requestMessageId,
        ReadOnlyMemory<byte> requestEnvelopeJsonUtf8,
        TimeSpan timeout,
        CancellationToken cancellationToken);
    Task<IBrokerConsumeStream> OpenConsumeStreamAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken);

    Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
        ClientEndpointRegistration endpoint,
        CancellationToken cancellationToken,
        CancellationToken handshakeCancellationToken) =>
        OpenConsumeStreamAsync(endpoint, cancellationToken);
}

/// <summary>
/// Production HTTP/2 gRPC transport backed by <see cref="GrpcChannel"/> and <c>servicebroker.v1.BrokerService</c>.
/// </summary>
internal sealed class GrpcBrokerTransport : IBrokerGrpcTransport, IDisposable
{
    private readonly ServiceBrokerClientOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly GrpcChannel _channel;
    private readonly BrokerService.BrokerServiceClient _client;
    private int _disposed;

    public GrpcBrokerTransport(ServiceBrokerClientOptions options, TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        _options = options;
        _timeProvider = timeProvider ?? TimeProvider.System;

        int maxGrpcSize = Math.Max(options.MaxMessageSizeBytes, options.MaxBatchPayloadBytes) + (256 * 1024);
        var channelOptions = new GrpcChannelOptions
        {
            MaxReceiveMessageSize = maxGrpcSize,
            MaxSendMessageSize = maxGrpcSize,
        };
        options.ConfigureGrpcChannel?.Invoke(channelOptions);

        if (channelOptions.HttpHandler is null && channelOptions.HttpClient is null)
        {
            channelOptions.HttpHandler = new SocketsHttpHandler
            {
                EnableMultipleHttp2Connections = true,
                PooledConnectionIdleTimeout = Timeout.InfiniteTimeSpan,
                KeepAlivePingDelay = TimeSpan.FromSeconds(60),
                KeepAlivePingTimeout = TimeSpan.FromSeconds(30),
            };
            channelOptions.DisposeHttpClient = true;
        }

        _channel = GrpcChannel.ForAddress(options.ServiceAddress, channelOptions);
        _client = new BrokerService.BrokerServiceClient(_channel);
    }

    public async Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken)
    {
        var request = new RegisterEndpointRequest
        {
            ClientInstanceId = _options.ClientInstanceId,
            ApplicationName = _options.ApplicationName,
            EndpointName = endpoint.EndpointName,
            ConcurrencyLimit = endpoint.ConcurrencyLimit,
            ReceiveBatchSize = endpoint.ReceiveBatchSize,
            ReceiveWaitTimeoutMs = ComputeTimeoutMs(endpoint.ReceiveWaitTimeout),
            EnableNativePoisonHandling = endpoint.EnableNativePoisonMessageHandling,
            PoisonRollbackThreshold = endpoint.PoisonRollbackThreshold,
        };
        request.SubscribedMessageTypes.AddRange(
            endpoint.ConsumerBindings.Select(static b => b.MessageTypeUrn).Distinct(StringComparer.Ordinal));

        try
        {
            await _client.RegisterEndpointAsync(request, cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.Cancelled && cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException(cancellationToken);
        }
        catch (RpcException ex)
        {
            throw TranslateRpcException(ex, $"Failed to register endpoint '{endpoint.EndpointName}' with ServiceBroker.Net.Service.");
        }
    }

    public async Task SendAsync(OutgoingTransportMessage message, CancellationToken cancellationToken)
    {
        var request = new SendRequest
        {
            Message = ToProtoOutgoing(message),
        };

        try
        {
            await _client.SendAsync(request, headers: CreateTraceMetadata(), cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.Cancelled && cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException(cancellationToken);
        }
        catch (RpcException ex)
        {
            throw TranslateRpcException(ex, $"Failed to send message to endpoint '{message.EndpointName}'.");
        }
    }

    public async Task SendBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken)
    {
        if (messages.Count == 0)
        {
            return;
        }

        var request = new SendBatchRequest();
        foreach (OutgoingTransportMessage msg in messages)
        {
            request.Messages.Add(ToProtoOutgoing(msg));
        }

        try
        {
            await _client.SendBatchAsync(request, headers: CreateTraceMetadata(), cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.Cancelled && cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException(cancellationToken);
        }
        catch (RpcException ex)
        {
            throw TranslateRpcException(ex, $"Failed to send batch of {messages.Count} message(s).");
        }
    }

    public async Task<int> PublishAsync(OutgoingTransportMessage message, CancellationToken cancellationToken)
    {
        var request = new PublishRequest
        {
            Message = ToProtoOutgoing(message),
        };

        try
        {
            PublishResponse response = await _client.PublishAsync(request, headers: CreateTraceMetadata(), cancellationToken: cancellationToken).ConfigureAwait(false);
            return response.SubscriberCount;
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.Cancelled && cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException(cancellationToken);
        }
        catch (RpcException ex)
        {
            throw TranslateRpcException(ex, "Failed to publish event to ServiceBroker.Net.Service.");
        }
    }

    public async Task PublishBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken)
    {
        if (messages.Count == 0)
        {
            return;
        }

        var request = new PublishBatchRequest();
        foreach (OutgoingTransportMessage msg in messages)
        {
            request.Messages.Add(ToProtoOutgoing(msg));
        }

        try
        {
            await _client.PublishBatchAsync(request, headers: CreateTraceMetadata(), cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.Cancelled && cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException(cancellationToken);
        }
        catch (RpcException ex)
        {
            throw TranslateRpcException(ex, $"Failed to publish batch of {messages.Count} event(s).");
        }
    }

    public async Task<BrokerRequestTransportResponse> RequestAsync(
        string? destinationEndpoint,
        Guid requestMessageId,
        ReadOnlyMemory<byte> requestEnvelopeJsonUtf8,
        TimeSpan timeout,
        CancellationToken cancellationToken)
    {
        var request = new BrokerRequestMessage
        {
            DestinationEndpoint = destinationEndpoint ?? string.Empty,
            EnvelopeJsonUtf8 = UnsafeByteOperations.UnsafeWrap(requestEnvelopeJsonUtf8),
            TimeoutMs = ComputeTimeoutMs(timeout),
        };

        // Give gRPC slightly more deadline headroom than SQL/Service timeout so Service's exact DeadlineExceeded surfaces cleanly
        DateTime grpcDeadline = ComputeGrpcDeadline(_timeProvider, timeout);

        try
        {
            BrokerResponseMessage response = await _client
                .RequestAsync(request, headers: CreateTraceMetadata(), deadline: grpcDeadline, cancellationToken: cancellationToken)
                .ConfigureAwait(false);

            return new BrokerRequestTransportResponse(response.IsFault, response.EnvelopeJsonUtf8.Memory);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.DeadlineExceeded && !cancellationToken.IsCancellationRequested)
        {
            throw new RequestTimeoutException(requestMessageId, timeout);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.Cancelled && cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException(cancellationToken);
        }
        catch (RpcException ex)
        {
            throw TranslateRpcException(ex, $"Request '{requestMessageId}' to '{destinationEndpoint ?? "(auto)"}' failed.");
        }
    }

    public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
        ClientEndpointRegistration endpoint,
        CancellationToken cancellationToken) =>
        OpenConsumeStreamAsync(endpoint, cancellationToken, CancellationToken.None);

    public async Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
        ClientEndpointRegistration endpoint,
        CancellationToken cancellationToken,
        CancellationToken handshakeCancellationToken)
    {
        AsyncDuplexStreamingCall<ConsumeClientFrame, ConsumeServerFrame>? call = null;
        try
        {
            call = _client.ConsumeStream(cancellationToken: cancellationToken);

            using var initCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, handshakeCancellationToken);
            await call.RequestStream.WriteAsync(
                new ConsumeClientFrame
                {
                    Init = new ConsumeStreamInit
                    {
                        ClientInstanceId = _options.ClientInstanceId,
                        ApplicationName = _options.ApplicationName,
                        EndpointName = endpoint.EndpointName,
                        InitialCredits = endpoint.ConcurrencyLimit,
                        ReceiveBatchSize = endpoint.ReceiveBatchSize,
                    },
                },
                initCts.Token).ConfigureAwait(false);

            return new GrpcBrokerConsumeStream(call);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.Cancelled
            && (cancellationToken.IsCancellationRequested || handshakeCancellationToken.IsCancellationRequested))
        {
            call?.Dispose();
            CancellationToken effectiveToken = cancellationToken.IsCancellationRequested
                ? cancellationToken
                : handshakeCancellationToken;
            throw new OperationCanceledException(effectiveToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested || handshakeCancellationToken.IsCancellationRequested)
        {
            call?.Dispose();
            CancellationToken effectiveToken = cancellationToken.IsCancellationRequested
                ? cancellationToken
                : handshakeCancellationToken;
            throw new OperationCanceledException(effectiveToken);
        }
        catch (RpcException ex)
        {
            call?.Dispose();
            throw TranslateRpcException(ex, $"Failed to open ConsumeStream for endpoint '{endpoint.EndpointName}'.");
        }
        catch
        {
            call?.Dispose();
            throw;
        }
    }

    internal static int ComputeTimeoutMs(TimeSpan timeout)
    {
        if (timeout <= TimeSpan.Zero)
        {
            return 1;
        }

        double totalMs = Math.Ceiling(timeout.TotalMilliseconds);
        return totalMs >= int.MaxValue ? int.MaxValue : Math.Max(1, (int)totalMs);
    }

    internal static DateTime ComputeGrpcDeadline(TimeProvider timeProvider, TimeSpan timeout)
    {
        DateTime utcNow = timeProvider.GetUtcNow().UtcDateTime;
        TimeSpan effective = timeout > TimeSpan.Zero ? timeout : TimeSpan.FromMilliseconds(1);
        TimeSpan headroom = TimeSpan.FromSeconds(5);
        TimeSpan maxRemaining = DateTime.MaxValue - utcNow;
        if (effective >= maxRemaining || maxRemaining - effective <= headroom)
        {
            return DateTime.SpecifyKind(DateTime.MaxValue, DateTimeKind.Utc);
        }

        return utcNow.Add(effective).Add(headroom);
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) == 0)
        {
            _channel.Dispose();
        }
    }

    public ValueTask DisposeAsync()
    {
        Dispose();
        return ValueTask.CompletedTask;
    }

    internal static OutgoingMessage ToProtoOutgoing(OutgoingTransportMessage msg)
    {
        var proto = new OutgoingMessage
        {
            EndpointName = msg.EndpointName ?? string.Empty,
            PartitionKey = msg.PartitionKey ?? string.Empty,
            EnvelopeJsonUtf8 = UnsafeByteOperations.UnsafeWrap(msg.EnvelopeJsonUtf8),
        };
        proto.MessageTypes.AddRange(msg.MessageTypes);
        return proto;
    }

    private static Metadata? CreateTraceMetadata()
    {
        Activity? current = Activity.Current;
        if (current is null || string.IsNullOrEmpty(current.Id))
        {
            return null;
        }

        var metadata = new Metadata
        {
            { ServiceBrokerHeaders.TraceParent, current.Id },
        };

        if (!string.IsNullOrEmpty(current.TraceStateString))
        {
            metadata.Add(ServiceBrokerHeaders.TraceState, current.TraceStateString);
        }

        return metadata;
    }

    private static Exception TranslateRpcException(RpcException ex, string contextMessage) =>
        ex.StatusCode switch
        {
            StatusCode.Unavailable or StatusCode.DeadlineExceeded =>
                new BrokerUnavailableException($"{contextMessage} ({ex.Status.Detail})", ex),
            StatusCode.InvalidArgument =>
                new ServiceBrokerConfigurationException($"{contextMessage} ({ex.Status.Detail})", ex),
            _ => new BrokerUnavailableException($"{contextMessage} [gRPC {ex.StatusCode}: {ex.Status.Detail}]", ex),
        };

    internal sealed class GrpcBrokerConsumeStream(AsyncDuplexStreamingCall<ConsumeClientFrame, ConsumeServerFrame> call)
        : IBrokerConsumeStream
    {
        private readonly SemaphoreSlim _writeLock = new(1, 1);
        private readonly CancellationTokenSource _disposeCts = new();
        private int _disposed;
        private bool _requestsCompleted;

        public async IAsyncEnumerable<ReceivedClientDelivery> ReadDeliveriesAsync(
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await foreach (ConsumeServerEvent serverEvent in ReadEventsAsync(cancellationToken).ConfigureAwait(false))
            {
                if (serverEvent.Kind == ConsumeServerEventKind.Delivery && serverEvent.Delivery is not null)
                {
                    yield return serverEvent.Delivery;
                }
            }
        }

        public async IAsyncEnumerable<ConsumeServerEvent> ReadEventsAsync(
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await foreach (ConsumeServerFrame frame in call.ResponseStream.ReadAllAsync(cancellationToken).ConfigureAwait(false))
            {
                switch (frame.FrameCase)
                {
                    case ConsumeServerFrame.FrameOneofCase.Delivery when frame.Delivery is not null:
                        {
                            DeliveredMessage d = frame.Delivery;
                            var info = new ServiceBrokerReceiveInfo(
                                DeliveryId: d.DeliveryId,
                                ConversationGroupId: Guid.TryParse(d.ConversationGroupId, out Guid cg) ? cg : Guid.Empty,
                                ConversationHandle: Guid.TryParse(d.ConversationHandle, out Guid ch) ? ch : Guid.Empty,
                                MessageSequenceNumber: d.MessageSequenceNumber,
                                ServiceName: d.ServiceName,
                                ContractName: d.ContractName,
                                RetryAttempt: 0,
                                RedeliveryAttempt: d.RedeliveryAttempt,
                                LeaseExpiresAt: DateTimeOffset.FromUnixTimeMilliseconds(d.LeaseExpiresUnixMs));

                            yield return new ConsumeServerEvent(
                                ConsumeServerEventKind.Delivery,
                                Delivery: new ReceivedClientDelivery(
                                    d.DeliveryId,
                                    d.EnvelopeJsonUtf8.Memory,
                                    info,
                                    d.ExpectsResponse));
                            break;
                        }

                    case ConsumeServerFrame.FrameOneofCase.Draining when frame.Draining is not null:
                        yield return new ConsumeServerEvent(
                            ConsumeServerEventKind.ServerDraining,
                            DrainingReason: frame.Draining.Reason);
                        break;

                    case ConsumeServerFrame.FrameOneofCase.LeaseExtended when frame.LeaseExtended is not null:
                        yield return new ConsumeServerEvent(
                            ConsumeServerEventKind.LeaseExtended,
                            DeliveryId: frame.LeaseExtended.DeliveryId,
                            NewLeaseExpiresAt: DateTimeOffset.FromUnixTimeMilliseconds(frame.LeaseExtended.NewLeaseExpiresUnixMs));
                        break;
                }
            }
        }

        public async Task SendSettlementAsync(DeliverySettlementRequest settlement, CancellationToken cancellationToken)
        {
            ConsumeClientFrame frame;
            if (settlement.IsAck)
            {
                var ack = new DeliveryAck { DeliveryId = settlement.DeliveryId };
                if (settlement.DownstreamSends is not null)
                {
                    foreach (OutgoingTransportMessage send in settlement.DownstreamSends)
                    {
                        ack.DownstreamSends.Add(ToProtoOutgoing(send));
                    }
                }

                if (settlement.DownstreamPublishes is not null)
                {
                    foreach (OutgoingTransportMessage pub in settlement.DownstreamPublishes)
                    {
                        ack.DownstreamPublishes.Add(ToProtoOutgoing(pub));
                    }
                }

                if (settlement.ResponseEnvelopeBytes is { IsEmpty: false } resp)
                {
                    ack.ResponseEnvelopeJsonUtf8 = UnsafeByteOperations.UnsafeWrap(resp);
                }

                frame = new ConsumeClientFrame { Ack = ack };
            }
            else
            {
                frame = new ConsumeClientFrame
                {
                    Nack = new DeliveryNack
                    {
                        DeliveryId = settlement.DeliveryId,
                        Action = settlement.NackAction switch
                        {
                            ClientNackAction.DelayedRedelivery => NackAction.DelayedRedelivery,
                            ClientNackAction.DeadLetter => NackAction.DeadLetter,
                            ClientNackAction.RequestFault => NackAction.RequestFault,
                            ClientNackAction.Discard => NackAction.Discard,
                            _ => NackAction.Unspecified,
                        },
                        DeadLetterReason = (int)(settlement.DeadLetterReason ?? 0),
                        ExceptionType = settlement.ExceptionType ?? string.Empty,
                        FaultMessage = settlement.FaultMessage ?? string.Empty,
                        StackTrace = settlement.StackTrace ?? string.Empty,
                        RetryAttempts = settlement.RetryAttempts,
                        ClientHostName = Environment.MachineName,
                        FaultErrorCode = settlement.FaultErrorCode ?? string.Empty,
                        DelaySeconds = settlement.DelaySeconds,
                    },
                };
            }

            await WriteFrameAsync(frame, cancellationToken).ConfigureAwait(false);
        }

        public Task GrantCreditsAsync(int additionalCredits, CancellationToken cancellationToken) =>
            WriteFrameAsync(
                new ConsumeClientFrame { Credits = new GrantCredits { AdditionalCredits = additionalCredits } },
                cancellationToken);

        public Task SendHeartbeatAsync(string deliveryId, CancellationToken cancellationToken) =>
            WriteFrameAsync(
                new ConsumeClientFrame { Heartbeat = new DeliveryHeartbeat { DeliveryId = deliveryId } },
                cancellationToken);

        public Task SendDrainAsync(CancellationToken cancellationToken) =>
            WriteFrameAsync(new ConsumeClientFrame { Drain = new DrainRequest() }, cancellationToken);

        public async Task CompleteRequestsAsync(CancellationToken cancellationToken)
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                return;
            }

            CancellationTokenSource? linkedCts = null;
            bool lockAcquired = false;
            try
            {
                linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _disposeCts.Token);
                await _writeLock.WaitAsync(linkedCts.Token).ConfigureAwait(false);
                lockAcquired = true;

                if (Volatile.Read(ref _disposed) != 0 || _requestsCompleted)
                {
                    return;
                }

                await call.RequestStream.CompleteAsync().ConfigureAwait(false);
                _requestsCompleted = true;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested && Volatile.Read(ref _disposed) == 0)
            {
                throw;
            }
            catch (Exception ex) when (ex is InvalidOperationException or RpcException or IOException or OperationCanceledException or ObjectDisposedException)
            {
                // Stream already closed or disposed.
            }
            finally
            {
                if (lockAcquired)
                {
                    _writeLock.Release();
                }

                linkedCts?.Dispose();
            }
        }

        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            await _disposeCts.CancelAsync().ConfigureAwait(false);

            bool lockAcquired = false;
            try
            {
                lockAcquired = await _writeLock.WaitAsync(TimeSpan.FromMilliseconds(250)).ConfigureAwait(false);
                if (lockAcquired && !_requestsCompleted)
                {
                    await call.RequestStream.CompleteAsync().ConfigureAwait(false);
                    _requestsCompleted = true;
                }
            }
            catch (Exception ex) when (ex is InvalidOperationException or RpcException or IOException or OperationCanceledException or ObjectDisposedException)
            {
                // Stream already closed.
            }
            finally
            {
                if (lockAcquired)
                {
                    _writeLock.Release();
                }

                call.Dispose();
                _disposeCts.Dispose();
            }
        }

        private async Task WriteFrameAsync(ConsumeClientFrame frame, CancellationToken cancellationToken)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

            CancellationTokenSource? linkedCts = null;
            bool lockAcquired = false;
            try
            {
                try
                {
                    linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _disposeCts.Token);
                }
                catch (ObjectDisposedException)
                {
                    throw new ObjectDisposedException(nameof(GrpcBrokerConsumeStream));
                }

                await _writeLock.WaitAsync(linkedCts.Token).ConfigureAwait(false);
                lockAcquired = true;

                ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
                if (_requestsCompleted)
                {
                    throw new InvalidOperationException("ConsumeStream request stream has already been completed.");
                }

                await call.RequestStream.WriteAsync(frame, linkedCts.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (Volatile.Read(ref _disposed) != 0 && !cancellationToken.IsCancellationRequested)
            {
                throw new ObjectDisposedException(nameof(GrpcBrokerConsumeStream));
            }
            finally
            {
                if (lockAcquired)
                {
                    _writeLock.Release();
                }

                linkedCts?.Dispose();
            }
        }
    }
}
