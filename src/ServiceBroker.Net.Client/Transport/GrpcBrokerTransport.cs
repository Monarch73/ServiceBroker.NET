using System.Diagnostics;
using System.Security.Cryptography.X509Certificates;
using Grpc.Core;
using Grpc.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Protocol.V1;
using ServiceBroker.Net.Security;

namespace ServiceBroker.Net.Client.Transport;

/// <summary>
/// Production HTTP/2 gRPC transport backed by <see cref="GrpcChannel"/> and <c>servicebroker.v1.BrokerService</c>.
/// </summary>
internal sealed class GrpcBrokerTransport : IBrokerGrpcTransport, IDisposable
{
    private const int MinTimeoutMs = 1;
    private static readonly TimeSpan GrpcDeadlineHeadroom = TimeSpan.FromSeconds(5);

    private readonly ServiceBrokerClientOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly string _clientHostName;
    private readonly GrpcChannel _channel;
    private readonly BrokerService.BrokerServiceClient _client;
    private int _disposed;

    public GrpcBrokerTransport(
        ServiceBrokerClientOptions options,
        TimeProvider? timeProvider = null,
        IClientCredentialsProvider? credentialsProvider = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        _options = options;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _clientHostName = Environment.MachineName;

        GrpcChannelOptions channelOptions = BuildChannelOptions(options, credentialsProvider);
        _channel = GrpcChannel.ForAddress(options.ServiceAddress, channelOptions);
        _client = new BrokerService.BrokerServiceClient(_channel);
    }

    internal static GrpcChannelOptions BuildChannelOptions(
        ServiceBrokerClientOptions options,
        IClientCredentialsProvider? credentialsProvider = null)
    {
        ArgumentNullException.ThrowIfNull(options);

        IClientCredentialsProvider? effectiveProvider = credentialsProvider ?? options.CredentialsProvider;
        int maxGrpcSize = Math.Max(options.MaxMessageSizeBytes, options.MaxBatchPayloadBytes) + ServiceBrokerClientDefaults.GrpcFramingHeadroomBytes;
        var channelOptions = new GrpcChannelOptions
        {
            MaxReceiveMessageSize = maxGrpcSize,
            MaxSendMessageSize = maxGrpcSize,
        };

        ConfigureChannelCredentials(channelOptions, options, effectiveProvider);
        options.ConfigureGrpcChannel?.Invoke(channelOptions);

        // Preserve ConfigureGrpcChannel precedence:
        // - Custom Credentials set by callback remain intact.
        // - SocketsHttpHandler set by callback gets ClientCertificate appended only if not already present.
        // - Non-SocketsHttpHandler or custom HttpClient is left untouched.
        // - When both HttpHandler and HttpClient remain null, build the default SocketsHttpHandler with keep-alive settings.
        if (channelOptions.HttpHandler is SocketsHttpHandler existingSocketsHandler && options.ClientCertificate is not null)
        {
            EnsureClientCertificateAttached(existingSocketsHandler, options.ClientCertificate);
        }
        else if (channelOptions.HttpHandler is null && channelOptions.HttpClient is null)
        {
            var socketsHandler = new SocketsHttpHandler
            {
                EnableMultipleHttp2Connections = true,
                PooledConnectionIdleTimeout = Timeout.InfiniteTimeSpan,
                KeepAlivePingDelay = options.GrpcKeepAlivePingDelay,
                KeepAlivePingTimeout = options.GrpcKeepAlivePingTimeout,
            };

            if (options.ClientCertificate is not null)
            {
                EnsureClientCertificateAttached(socketsHandler, options.ClientCertificate);
            }

            channelOptions.HttpHandler = socketsHandler;
            channelOptions.DisposeHttpClient = true;
        }

        return channelOptions;
    }

    internal static async Task ApplyCallCredentialsAsync(
        IClientCredentialsProvider provider,
        Metadata metadata,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(provider);
        ArgumentNullException.ThrowIfNull(metadata);

        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        await provider.ApplyCredentialsAsync(headers, cancellationToken).ConfigureAwait(false);

        foreach ((string key, string value) in headers)
        {
            if (string.IsNullOrWhiteSpace(key))
            {
                continue;
            }

            metadata.Add(key.Trim().ToLowerInvariant(), value);
        }
    }

    public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        RegisterEndpointRequest request = GrpcProtoMapper.ToRegisterEndpointRequest(
            _options,
            endpoint,
            ComputeTimeoutMs(endpoint.ReceiveWaitTimeout));

        return ExecuteUnaryRpcAsync(
            (Request: request, endpoint.EndpointName, endpoint.IsTemporary),
            static (client, state, _, ct) => (Task)client.RegisterEndpointAsync(state.Request, cancellationToken: ct).ResponseAsync,
            static state => $"Failed to register endpoint '{state.EndpointName}' with ServiceBroker.Net.Service.",
            cancellationToken,
            includeTraceMetadata: false,
            specialRpcExceptionMapper: static (ex, state) =>
                state.IsTemporary
                    ? GrpcRpcExceptionMapper.TranslateTemporaryRegistration(
                        ex,
                        state.EndpointName,
                        $"Failed to register temporary endpoint '{state.EndpointName}' with ServiceBroker.Net.Service.")
                    : null);
    }

    public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        UnregisterEndpointRequest request = GrpcProtoMapper.ToUnregisterEndpointRequest(_options.ClientInstanceId, endpoint.EndpointName);

        return ExecuteUnaryRpcAsync(
            (Request: request, endpoint.EndpointName),
            static async (client, state, headers, ct) =>
            {
                UnregisterEndpointResponse response = await client
                    .UnregisterEndpointAsync(state.Request, headers: headers, cancellationToken: ct)
                    .ConfigureAwait(false);
                return response.Unregistered;
            },
            static state => $"Failed to unregister temporary endpoint '{state.EndpointName}' with ServiceBroker.Net.Service.",
            cancellationToken,
            includeTraceMetadata: false);
    }

    public Task SendAsync(OutgoingTransportMessage message, CancellationToken cancellationToken)
    {
        var request = new SendRequest
        {
            Message = GrpcProtoMapper.ToProtoOutgoing(message),
        };

        return ExecuteUnaryRpcAsync(
            (Request: request, message.EndpointName),
            static (client, state, headers, ct) => (Task)client.SendAsync(state.Request, headers: headers, cancellationToken: ct).ResponseAsync,
            static state => $"Failed to send message to endpoint '{state.EndpointName}'.",
            cancellationToken);
    }

    public Task SendBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count == 0)
        {
            return Task.CompletedTask;
        }

        var request = new SendBatchRequest();
        foreach (OutgoingTransportMessage msg in messages)
        {
            request.Messages.Add(GrpcProtoMapper.ToProtoOutgoing(msg));
        }

        return ExecuteUnaryRpcAsync(
            (Request: request, messages.Count),
            static (client, state, headers, ct) => (Task)client.SendBatchAsync(state.Request, headers: headers, cancellationToken: ct).ResponseAsync,
            static state => $"Failed to send batch of {state.Count} message(s).",
            cancellationToken);
    }

    public Task<int> PublishAsync(OutgoingTransportMessage message, CancellationToken cancellationToken)
    {
        var request = new PublishRequest
        {
            Message = GrpcProtoMapper.ToProtoOutgoing(message),
        };

        return ExecuteUnaryRpcAsync(
            request,
            static async (client, req, headers, ct) =>
            {
                PublishResponse response = await client.PublishAsync(req, headers: headers, cancellationToken: ct).ConfigureAwait(false);
                return response.SubscriberCount;
            },
            static _ => "Failed to publish event to ServiceBroker.Net.Service.",
            cancellationToken);
    }

    public Task PublishBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count == 0)
        {
            return Task.CompletedTask;
        }

        var request = new PublishBatchRequest();
        foreach (OutgoingTransportMessage msg in messages)
        {
            request.Messages.Add(GrpcProtoMapper.ToProtoOutgoing(msg));
        }

        return ExecuteUnaryRpcAsync(
            (Request: request, messages.Count),
            static (client, state, headers, ct) => (Task)client.PublishBatchAsync(state.Request, headers: headers, cancellationToken: ct).ResponseAsync,
            static state => $"Failed to publish batch of {state.Count} event(s).",
            cancellationToken);
    }

    public Task<ScheduledTransportResult> ScheduleMessageAsync(
        ScheduledTransportMessage message,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);
        ScheduleMessageRequest request = GrpcProtoMapper.ToScheduleMessageRequest(message);

        return ExecuteUnaryRpcAsync(
            (Request: request, message.TokenId, message.Message.EndpointName),
            static async (client, state, headers, ct) =>
            {
                ScheduleMessageResponse response = await client
                    .ScheduleMessageAsync(state.Request, headers: headers, cancellationToken: ct)
                    .ConfigureAwait(false);
                return GrpcProtoMapper.ToScheduledTransportResult(response);
            },
            static state => string.IsNullOrEmpty(state.EndpointName)
                ? $"Failed to schedule published message '{state.TokenId}'."
                : $"Failed to schedule message '{state.TokenId}' to endpoint '{state.EndpointName}'.",
            cancellationToken);
    }

    public Task<bool> CancelScheduledMessageAsync(Guid tokenId, CancellationToken cancellationToken)
    {
        var request = new CancelScheduledMessageRequest
        {
            TokenId = tokenId.ToString("D"),
        };

        return ExecuteUnaryRpcAsync(
            (Request: request, TokenId: tokenId),
            static async (client, state, headers, ct) =>
            {
                CancelScheduledMessageResponse response = await client
                    .CancelScheduledMessageAsync(state.Request, headers: headers, cancellationToken: ct)
                    .ConfigureAwait(false);
                return response.Cancelled;
            },
            static state => $"Failed to cancel scheduled message '{state.TokenId}'.",
            cancellationToken);
    }

    public Task<RecurringScheduleTransportHandle> UpsertRecurringScheduleAsync(
        RecurringScheduleTransportRequest request,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);
        UpsertRecurringScheduleRequest protoRequest = GrpcProtoMapper.ToUpsertRecurringScheduleRequest(request);

        return ExecuteUnaryRpcAsync(
            (Request: protoRequest, request.ScheduleKey),
            static async (client, state, headers, ct) =>
            {
                UpsertRecurringScheduleResponse response = await client
                    .UpsertRecurringScheduleAsync(state.Request, headers: headers, cancellationToken: ct)
                    .ConfigureAwait(false);
                return GrpcProtoMapper.ToRecurringScheduleTransportHandle(response);
            },
            static state => $"Failed to upsert recurring schedule '{state.ScheduleKey}'.",
            cancellationToken);
    }

    public Task<RecurringScheduleTransportActionResult> PauseRecurringScheduleAsync(
        string scheduleKey,
        CancellationToken cancellationToken)
    {
        var request = new RecurringScheduleKeyRequest { ScheduleKey = scheduleKey };

        return ExecuteUnaryRpcAsync(
            (Request: request, ScheduleKey: scheduleKey),
            static async (client, state, headers, ct) =>
            {
                RecurringScheduleActionResponse response = await client
                    .PauseRecurringScheduleAsync(state.Request, headers: headers, cancellationToken: ct)
                    .ConfigureAwait(false);
                return GrpcProtoMapper.ToRecurringScheduleTransportActionResult(response);
            },
            static state => $"Failed to pause recurring schedule '{state.ScheduleKey}'.",
            cancellationToken);
    }

    public Task<RecurringScheduleTransportActionResult> ResumeRecurringScheduleAsync(
        string scheduleKey,
        CancellationToken cancellationToken)
    {
        var request = new RecurringScheduleKeyRequest { ScheduleKey = scheduleKey };

        return ExecuteUnaryRpcAsync(
            (Request: request, ScheduleKey: scheduleKey),
            static async (client, state, headers, ct) =>
            {
                RecurringScheduleActionResponse response = await client
                    .ResumeRecurringScheduleAsync(state.Request, headers: headers, cancellationToken: ct)
                    .ConfigureAwait(false);
                return GrpcProtoMapper.ToRecurringScheduleTransportActionResult(response);
            },
            static state => $"Failed to resume recurring schedule '{state.ScheduleKey}'.",
            cancellationToken);
    }

    public Task<RecurringScheduleTransportTriggerResult> TriggerRecurringScheduleAsync(
        string scheduleKey,
        CancellationToken cancellationToken)
    {
        var request = new RecurringScheduleKeyRequest { ScheduleKey = scheduleKey };

        return ExecuteUnaryRpcAsync(
            (Request: request, ScheduleKey: scheduleKey),
            static async (client, state, headers, ct) =>
            {
                TriggerRecurringScheduleResponse response = await client
                    .TriggerRecurringScheduleAsync(state.Request, headers: headers, cancellationToken: ct)
                    .ConfigureAwait(false);
                return GrpcProtoMapper.ToRecurringScheduleTransportTriggerResult(response);
            },
            static state => $"Failed to trigger recurring schedule '{state.ScheduleKey}'.",
            cancellationToken);
    }

    public Task<bool> DeleteRecurringScheduleAsync(
        string scheduleKey,
        CancellationToken cancellationToken)
    {
        var request = new RecurringScheduleKeyRequest { ScheduleKey = scheduleKey };

        return ExecuteUnaryRpcAsync(
            (Request: request, ScheduleKey: scheduleKey),
            static async (client, state, headers, ct) =>
            {
                DeleteRecurringScheduleResponse response = await client
                    .DeleteRecurringScheduleAsync(state.Request, headers: headers, cancellationToken: ct)
                    .ConfigureAwait(false);
                return response.Deleted;
            },
            static state => $"Failed to delete recurring schedule '{state.ScheduleKey}'.",
            cancellationToken);
    }

    public Task<BrokerRequestTransportResponse> RequestAsync(
        string? destinationEndpoint,
        Guid requestMessageId,
        ReadOnlyMemory<byte> requestEnvelopeJsonUtf8,
        TimeSpan timeout,
        CancellationToken cancellationToken)
    {
        BrokerRequestMessage request = GrpcProtoMapper.ToBrokerRequestMessage(
            destinationEndpoint,
            requestEnvelopeJsonUtf8,
            ComputeTimeoutMs(timeout));

        // Give gRPC slightly more deadline headroom than SQL/Service timeout so Service's exact DeadlineExceeded surfaces cleanly
        DateTime grpcDeadline = ComputeGrpcDeadline(_timeProvider, timeout);

        return ExecuteUnaryRpcAsync(
            (Request: request, GrpcDeadline: grpcDeadline, DestinationEndpoint: destinationEndpoint, RequestMessageId: requestMessageId, Timeout: timeout),
            static async (client, state, headers, ct) =>
            {
                BrokerResponseMessage response = await client
                    .RequestAsync(state.Request, headers: headers, deadline: state.GrpcDeadline, cancellationToken: ct)
                    .ConfigureAwait(false);

                return GrpcProtoMapper.ToTransportResponse(response);
            },
            static state => $"Request '{state.RequestMessageId}' to '{state.DestinationEndpoint ?? "(auto)"}' failed.",
            cancellationToken,
            specialRpcExceptionMapper: static (ex, state) =>
                ex.StatusCode == StatusCode.DeadlineExceeded
                    ? new RequestTimeoutException(state.RequestMessageId, state.Timeout)
                    : null);
    }

    public async Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
        ClientEndpointRegistration endpoint,
        CancellationToken cancellationToken,
        CancellationToken handshakeCancellationToken = default)
    {
        AsyncDuplexStreamingCall<ConsumeClientFrame, ConsumeServerFrame>? call = null;
        try
        {
            call = _client.ConsumeStream(cancellationToken: cancellationToken);

            using var initCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, handshakeCancellationToken);
            await call.RequestStream.WriteAsync(
                GrpcProtoMapper.ToConsumeStreamInitFrame(_options, endpoint),
                initCts.Token).ConfigureAwait(false);

            if (endpoint.AllowPipelinedBatchDelivery)
            {
                Metadata responseHeaders = await call.ResponseHeadersAsync.WaitAsync(initCts.Token).ConfigureAwait(false);
                if (!responseHeaders.Any(static entry =>
                    string.Equals(entry.Key, "sb-stream-status", StringComparison.OrdinalIgnoreCase)
                    && string.Equals(entry.Value, "ok", StringComparison.Ordinal)))
                {
                    // Trailers-only rejections (e.g. InvalidArgument) return empty ResponseHeadersAsync;
                    // MoveNext surfaces the server's exact RpcException synchronously during startup.
                    _ = await call.ResponseStream.MoveNext(initCts.Token).ConfigureAwait(false);
                }
            }

            return new GrpcBrokerConsumeStream(call, _clientHostName);
        }
        catch (Exception ex) when (
            (ex is OperationCanceledException || ex is RpcException { StatusCode: StatusCode.Cancelled })
            && (cancellationToken.IsCancellationRequested || handshakeCancellationToken.IsCancellationRequested))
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
            throw GrpcRpcExceptionMapper.Translate(ex, $"Failed to open ConsumeStream for endpoint '{endpoint.EndpointName}'.");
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
            return MinTimeoutMs;
        }

        double totalMs = Math.Ceiling(timeout.TotalMilliseconds);
        return totalMs >= int.MaxValue ? int.MaxValue : Math.Max(MinTimeoutMs, (int)totalMs);
    }

    internal static DateTime ComputeGrpcDeadline(TimeProvider timeProvider, TimeSpan timeout)
    {
        DateTime utcNow = timeProvider.GetUtcNow().UtcDateTime;
        TimeSpan effective = timeout > TimeSpan.Zero ? timeout : TimeSpan.FromMilliseconds(MinTimeoutMs);
        TimeSpan maxRemaining = DateTime.MaxValue - utcNow;
        if (effective >= maxRemaining || maxRemaining - effective <= GrpcDeadlineHeadroom)
        {
            return DateTime.SpecifyKind(DateTime.MaxValue, DateTimeKind.Utc);
        }

        return utcNow.Add(effective).Add(GrpcDeadlineHeadroom);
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

    private async Task ExecuteUnaryRpcAsync<TState>(
        TState state,
        Func<BrokerService.BrokerServiceClient, TState, Metadata?, CancellationToken, Task> rpcCall,
        Func<TState, string> errorContextFactory,
        CancellationToken cancellationToken,
        bool includeTraceMetadata = true,
        Func<RpcException, TState, Exception?>? specialRpcExceptionMapper = null)
    {
        Metadata? headers = includeTraceMetadata ? CreateTraceMetadata() : null;
        try
        {
            await rpcCall(_client, state, headers, cancellationToken).ConfigureAwait(false);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.Cancelled && cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException(cancellationToken);
        }
        catch (RpcException ex)
        {
            if (!cancellationToken.IsCancellationRequested && specialRpcExceptionMapper?.Invoke(ex, state) is { } mappedException)
            {
                throw mappedException;
            }

            throw GrpcRpcExceptionMapper.Translate(ex, errorContextFactory(state));
        }
    }

    private async Task<TResult> ExecuteUnaryRpcAsync<TState, TResult>(
        TState state,
        Func<BrokerService.BrokerServiceClient, TState, Metadata?, CancellationToken, Task<TResult>> rpcCall,
        Func<TState, string> errorContextFactory,
        CancellationToken cancellationToken,
        bool includeTraceMetadata = true,
        Func<RpcException, TState, Exception?>? specialRpcExceptionMapper = null)
    {
        Metadata? headers = includeTraceMetadata ? CreateTraceMetadata() : null;
        try
        {
            return await rpcCall(_client, state, headers, cancellationToken).ConfigureAwait(false);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.Cancelled && cancellationToken.IsCancellationRequested)
        {
            throw new OperationCanceledException(cancellationToken);
        }
        catch (RpcException ex)
        {
            if (!cancellationToken.IsCancellationRequested && specialRpcExceptionMapper?.Invoke(ex, state) is { } mappedException)
            {
                throw mappedException;
            }

            throw GrpcRpcExceptionMapper.Translate(ex, errorContextFactory(state));
        }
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

    private static void ConfigureChannelCredentials(
        GrpcChannelOptions channelOptions,
        ServiceBrokerClientOptions options,
        IClientCredentialsProvider? credentialsProvider)
    {
        if (credentialsProvider is null)
        {
            return;
        }

        CallCredentials callCredentials = CallCredentials.FromInterceptor(async (context, metadata) =>
        {
            await ApplyCallCredentialsAsync(credentialsProvider, metadata, context.CancellationToken).ConfigureAwait(false);
        });

        if (options.ServiceAddress.IsAbsoluteUri
            && string.Equals(options.ServiceAddress.Scheme, Uri.UriSchemeHttps, StringComparison.OrdinalIgnoreCase))
        {
            channelOptions.Credentials = ChannelCredentials.Create(ChannelCredentials.SecureSsl, callCredentials);
            return;
        }

        if (options.ServiceAddress.IsAbsoluteUri
            && string.Equals(options.ServiceAddress.Scheme, Uri.UriSchemeHttp, StringComparison.OrdinalIgnoreCase)
            && options.AllowInsecureCredentials)
        {
            channelOptions.Credentials = ChannelCredentials.Create(ChannelCredentials.Insecure, callCredentials);
            channelOptions.UnsafeUseInsecureChannelCallCredentials = true;
            return;
        }

        throw new ServiceBrokerConfigurationException(
            "Client credentials cannot be sent over an insecure 'http://' ServiceAddress unless ServiceBrokerClientOptions.AllowInsecureCredentials is explicitly set to true.");
    }

    private static void EnsureClientCertificateAttached(SocketsHttpHandler handler, X509Certificate2 certificate)
    {
        // Caller retains ownership of certificate; SocketsHttpHandler does not dispose entries in ClientCertificates.
        handler.SslOptions.ClientCertificates ??= new X509CertificateCollection();
        if (!handler.SslOptions.ClientCertificates.Contains(certificate))
        {
            handler.SslOptions.ClientCertificates.Add(certificate);
        }
    }
}
