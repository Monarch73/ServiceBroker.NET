using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Strongly typed Request/Response client executing dedicated-dialog RPC exchanges via <c>BrokerService.Request</c>
/// (<c>FR-029</c>, <c>FR-030</c>, <c>FR-031</c>, <c>ADR-009</c>).
/// </summary>
internal sealed class ClientRequestClient<TRequest>(
    string? destinationEndpoint,
    TimeSpan? defaultTimeout,
    IServiceScopeFactory scopeFactory,
    IBrokerGrpcTransport transport,
    ClientConfigurationSnapshot config,
    MessageTypeRegistry registry,
    IMessageSerializer serializer,
    TimeProvider timeProvider,
    ConsumeContextAccessor? ambientConsumeAccessor = null,
    MessageUpcasterPipeline? upcasterPipeline = null,
    IServiceProvider? activeScopeProvider = null) : IRequestClient<TRequest>
    where TRequest : class
{
    private const string RequestFaultMessageTypeUrn = "urn:message:servicebroker.net:request-fault:v1";

    public Task<Response<TResponse>> GetResponseAsync<TResponse>(
        TRequest request,
        CancellationToken cancellationToken = default,
        TimeSpan? timeout = null)
        where TResponse : class =>
        GetSingleResponseInternalAsync<TResponse>(request, configure: null, timeout, cancellationToken);

    public Task<Response<TResponse>> GetResponseAsync<TResponse>(
        TRequest request,
        Action<SendContext<TRequest>> configure,
        CancellationToken cancellationToken = default,
        TimeSpan? timeout = null)
        where TResponse : class
    {
        ArgumentNullException.ThrowIfNull(configure);
        return GetSingleResponseInternalAsync<TResponse>(request, configure, timeout, cancellationToken);
    }

    public Task<Response<T1, T2>> GetResponseAsync<T1, T2>(
        TRequest request,
        CancellationToken cancellationToken = default,
        TimeSpan? timeout = null)
        where T1 : class
        where T2 : class =>
        GetDualResponseInternalAsync<T1, T2>(request, configure: null, timeout, cancellationToken);

    public Task<Response<T1, T2>> GetResponseAsync<T1, T2>(
        TRequest request,
        Action<SendContext<TRequest>> configure,
        CancellationToken cancellationToken = default,
        TimeSpan? timeout = null)
        where T1 : class
        where T2 : class
    {
        ArgumentNullException.ThrowIfNull(configure);
        return GetDualResponseInternalAsync<T1, T2>(request, configure, timeout, cancellationToken);
    }

    private async Task<Response<TResponse>> GetSingleResponseInternalAsync<TResponse>(
        TRequest request,
        Action<SendContext<TRequest>>? configure,
        TimeSpan? timeout,
        CancellationToken cancellationToken)
        where TResponse : class
    {
        MessageEnvelope responseEnvelope = await ExecuteRequestAsync(request, configure, timeout, cancellationToken)
            .ConfigureAwait(false);

        RegisteredMessageType expectedReg = registry.Register<TResponse>();
        if (!MatchesMessageType(responseEnvelope, expectedReg.PrimaryUrn))
        {
            throw new MessageSerializationException(
                $"Received unexpected response message type '{responseEnvelope.MessageType}' (expected '{expectedReg.PrimaryUrn}').");
        }

        TResponse payload = DeserializeTypedPayload<TResponse>(responseEnvelope);
        return new Response<TResponse>(payload, responseEnvelope.MessageId, responseEnvelope.CorrelationId, responseEnvelope.Headers);
    }

    private async Task<Response<T1, T2>> GetDualResponseInternalAsync<T1, T2>(
        TRequest request,
        Action<SendContext<TRequest>>? configure,
        TimeSpan? timeout,
        CancellationToken cancellationToken)
        where T1 : class
        where T2 : class
    {
        MessageEnvelope responseEnvelope = await ExecuteRequestAsync(request, configure, timeout, cancellationToken)
            .ConfigureAwait(false);

        RegisteredMessageType reg1 = registry.Register<T1>();
        if (MatchesMessageType(responseEnvelope, reg1.PrimaryUrn))
        {
            T1 payload1 = DeserializeTypedPayload<T1>(responseEnvelope);
            return new Response<T1, T2>(
                new Response<T1>(payload1, responseEnvelope.MessageId, responseEnvelope.CorrelationId, responseEnvelope.Headers));
        }

        RegisteredMessageType reg2 = registry.Register<T2>();
        if (MatchesMessageType(responseEnvelope, reg2.PrimaryUrn))
        {
            T2 payload2 = DeserializeTypedPayload<T2>(responseEnvelope);
            return new Response<T1, T2>(
                new Response<T2>(payload2, responseEnvelope.MessageId, responseEnvelope.CorrelationId, responseEnvelope.Headers));
        }

        throw new MessageSerializationException(
            $"Received unexpected response message type '{responseEnvelope.MessageType}' (expected '{reg1.PrimaryUrn}' or '{reg2.PrimaryUrn}').");
    }

    private async Task<MessageEnvelope> ExecuteRequestAsync(
        TRequest request,
        Action<SendContext<TRequest>>? configure,
        TimeSpan? timeoutOverride,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(request);

        TimeSpan effectiveTimeout = timeoutOverride ?? defaultTimeout ?? config.Options.DefaultRequestTimeout;
        if (effectiveTimeout <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException("Request timeout must be greater than zero.");
        }

        var sendContext = new SendContext<TRequest>(request);
        ConsumeContext? ambient = ambientConsumeAccessor?.Current;
        if (ambient is not null)
        {
            sendContext.CorrelationId = ambient.CorrelationId ?? ambient.MessageId;
            sendContext.CausationId = ambient.MessageId;
            sendContext.ConversationId = ambient.ConversationId;
        }

        configure?.Invoke(sendContext);

        BrokerRequestTransportResponse? rawResponse = null;

        await using FilterExecutionScope filterScope = FilterExecutionScope.Enter(activeScopeProvider, scopeFactory);
        await FilterPipelineExecutor.ExecuteSendFiltersAsync(
            filterScope.ServiceProvider,
            config.GlobalSendFilterTypes,
            sendContext,
            async (ctx, ct) =>
            {
                RegisteredMessageType reg = registry.Register(request.GetType());
                using Activity? activity = ServiceBrokerDiagnostics.StartClientProduceActivity(
                    "request",
                    destinationEndpoint ?? reg.PrimaryUrn,
                    ctx.MessageId,
                    reg.PrimaryUrn,
                    ctx.CorrelationId,
                    ctx.ConversationId);

                try
                {
                    MessageEnvelope requestEnvelope = EnvelopeFactory.Create(
                        request,
                        registry,
                        serializer,
                        config.Options.ApplicationName,
                        destinationService: null,
                        ctx,
                        timeProvider,
                        messageKind: "request");

                    ReadOnlyMemory<byte> bytes = serializer.SerializeEnvelope(requestEnvelope);
                    activity?.SetTag(ServiceBrokerDiagnostics.Tags.MessagingMessageBodySize, bytes.Length);
                    rawResponse = await transport.RequestAsync(
                        destinationEndpoint,
                        requestEnvelope.MessageId,
                        bytes,
                        effectiveTimeout,
                        ct).ConfigureAwait(false);
                    ServiceBrokerMetrics.RecordMessageSent(destinationEndpoint ?? reg.PrimaryUrn, "client");
                }
                catch (Exception ex) when (ex is not OutOfMemoryException)
                {
                    ServiceBrokerDiagnostics.RecordException(activity, ex);
                    throw;
                }
            },
            cancellationToken).ConfigureAwait(false);

        if (rawResponse is null)
        {
            throw new InvalidOperationException("Request send filter short-circuited without executing the request transport.");
        }

        MessageEnvelope responseEnvelope = serializer.DeserializeEnvelope(rawResponse.EnvelopeJsonUtf8);

        bool isFault = rawResponse.IsFault
            || string.Equals(responseEnvelope.MessageType, RequestFaultMessageTypeUrn, StringComparison.Ordinal)
            || (responseEnvelope.Headers.TryGetValue(ServiceBrokerHeaders.MessageKind, out string? kind)
                && string.Equals(kind, "fault", StringComparison.OrdinalIgnoreCase));

        if (isFault)
        {
            var fault = (RequestFaultPayload)serializer.DeserializePayload(responseEnvelope.Payload, typeof(RequestFaultPayload));
            throw new RequestFaultException(
                fault.RequestMessageId,
                fault.ExceptionType,
                fault.Message,
                fault.ErrorCode);
        }

        if (upcasterPipeline is not null)
        {
            responseEnvelope = upcasterPipeline.UpcastIfNeeded(responseEnvelope);
        }

        return responseEnvelope;
    }

    private static bool MatchesMessageType(MessageEnvelope envelope, string expectedUrn) =>
        string.Equals(envelope.MessageType, expectedUrn, StringComparison.Ordinal)
        || envelope.MessageTypes.Contains(expectedUrn, StringComparer.Ordinal);

    private TResponse DeserializeTypedPayload<TResponse>(MessageEnvelope envelope)
        where TResponse : class
    {
        Type targetType = typeof(TResponse);
        if (registry.TryGetClrType(envelope.MessageType, out Type? concreteType)
            && concreteType is not null
            && !concreteType.IsInterface
            && !concreteType.IsAbstract
            && typeof(TResponse).IsAssignableFrom(concreteType))
        {
            targetType = concreteType;
        }

        return (TResponse)serializer.DeserializePayload(envelope.Payload, targetType);
    }
}

/// <summary>
/// DI-injectable scoped <see cref="IRequestClient{TRequest}"/> automatically inheriting ambient <see cref="ConsumeContext"/>
/// correlation when resolved inside a consumer scope (<c>FR-016</c>, <c>FR-029</c>, <c>SPEC-06</c> §3.3).
/// </summary>
internal sealed class ScopedRequestClient<TRequest>(
    IServiceProvider scopedProvider,
    IServiceScopeFactory scopeFactory,
    IBrokerGrpcTransport transport,
    ClientConfigurationSnapshot config,
    MessageTypeRegistry registry,
    IMessageSerializer serializer,
    ConsumeContextAccessor accessor,
    TimeProvider? timeProvider = null,
    MessageUpcasterPipeline? upcasterPipeline = null) : IRequestClient<TRequest>
    where TRequest : class
{
    private readonly ClientRequestClient<TRequest> _inner = CreateInner(
        scopedProvider,
        scopeFactory,
        transport,
        config,
        registry,
        serializer,
        accessor,
        timeProvider,
        upcasterPipeline);

    private static ClientRequestClient<TRequest> CreateInner(
        IServiceProvider scopedProvider,
        IServiceScopeFactory scopeFactory,
        IBrokerGrpcTransport transport,
        ClientConfigurationSnapshot config,
        MessageTypeRegistry registry,
        IMessageSerializer serializer,
        ConsumeContextAccessor accessor,
        TimeProvider? timeProvider,
        MessageUpcasterPipeline? upcasterPipeline)
    {
        config.RequestClients.TryGetValue(typeof(TRequest), out RequestClientRegistration? registration);
        return new ClientRequestClient<TRequest>(
            destinationEndpoint: registration?.DestinationEndpoint,
            defaultTimeout: registration?.DefaultTimeout,
            scopeFactory,
            transport,
            config,
            registry,
            serializer,
            timeProvider ?? TimeProvider.System,
            accessor,
            upcasterPipeline,
            activeScopeProvider: scopedProvider);
    }

    public Task<Response<TResponse>> GetResponseAsync<TResponse>(TRequest request, CancellationToken cancellationToken = default, TimeSpan? timeout = null) where TResponse : class =>
        _inner.GetResponseAsync<TResponse>(request, cancellationToken, timeout);

    public Task<Response<TResponse>> GetResponseAsync<TResponse>(TRequest request, Action<SendContext<TRequest>> configure, CancellationToken cancellationToken = default, TimeSpan? timeout = null) where TResponse : class =>
        _inner.GetResponseAsync<TResponse>(request, configure, cancellationToken, timeout);

    public Task<Response<T1, T2>> GetResponseAsync<T1, T2>(TRequest request, CancellationToken cancellationToken = default, TimeSpan? timeout = null) where T1 : class where T2 : class =>
        _inner.GetResponseAsync<T1, T2>(request, cancellationToken, timeout);

    public Task<Response<T1, T2>> GetResponseAsync<T1, T2>(TRequest request, Action<SendContext<TRequest>> configure, CancellationToken cancellationToken = default, TimeSpan? timeout = null) where T1 : class where T2 : class =>
        _inner.GetResponseAsync<T1, T2>(request, configure, cancellationToken, timeout);
}
