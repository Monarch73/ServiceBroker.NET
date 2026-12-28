using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Strongly typed Request/Response client executing dedicated-dialog RPC exchanges via <c>BrokerService.Request</c>
/// (<c>FR-029</c>, <c>FR-030</c>, <c>FR-031</c>, <c>ADR-009</c>).
/// </summary>
internal sealed class ClientRequestClient<TRequest> : IRequestClient<TRequest>
    where TRequest : class
{
    private readonly string? _destinationEndpoint;
    private readonly TimeSpan _defaultTimeout;
    private readonly IBrokerGrpcTransport _transport;
    private readonly OutgoingMessagePipeline _pipeline;
    private readonly MessageTypeRegistry _registry;
    private readonly IMessageSerializer _serializer;
    private readonly ConsumeContextAccessor? _ambientConsumeAccessor;
    private readonly MessageUpcasterPipeline? _upcasterPipeline;
    private readonly IServiceProvider? _activeScopeProvider;

    public ClientRequestClient(
        string? destinationEndpoint,
        TimeSpan defaultTimeout,
        IBrokerGrpcTransport transport,
        OutgoingMessagePipeline pipeline,
        MessageTypeRegistry registry,
        IMessageSerializer serializer,
        ConsumeContextAccessor? ambientConsumeAccessor = null,
        MessageUpcasterPipeline? upcasterPipeline = null,
        IServiceProvider? activeScopeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(pipeline);
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(serializer);

        _destinationEndpoint = destinationEndpoint;
        _defaultTimeout = defaultTimeout;
        _transport = transport;
        _pipeline = pipeline;
        _registry = registry;
        _serializer = serializer;
        _ambientConsumeAccessor = ambientConsumeAccessor;
        _upcasterPipeline = upcasterPipeline;
        _activeScopeProvider = activeScopeProvider;
    }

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

        RegisteredMessageType expectedReg = _registry.Register<TResponse>();
        if (!MessageEnvelopeMatcher.MatchesMessageType(responseEnvelope, expectedReg.PrimaryUrn))
        {
            throw new MessageSerializationException(
                $"Received unexpected response message type '{responseEnvelope.MessageType}' (expected '{expectedReg.PrimaryUrn}').");
        }

        TResponse payload = PolymorphicPayloadDeserializer.Deserialize<TResponse>(responseEnvelope, _registry, _serializer);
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

        RegisteredMessageType reg1 = _registry.Register<T1>();
        if (MessageEnvelopeMatcher.MatchesMessageType(responseEnvelope, reg1.PrimaryUrn))
        {
            T1 payload1 = PolymorphicPayloadDeserializer.Deserialize<T1>(responseEnvelope, _registry, _serializer);
            return new Response<T1, T2>(
                new Response<T1>(payload1, responseEnvelope.MessageId, responseEnvelope.CorrelationId, responseEnvelope.Headers));
        }

        RegisteredMessageType reg2 = _registry.Register<T2>();
        if (MessageEnvelopeMatcher.MatchesMessageType(responseEnvelope, reg2.PrimaryUrn))
        {
            T2 payload2 = PolymorphicPayloadDeserializer.Deserialize<T2>(responseEnvelope, _registry, _serializer);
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

        TimeSpan effectiveTimeout = timeoutOverride ?? _defaultTimeout;
        if (effectiveTimeout <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException("Request timeout must be greater than zero.");
        }

        var sendContext = new SendContext<TRequest>(request);
        OutgoingMessagePipeline.ApplyAmbientCorrelation(sendContext, _ambientConsumeAccessor?.Current);
        configure?.Invoke(sendContext);

        BrokerRequestTransportResponse rawResponse = await _pipeline.ExecuteSingleWithResultAsync(
            request,
            sendContext,
            OutgoingDispatchSpec.Request(
                _destinationEndpoint,
                _activeScopeProvider,
                OutgoingMessagePipeline.ResolvePropagatedAlternateHops(_ambientConsumeAccessor?.Current)),
            (Transport: _transport, DestinationEndpoint: _destinationEndpoint, Timeout: effectiveTimeout),
            static async (prepared, state, ct) =>
            {
                BrokerRequestTransportResponse response = await state.Transport.RequestAsync(
                    state.DestinationEndpoint,
                    prepared.Envelope.MessageId,
                    prepared.EnvelopeBytes,
                    state.Timeout,
                    ct).ConfigureAwait(false);
                ServiceBrokerMetrics.RecordMessageSent(
                    state.DestinationEndpoint ?? prepared.MessageType.PrimaryUrn,
                    ServiceBrokerDiagnostics.Components.Client);
                return response;
            },
            shortCircuitErrorMessage: "Request send filter short-circuited without executing the request transport.",
            cancellationToken).ConfigureAwait(false);

        MessageEnvelope responseEnvelope = _serializer.DeserializeEnvelope(rawResponse.EnvelopeJsonUtf8);

        bool isFault = rawResponse.IsFault
            || string.Equals(responseEnvelope.MessageType, RequestFaultPayload.MessageTypeUrn, StringComparison.Ordinal)
            || (responseEnvelope.Headers.TryGetValue(ServiceBrokerHeaders.MessageKind, out string? kind)
                && string.Equals(kind, ServiceBrokerHeaders.MessageKinds.Fault, StringComparison.OrdinalIgnoreCase));

        if (isFault)
        {
            var fault = (RequestFaultPayload)_serializer.DeserializePayload(responseEnvelope.Payload, typeof(RequestFaultPayload));
            throw new RequestFaultException(
                fault.RequestMessageId,
                fault.ExceptionType,
                fault.Message,
                fault.ErrorCode);
        }

        if (_upcasterPipeline is not null)
        {
            responseEnvelope = _upcasterPipeline.UpcastIfNeeded(responseEnvelope);
        }

        return responseEnvelope;
    }
}
