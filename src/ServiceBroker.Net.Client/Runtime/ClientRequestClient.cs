using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Client.Configuration;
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

        TResponse payload = PolymorphicPayloadDeserializer.Deserialize<TResponse>(responseEnvelope, registry, serializer);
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
            T1 payload1 = PolymorphicPayloadDeserializer.Deserialize<T1>(responseEnvelope, registry, serializer);
            return new Response<T1, T2>(
                new Response<T1>(payload1, responseEnvelope.MessageId, responseEnvelope.CorrelationId, responseEnvelope.Headers));
        }

        RegisteredMessageType reg2 = registry.Register<T2>();
        if (MatchesMessageType(responseEnvelope, reg2.PrimaryUrn))
        {
            T2 payload2 = PolymorphicPayloadDeserializer.Deserialize<T2>(responseEnvelope, registry, serializer);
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
        OutgoingMessagePipeline.ApplyAmbientCorrelation(sendContext, ambientConsumeAccessor?.Current);
        configure?.Invoke(sendContext);

        BrokerRequestTransportResponse? rawResponse = null;

        await OutgoingMessagePipeline.ExecuteSingleAsync(
            request,
            sendContext,
            isPublish: false,
            ServiceBrokerDiagnostics.Operations.Request,
            explicitDestination: destinationEndpoint,
            destinationService: null,
            messageKind: ServiceBrokerHeaders.MessageKinds.Request,
            startProduceActivity: true,
            activeScopeProvider,
            scopeFactory,
            config,
            registry,
            serializer,
            timeProvider,
            async (requestEnvelope, bytes, reg, _, ct) =>
            {
                rawResponse = await transport.RequestAsync(
                    destinationEndpoint,
                    requestEnvelope.MessageId,
                    bytes,
                    effectiveTimeout,
                    ct).ConfigureAwait(false);
                ServiceBrokerMetrics.RecordMessageSent(destinationEndpoint ?? reg.PrimaryUrn, ServiceBrokerDiagnostics.Components.Client);
            },
            cancellationToken).ConfigureAwait(false);

        if (rawResponse is null)
        {
            throw new InvalidOperationException("Request send filter short-circuited without executing the request transport.");
        }

        MessageEnvelope responseEnvelope = serializer.DeserializeEnvelope(rawResponse.EnvelopeJsonUtf8);

        bool isFault = rawResponse.IsFault
            || string.Equals(responseEnvelope.MessageType, RequestFaultPayload.MessageTypeUrn, StringComparison.Ordinal)
            || (responseEnvelope.Headers.TryGetValue(ServiceBrokerHeaders.MessageKind, out string? kind)
                && string.Equals(kind, ServiceBrokerHeaders.MessageKinds.Fault, StringComparison.OrdinalIgnoreCase));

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
}
