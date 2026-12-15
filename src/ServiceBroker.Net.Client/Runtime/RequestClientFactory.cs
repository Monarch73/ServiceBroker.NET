using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Singleton factory creating <see cref="IRequestClient{TRequest}"/> instances with merged registration defaults
/// and explicit endpoint/timeout overrides.
/// </summary>
internal sealed class RequestClientFactory
{
    private readonly IBrokerGrpcTransport _transport;
    private readonly OutgoingMessagePipeline _pipeline;
    private readonly ClientConfigurationSnapshot _config;
    private readonly MessageTypeRegistry _registry;
    private readonly IMessageSerializer _serializer;
    private readonly MessageUpcasterPipeline? _upcasterPipeline;

    public RequestClientFactory(
        IBrokerGrpcTransport transport,
        OutgoingMessagePipeline pipeline,
        ClientConfigurationSnapshot config,
        MessageTypeRegistry registry,
        IMessageSerializer serializer,
        MessageUpcasterPipeline? upcasterPipeline = null)
    {
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(pipeline);
        ArgumentNullException.ThrowIfNull(config);
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(serializer);

        _transport = transport;
        _pipeline = pipeline;
        _config = config;
        _registry = registry;
        _serializer = serializer;
        _upcasterPipeline = upcasterPipeline;
    }

    public IRequestClient<TRequest> Create<TRequest>(
        string? destinationEndpoint = null,
        TimeSpan? timeout = null,
        ConsumeContextAccessor? ambientConsumeAccessor = null,
        IServiceProvider? activeScopeProvider = null)
        where TRequest : class
    {
        _config.RequestClients.TryGetValue(typeof(TRequest), out RequestClientRegistration? registration);
        string? effectiveEndpoint = destinationEndpoint ?? registration?.DestinationEndpoint;
        TimeSpan effectiveDefaultTimeout = timeout ?? registration?.DefaultTimeout ?? _config.Options.DefaultRequestTimeout;

        return new ClientRequestClient<TRequest>(
            effectiveEndpoint,
            effectiveDefaultTimeout,
            _transport,
            _pipeline,
            _registry,
            _serializer,
            ambientConsumeAccessor,
            _upcasterPipeline,
            activeScopeProvider);
    }
}
