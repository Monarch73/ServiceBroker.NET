using System.Reflection;
using System.Text.Json;
using System.Text.RegularExpressions;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client;

/// <summary>
/// Fluent root configurator for <c>services.AddServiceBrokerClient(...)</c> (<c>SPEC-06</c> Section 3.2).
/// </summary>
public interface IServiceBrokerClientConfigurator
{
    /// <summary>Configures connection and runtime options for <c>ServiceBroker.Net.Service</c>.</summary>
    IServiceBrokerClientConfigurator UseBrokerService(Action<ServiceBrokerClientOptions> configure);

    /// <summary>Customizes default <see cref="JsonSerializerOptions"/> used by <see cref="SystemTextJsonMessageSerializer"/>.</summary>
    IServiceBrokerClientConfigurator ConfigureJsonOptions(Action<JsonSerializerOptions> configure);

    /// <summary>Replaces the default <see cref="IMessageSerializer"/> implementation.</summary>
    IServiceBrokerClientConfigurator UseMessageSerializer<TSerializer>() where TSerializer : class, IMessageSerializer;

    /// <summary>Replaces the default <see cref="IEndpointNameFormatter"/> used by <see cref="ConfigureEndpoints"/>.</summary>
    IServiceBrokerClientConfigurator UseEndpointNameFormatter<TFormatter>() where TFormatter : class, IEndpointNameFormatter;

    /// <summary>Replaces the default <see cref="IMessageTypeNameFormatter"/>.</summary>
    IServiceBrokerClientConfigurator UseMessageTypeNameFormatter<TFormatter>() where TFormatter : class, IMessageTypeNameFormatter;

    /// <summary>Registers a schema upcaster executed prior to payload deserialization (<c>FR-005</c>).</summary>
    IServiceBrokerClientConfigurator AddMessageUpcaster<TUpcaster>() where TUpcaster : class, IMessageUpcaster;

    /// <summary>Pre-registers a concrete message contract type in <see cref="MessageTypeRegistry"/> (enabling interface-based polymorphic deserialization, <c>FR-028</c>).</summary>
    IServiceBrokerClientConfigurator AddMessageType<TMessage>() where TMessage : class;

    /// <summary>Adds a global consume middleware filter executed in FIFO registration order (<c>FR-019</c>).</summary>
    IServiceBrokerClientConfigurator AddConsumeFilter<TFilter>() where TFilter : class, IConsumeFilter;

    /// <summary>Adds a global point-to-point send middleware filter executed in FIFO registration order (<c>FR-019</c>).</summary>
    IServiceBrokerClientConfigurator AddSendFilter<TFilter>() where TFilter : class, ISendFilter;

    /// <summary>Adds a global publish middleware filter executed in FIFO registration order (<c>FR-019</c>).</summary>
    IServiceBrokerClientConfigurator AddPublishFilter<TFilter>() where TFilter : class, IPublishFilter;

    /// <summary>Explicitly registers a consumer class implementing one or more <see cref="IConsumer{TMessage}"/> interfaces (<c>FR-017</c>).</summary>
    IServiceBrokerClientConfigurator AddConsumer<TConsumer>() where TConsumer : class;

    /// <summary>Scans the specified assemblies and registers all concrete non-abstract <see cref="IConsumer{TMessage}"/> types (<c>FR-017</c>).</summary>
    IServiceBrokerClientConfigurator AddConsumers(params ReadOnlySpan<Assembly> assemblies);

    /// <summary>Explicitly configures a named receive endpoint and its bound consumers (<c>FR-017</c>).</summary>
    IServiceBrokerClientConfigurator ReceiveEndpoint(string endpointName, Action<IReceiveEndpointConfigurator> configure);

    /// <summary>Automatically binds any registered consumers not yet assigned to an explicit endpoint using <see cref="IEndpointNameFormatter"/> (<c>FR-017</c>).</summary>
    IServiceBrokerClientConfigurator ConfigureEndpoints();

    /// <summary>Configures the default Tier 1 immediate in-process retry policy applied to all receive endpoints (<c>FR-036</c>).</summary>
    IServiceBrokerClientConfigurator UseImmediateRetry(Action<IRetryConfigurator> configure);

    /// <summary>Configures the default Tier 2 durable delayed redelivery policy applied to all receive endpoints (<c>FR-037</c>).</summary>
    IServiceBrokerClientConfigurator UseDelayedRedelivery(Action<IDelayedRedeliveryConfigurator> configure);

    /// <summary>Registers default destination endpoint routing and timeout for strongly typed <see cref="IRequestClient{TRequest}"/> resolution (<c>SPEC-06</c> §3.2).</summary>
    /// <typeparam name="TRequest">The request message contract type.</typeparam>
    /// <param name="destinationEndpoint">Optional explicit destination receive endpoint name.</param>
    /// <param name="timeout">Optional default request timeout.</param>
    /// <returns>The updated configurator.</returns>
    IServiceBrokerClientConfigurator AddRequestClient<TRequest>(
        string? destinationEndpoint = null,
        TimeSpan? timeout = null) where TRequest : class;
}

/// <summary>
/// Fluent receive endpoint configurator for <c>ServiceBroker.Net.Client</c> (<c>SPEC-06</c> Section 3.2).
/// </summary>
public interface IReceiveEndpointConfigurator
{
    /// <summary>Gets or sets the maximum concurrent in-flight messages on this endpoint (gRPC credit window, default 1).</summary>
    int ConcurrencyLimit { get; set; }

    /// <summary>Gets or sets the conversation-group SQL receive batch size (default 1).</summary>
    int ReceiveBatchSize { get; set; }

    /// <summary>Gets or sets the SQL <c>WAITFOR (RECEIVE)</c> wait timeout hint (default 5 seconds).</summary>
    TimeSpan ReceiveWaitTimeout { get; set; }

    /// <summary>Gets or sets whether SQL Server native <c>POISON_MESSAGE_HANDLING (STATUS = ON)</c> is enabled (default <see langword="true"/>).</summary>
    bool EnableNativePoisonMessageHandling { get; set; }

    /// <summary>Gets or sets the poison rollback quarantine threshold (default 3, strictly &lt; 5).</summary>
    int PoisonRollbackThreshold { get; set; }

    /// <summary>Gets or sets the policy for messages with no registered consumer on this endpoint (default <see cref="UnhandledMessagePolicy.MoveToDeadLetter"/>).</summary>
    UnhandledMessagePolicy UnhandledMessagePolicy { get; set; }

    /// <summary>Gets or sets the policy for expired messages (default <see cref="ExpiredMessagePolicy.Discard"/>).</summary>
    ExpiredMessagePolicy ExpiredMessagePolicy { get; set; }

    /// <summary>Binds a registered (or newly registered) consumer class to this receive endpoint.</summary>
    IReceiveEndpointConfigurator ConfigureConsumer<TConsumer>() where TConsumer : class;

    /// <summary>Configures an endpoint-specific Tier 1 immediate in-process retry policy overriding the global default (<c>FR-036</c>).</summary>
    IReceiveEndpointConfigurator UseImmediateRetry(Action<IRetryConfigurator> configure);

    /// <summary>Configures an endpoint-specific Tier 2 durable delayed redelivery policy overriding the global default (<c>FR-037</c>).</summary>
    IReceiveEndpointConfigurator UseDelayedRedelivery(Action<IDelayedRedeliveryConfigurator> configure);

    /// <summary>Adds an endpoint-scoped consume filter executed after global consume filters.</summary>
    IReceiveEndpointConfigurator AddConsumeFilter<TFilter>() where TFilter : class, IConsumeFilter;
}

internal sealed record ConsumerMessageBinding(Type ConsumerType, Type MessageType, string MessageTypeUrn);

internal sealed record ClientEndpointRegistration(
    string EndpointName,
    int ConcurrencyLimit,
    int ReceiveBatchSize,
    TimeSpan ReceiveWaitTimeout,
    bool EnableNativePoisonMessageHandling,
    int PoisonRollbackThreshold,
    UnhandledMessagePolicy UnhandledMessagePolicy,
    ExpiredMessagePolicy ExpiredMessagePolicy,
    IReadOnlyList<ConsumerMessageBinding> ConsumerBindings,
    IReadOnlyList<Type> EndpointConsumeFilterTypes,
    RetryPolicyDefinition ImmediateRetryPolicy,
    RetryPolicyDefinition DelayedRedeliveryPolicy);

internal sealed record RequestClientRegistration(string? DestinationEndpoint, TimeSpan? DefaultTimeout);

internal sealed record ClientConfigurationSnapshot(
    ServiceBrokerClientOptions Options,
    IReadOnlyList<ClientEndpointRegistration> Endpoints,
    IReadOnlyList<Type> GlobalConsumeFilterTypes,
    IReadOnlyList<Type> GlobalSendFilterTypes,
    IReadOnlyList<Type> GlobalPublishFilterTypes,
    IReadOnlyDictionary<Type, RequestClientRegistration>? RequestClients = null)
{
    public IReadOnlyDictionary<Type, RequestClientRegistration> RequestClients { get; } =
        RequestClients ?? new Dictionary<Type, RequestClientRegistration>();
}

internal sealed partial class ServiceBrokerClientConfigurator : IServiceBrokerClientConfigurator
{
    [GeneratedRegex("^[a-z0-9][a-z0-9\\-_]{0,63}$", RegexOptions.CultureInvariant)]
    private static partial Regex EndpointNameRegex();

    private readonly List<Action<ServiceBrokerClientOptions>> _optionCallbacks = [];
    private readonly List<Action<JsonSerializerOptions>> _jsonCallbacks = [];
    private readonly List<Type> _registeredConsumerTypes = [];
    private readonly List<Type> _registeredMessageTypes = [];
    private readonly List<Type> _upcasterTypes = [];
    private readonly List<Type> _globalConsumeFilters = [];
    private readonly List<Type> _globalSendFilters = [];
    private readonly List<Type> _globalPublishFilters = [];
    private readonly Dictionary<string, ReceiveEndpointConfiguratorImpl> _endpoints = new(StringComparer.OrdinalIgnoreCase);
    private readonly Dictionary<Type, RequestClientRegistration> _requestClients = [];
    private bool _configureEndpointsInvoked;
    private RetryPolicyDefinition _globalImmediateRetry = RetryPolicyDefinition.Disabled;
    private RetryPolicyDefinition _globalDelayedRedelivery = RetryPolicyDefinition.Disabled;

    public Type? CustomSerializerType { get; private set; }
    public Type? CustomEndpointNameFormatterType { get; private set; }
    public Type? CustomMessageTypeNameFormatterType { get; private set; }
    public IReadOnlyList<Type> RegisteredConsumerTypes => _registeredConsumerTypes;
    public IReadOnlyList<Type> UpcasterTypes => _upcasterTypes;
    public IReadOnlyList<Type> GlobalConsumeFilters => _globalConsumeFilters;
    public IReadOnlyList<Type> GlobalSendFilters => _globalSendFilters;
    public IReadOnlyList<Type> GlobalPublishFilters => _globalPublishFilters;
    public IReadOnlyList<Action<JsonSerializerOptions>> JsonCallbacks => _jsonCallbacks;

    public IServiceBrokerClientConfigurator UseBrokerService(Action<ServiceBrokerClientOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        _optionCallbacks.Add(configure);
        return this;
    }

    public IServiceBrokerClientConfigurator ConfigureJsonOptions(Action<JsonSerializerOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        _jsonCallbacks.Add(configure);
        return this;
    }

    public IServiceBrokerClientConfigurator UseMessageSerializer<TSerializer>() where TSerializer : class, IMessageSerializer
    {
        CustomSerializerType = typeof(TSerializer);
        return this;
    }

    public IServiceBrokerClientConfigurator UseEndpointNameFormatter<TFormatter>() where TFormatter : class, IEndpointNameFormatter
    {
        CustomEndpointNameFormatterType = typeof(TFormatter);
        return this;
    }

    public IServiceBrokerClientConfigurator UseMessageTypeNameFormatter<TFormatter>() where TFormatter : class, IMessageTypeNameFormatter
    {
        CustomMessageTypeNameFormatterType = typeof(TFormatter);
        return this;
    }

    public IServiceBrokerClientConfigurator AddMessageUpcaster<TUpcaster>() where TUpcaster : class, IMessageUpcaster
    {
        _upcasterTypes.Add(typeof(TUpcaster));
        return this;
    }

    public IServiceBrokerClientConfigurator AddMessageType<TMessage>() where TMessage : class
    {
        if (!_registeredMessageTypes.Contains(typeof(TMessage)))
        {
            _registeredMessageTypes.Add(typeof(TMessage));
        }

        return this;
    }

    public IServiceBrokerClientConfigurator AddConsumeFilter<TFilter>() where TFilter : class, IConsumeFilter
    {
        _globalConsumeFilters.Add(typeof(TFilter));
        return this;
    }

    public IServiceBrokerClientConfigurator AddSendFilter<TFilter>() where TFilter : class, ISendFilter
    {
        _globalSendFilters.Add(typeof(TFilter));
        return this;
    }

    public IServiceBrokerClientConfigurator AddPublishFilter<TFilter>() where TFilter : class, IPublishFilter
    {
        _globalPublishFilters.Add(typeof(TFilter));
        return this;
    }

    public IServiceBrokerClientConfigurator AddConsumer<TConsumer>() where TConsumer : class
    {
        RegisterConsumerType(typeof(TConsumer));
        return this;
    }

    public IServiceBrokerClientConfigurator AddConsumers(params ReadOnlySpan<Assembly> assemblies)
    {
        foreach (Assembly assembly in assemblies)
        {
            ArgumentNullException.ThrowIfNull(assembly);
            foreach (Type type in assembly.GetTypes())
            {
                if (type is { IsClass: true, IsAbstract: false, IsGenericTypeDefinition: false }
                    && GetConsumedMessageTypes(type).Count > 0)
                {
                    RegisterConsumerType(type);
                }
            }
        }

        return this;
    }

    public IServiceBrokerClientConfigurator ReceiveEndpoint(string endpointName, Action<IReceiveEndpointConfigurator> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        ValidateEndpointName(endpointName);

        if (_endpoints.ContainsKey(endpointName))
        {
            throw new ServiceBrokerConfigurationException(
                $"Duplicate receive endpoint '{endpointName}' configured on ServiceBroker.Net.Client.");
        }

        var endpointCfg = new ReceiveEndpointConfiguratorImpl(endpointName, RegisterConsumerType);
        configure(endpointCfg);
        _endpoints[endpointName] = endpointCfg;
        return this;
    }

    public IServiceBrokerClientConfigurator ConfigureEndpoints()
    {
        _configureEndpointsInvoked = true;
        return this;
    }

    public IServiceBrokerClientConfigurator UseImmediateRetry(Action<IRetryConfigurator> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        var impl = new RetryConfiguratorImpl();
        configure(impl);
        _globalImmediateRetry = impl.Build();
        return this;
    }

    public IServiceBrokerClientConfigurator UseDelayedRedelivery(Action<IDelayedRedeliveryConfigurator> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        var impl = new DelayedRedeliveryConfiguratorImpl();
        configure(impl);
        _globalDelayedRedelivery = impl.Build();
        return this;
    }

    public IServiceBrokerClientConfigurator AddRequestClient<TRequest>(
        string? destinationEndpoint = null,
        TimeSpan? timeout = null) where TRequest : class
    {
        if (destinationEndpoint is not null)
        {
            ValidateEndpointName(destinationEndpoint);
        }

        if (timeout is { } t && t <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException("Request client timeout must be greater than zero.");
        }

        _requestClients[typeof(TRequest)] = new RequestClientRegistration(destinationEndpoint, timeout);
        AddMessageType<TRequest>();
        return this;
    }

    public IEnumerable<Type> GetAllFilterTypes() =>
        _globalConsumeFilters
            .Concat(_globalSendFilters)
            .Concat(_globalPublishFilters)
            .Concat(_endpoints.Values.SelectMany(static e => e.ConsumeFilterTypes))
            .Distinct();

    public ClientConfigurationSnapshot BuildSnapshot(
        MessageTypeRegistry registry,
        IEndpointNameFormatter endpointNameFormatter)
    {
        var options = new ServiceBrokerClientOptions();
        foreach (Action<ServiceBrokerClientOptions> cb in _optionCallbacks)
        {
            cb(options);
        }

        if (options.ServiceAddress is null)
        {
            throw new ServiceBrokerConfigurationException("ServiceBrokerClientOptions.ServiceAddress is required.");
        }

        if (options.MaxMessageSizeBytes <= 0)
        {
            throw new ServiceBrokerConfigurationException("ServiceBrokerClientOptions.MaxMessageSizeBytes must be greater than zero.");
        }

        if (options.MaxBatchPayloadBytes <= 0)
        {
            throw new ServiceBrokerConfigurationException("ServiceBrokerClientOptions.MaxBatchPayloadBytes must be greater than zero.");
        }

        if (options.ShutdownTimeout <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException("ServiceBrokerClientOptions.ShutdownTimeout must be greater than zero.");
        }

        if (options.DefaultRequestTimeout <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException("ServiceBrokerClientOptions.DefaultRequestTimeout must be greater than zero.");
        }

        if (string.IsNullOrWhiteSpace(options.ApplicationName))
        {
            options.ApplicationName = Assembly.GetEntryAssembly()?.GetName().Name?.ToLowerInvariant() ?? "servicebroker-client";
        }

        foreach (Type explicitMessageType in _registeredMessageTypes)
        {
            registry.Register(explicitMessageType);
        }

        if (_configureEndpointsInvoked)
        {
            var explicitlyBoundConsumers = new HashSet<Type>(
                _endpoints.Values.SelectMany(static e => e.ConsumerTypes));

            foreach (Type consumerType in _registeredConsumerTypes)
            {
                if (explicitlyBoundConsumers.Contains(consumerType))
                {
                    continue;
                }

                string conventionName = endpointNameFormatter.FormatEndpointName(consumerType);
                ValidateEndpointName(conventionName);

                if (!_endpoints.TryGetValue(conventionName, out ReceiveEndpointConfiguratorImpl? endpointCfg))
                {
                    endpointCfg = new ReceiveEndpointConfiguratorImpl(conventionName, RegisterConsumerType);
                    _endpoints[conventionName] = endpointCfg;
                }

                endpointCfg.AddConsumerType(consumerType);
            }
        }

        var builtEndpoints = new List<ClientEndpointRegistration>(_endpoints.Count);
        foreach (ReceiveEndpointConfiguratorImpl ep in _endpoints.Values.OrderBy(static e => e.EndpointName, StringComparer.Ordinal))
        {
            if (ep.ConcurrencyLimit < 1)
            {
                throw new ServiceBrokerConfigurationException(
                    $"Endpoint '{ep.EndpointName}' ConcurrencyLimit must be >= 1.");
            }

            if (ep.ReceiveBatchSize < 1 || ep.ReceiveBatchSize > 1_000)
            {
                throw new ServiceBrokerConfigurationException(
                    $"Endpoint '{ep.EndpointName}' ReceiveBatchSize must be between 1 and 1000.");
            }

            if (ep.PoisonRollbackThreshold < 1 || ep.PoisonRollbackThreshold >= 5)
            {
                throw new ServiceBrokerConfigurationException(
                    $"Endpoint '{ep.EndpointName}' PoisonRollbackThreshold must be between 1 and 4 (strictly below SQL Server's 5-rollback queue shutdown threshold).");
            }

            if (ep.ReceiveWaitTimeout <= TimeSpan.Zero)
            {
                throw new ServiceBrokerConfigurationException(
                    $"Endpoint '{ep.EndpointName}' ReceiveWaitTimeout must be greater than zero.");
            }

            var bindings = new List<ConsumerMessageBinding>();
            foreach (Type consumerType in ep.ConsumerTypes)
            {
                foreach (Type messageType in GetConsumedMessageTypes(consumerType))
                {
                    RegisteredMessageType reg = registry.Register(messageType);
                    bindings.Add(new ConsumerMessageBinding(consumerType, messageType, reg.PrimaryUrn));
                }
            }

            builtEndpoints.Add(new ClientEndpointRegistration(
                ep.EndpointName,
                ep.ConcurrencyLimit,
                ep.ReceiveBatchSize,
                ep.ReceiveWaitTimeout,
                ep.EnableNativePoisonMessageHandling,
                ep.PoisonRollbackThreshold,
                ep.UnhandledMessagePolicy,
                ep.ExpiredMessagePolicy,
                bindings,
                ep.ConsumeFilterTypes.ToArray(),
                ep.ImmediateRetryPolicy ?? _globalImmediateRetry,
                ep.DelayedRedeliveryPolicy ?? _globalDelayedRedelivery));
        }

        return new ClientConfigurationSnapshot(
            options,
            builtEndpoints,
            _globalConsumeFilters.ToArray(),
            _globalSendFilters.ToArray(),
            _globalPublishFilters.ToArray(),
            new Dictionary<Type, RequestClientRegistration>(_requestClients));
    }

    private void RegisterConsumerType(Type consumerType)
    {
        ArgumentNullException.ThrowIfNull(consumerType);
        if (consumerType.IsAbstract || consumerType.IsInterface || GetConsumedMessageTypes(consumerType).Count == 0)
        {
            throw new ServiceBrokerConfigurationException(
                $"Type '{consumerType.FullName}' must be a concrete class implementing at least one IConsumer<TMessage> interface.");
        }

        if (!_registeredConsumerTypes.Contains(consumerType))
        {
            _registeredConsumerTypes.Add(consumerType);
        }
    }

    private static List<Type> GetConsumedMessageTypes(Type consumerType) =>
        consumerType.GetInterfaces()
            .Where(static i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IConsumer<>))
            .Select(static i => i.GetGenericArguments()[0])
            .ToList();

    private static void ValidateEndpointName(string? endpointName)
    {
        if (string.IsNullOrWhiteSpace(endpointName) || !EndpointNameRegex().IsMatch(endpointName))
        {
            throw new ServiceBrokerConfigurationException(
                $"Invalid receive endpoint name '{endpointName}'. Endpoint names must match '^[a-z0-9][a-z0-9-_]{{0,63}}$'.");
        }
    }

    private sealed class ReceiveEndpointConfiguratorImpl(string endpointName, Action<Type> registerConsumer) : IReceiveEndpointConfigurator
    {
        private readonly List<Type> _consumerTypes = [];
        private readonly List<Type> _consumeFilterTypes = [];

        public string EndpointName { get; } = endpointName;
        public int ConcurrencyLimit { get; set; } = 1;
        public int ReceiveBatchSize { get; set; } = 1;
        public TimeSpan ReceiveWaitTimeout { get; set; } = TimeSpan.FromSeconds(5);
        public bool EnableNativePoisonMessageHandling { get; set; } = true;
        public int PoisonRollbackThreshold { get; set; } = 3;
        public UnhandledMessagePolicy UnhandledMessagePolicy { get; set; } = UnhandledMessagePolicy.MoveToDeadLetter;
        public ExpiredMessagePolicy ExpiredMessagePolicy { get; set; } = ExpiredMessagePolicy.Discard;
        public IReadOnlyList<Type> ConsumerTypes => _consumerTypes;
        public IReadOnlyList<Type> ConsumeFilterTypes => _consumeFilterTypes;
        public RetryPolicyDefinition? ImmediateRetryPolicy { get; private set; }
        public RetryPolicyDefinition? DelayedRedeliveryPolicy { get; private set; }

        public IReceiveEndpointConfigurator ConfigureConsumer<TConsumer>() where TConsumer : class
        {
            registerConsumer(typeof(TConsumer));
            AddConsumerType(typeof(TConsumer));
            return this;
        }

        public IReceiveEndpointConfigurator UseImmediateRetry(Action<IRetryConfigurator> configure)
        {
            ArgumentNullException.ThrowIfNull(configure);
            var impl = new RetryConfiguratorImpl();
            configure(impl);
            ImmediateRetryPolicy = impl.Build();
            return this;
        }

        public IReceiveEndpointConfigurator UseDelayedRedelivery(Action<IDelayedRedeliveryConfigurator> configure)
        {
            ArgumentNullException.ThrowIfNull(configure);
            var impl = new DelayedRedeliveryConfiguratorImpl();
            configure(impl);
            DelayedRedeliveryPolicy = impl.Build();
            return this;
        }

        public IReceiveEndpointConfigurator AddConsumeFilter<TFilter>() where TFilter : class, IConsumeFilter
        {
            _consumeFilterTypes.Add(typeof(TFilter));
            return this;
        }

        public void AddConsumerType(Type consumerType)
        {
            if (!_consumerTypes.Contains(consumerType))
            {
                _consumerTypes.Add(consumerType);
            }
        }
    }
}
