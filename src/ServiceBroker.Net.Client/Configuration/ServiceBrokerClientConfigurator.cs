using System.Reflection;
using System.Text.Json;
using System.Text.RegularExpressions;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Configuration;

internal sealed partial class ServiceBrokerClientConfigurator : IServiceBrokerClientConfigurator
{
    private const string EndpointNamePattern = "^[a-z0-9][a-z0-9\\-_]{0,63}$";

    [GeneratedRegex(EndpointNamePattern, RegexOptions.CultureInvariant)]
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

        if (options.GrpcKeepAlivePingDelay <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException("ServiceBrokerClientOptions.GrpcKeepAlivePingDelay must be greater than zero.");
        }

        if (options.GrpcKeepAlivePingTimeout <= TimeSpan.Zero)
        {
            throw new ServiceBrokerConfigurationException("ServiceBrokerClientOptions.GrpcKeepAlivePingTimeout must be greater than zero.");
        }

        if (string.IsNullOrWhiteSpace(options.ApplicationName))
        {
            options.ApplicationName = Assembly.GetEntryAssembly()?.GetName().Name?.ToLowerInvariant()
                ?? ServiceBrokerClientDefaults.DefaultApplicationName;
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

            if (ep.ReceiveBatchSize < 1 || ep.ReceiveBatchSize > ServiceBrokerClientDefaults.MaxReceiveBatchSize)
            {
                throw new ServiceBrokerConfigurationException(
                    $"Endpoint '{ep.EndpointName}' ReceiveBatchSize must be between 1 and {ServiceBrokerClientDefaults.MaxReceiveBatchSize}.");
            }

            if (ep.PoisonRollbackThreshold < 1 || ep.PoisonRollbackThreshold >= ServiceBrokerClientDefaults.SqlServerPoisonRollbackLimit)
            {
                throw new ServiceBrokerConfigurationException(
                    $"Endpoint '{ep.EndpointName}' PoisonRollbackThreshold must be between 1 and {ServiceBrokerClientDefaults.MaxPoisonRollbackThreshold} (strictly below SQL Server's {ServiceBrokerClientDefaults.SqlServerPoisonRollbackLimit}-rollback queue shutdown threshold).");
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
                $"Invalid receive endpoint name '{endpointName}'. Endpoint names must match '{EndpointNamePattern}'.");
        }
    }

    private sealed class ReceiveEndpointConfiguratorImpl(string endpointName, Action<Type> registerConsumer) : IReceiveEndpointConfigurator
    {
        private readonly List<Type> _consumerTypes = [];
        private readonly List<Type> _consumeFilterTypes = [];

        public string EndpointName { get; } = endpointName;
        public int ConcurrencyLimit { get; set; } = ServiceBrokerClientDefaults.DefaultConcurrencyLimit;
        public int ReceiveBatchSize { get; set; } = ServiceBrokerClientDefaults.DefaultReceiveBatchSize;
        public TimeSpan ReceiveWaitTimeout { get; set; } = ServiceBrokerClientDefaults.DefaultReceiveWaitTimeout;
        public bool EnableNativePoisonMessageHandling { get; set; } = true;
        public int PoisonRollbackThreshold { get; set; } = ServiceBrokerClientDefaults.DefaultPoisonRollbackThreshold;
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
