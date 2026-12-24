using System.Reflection;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Security;

namespace ServiceBroker.Net.Client.Configuration;

internal sealed class ServiceBrokerClientConfigurator(IServiceCollection? services = null)
    : IServiceBrokerClientConfigurator, IServiceBrokerClientServiceConfigurator
{
    private readonly IServiceCollection? _services = services;
    private readonly List<Action<IServiceCollection>> _postRegistrationCallbacks = [];
    private readonly List<Action<ServiceBrokerClientOptions>> _optionCallbacks = [];
    private readonly List<Action<JsonSerializerOptions>> _jsonCallbacks = [];
    private readonly List<Type> _registeredConsumerTypes = [];
    private readonly List<Type> _registeredMessageTypes = [];
    private readonly List<Type> _upcasterTypes = [];
    private readonly List<Type> _globalConsumeFilters = [];
    private readonly List<Type> _globalSendFilters = [];
    private readonly List<Type> _globalPublishFilters = [];
    private readonly Dictionary<string, ReceiveEndpointConfigurator> _endpoints = new(StringComparer.OrdinalIgnoreCase);
    private readonly Dictionary<Type, RequestClientRegistration> _requestClients = [];
    private bool _configureEndpointsInvoked;
    private RetryPolicyDefinition _globalImmediateRetry = RetryPolicyDefinition.Disabled;
    private RetryPolicyDefinition _globalDelayedRedelivery = RetryPolicyDefinition.Disabled;

    public Type? CustomSerializerType { get; private set; }
    public Type? CustomEndpointNameFormatterType { get; private set; }
    public Type? CustomMessageTypeNameFormatterType { get; private set; }
    public Type? CustomCredentialsProviderType { get; private set; }
    public IReadOnlyList<Type> RegisteredConsumerTypes => _registeredConsumerTypes;
    public IReadOnlyList<Type> UpcasterTypes => _upcasterTypes;
    public IReadOnlyList<Type> GlobalConsumeFilters => _globalConsumeFilters;
    public IReadOnlyList<Type> GlobalSendFilters => _globalSendFilters;
    public IReadOnlyList<Type> GlobalPublishFilters => _globalPublishFilters;
    public IReadOnlyList<Action<JsonSerializerOptions>> JsonCallbacks => _jsonCallbacks;
    public IReadOnlyList<Action<IServiceCollection>> PostRegistrationCallbacks => _postRegistrationCallbacks;

    public IServiceCollection Services =>
        _services ?? throw new InvalidOperationException("IServiceCollection was not supplied to this ServiceBrokerClientConfigurator instance.");

    public void ConfigurePostRegistration(Action<IServiceCollection> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        _postRegistrationCallbacks.Add(configure);
    }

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

    public IServiceBrokerClientConfigurator UseCredentialsProvider<TProvider>()
        where TProvider : class, IClientCredentialsProvider
    {
        CustomCredentialsProviderType = typeof(TProvider);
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
                    && ClientConfigurationValidator.GetConsumedMessageTypes(type).Count > 0)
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
        ClientConfigurationValidator.ValidateEndpointName(endpointName);

        if (_endpoints.ContainsKey(endpointName))
        {
            throw new ServiceBrokerConfigurationException(
                $"Duplicate receive endpoint '{endpointName}' configured on ServiceBroker.Net.Client.");
        }

        var endpointCfg = new ReceiveEndpointConfigurator(endpointName, RegisterConsumerType);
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
        var impl = new RetryConfigurator();
        configure(impl);
        _globalImmediateRetry = impl.Build();
        return this;
    }

    public IServiceBrokerClientConfigurator UseDelayedRedelivery(Action<IDelayedRedeliveryConfigurator> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        var impl = new DelayedRedeliveryConfigurator();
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
            ClientConfigurationValidator.ValidateEndpointName(destinationEndpoint);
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
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(endpointNameFormatter);

        ServiceBrokerClientOptions options = BuildAndValidateOptions();
        RegisterExplicitMessageTypes(registry);
        Dictionary<string, ReceiveEndpointConfigurator> effectiveEndpoints = ResolveEffectiveEndpoints(endpointNameFormatter);

        var builtEndpoints = new List<ClientEndpointRegistration>(effectiveEndpoints.Count);
        foreach (ReceiveEndpointConfigurator ep in effectiveEndpoints.Values.OrderBy(static e => e.EndpointName, StringComparer.Ordinal))
        {
            builtEndpoints.Add(CompileEndpointRegistration(ep, registry));
        }

        return new ClientConfigurationSnapshot(
            options,
            builtEndpoints,
            [.. _globalConsumeFilters],
            [.. _globalSendFilters],
            [.. _globalPublishFilters],
            new Dictionary<Type, RequestClientRegistration>(_requestClients));
    }

    private ServiceBrokerClientOptions BuildAndValidateOptions()
    {
        var options = new ServiceBrokerClientOptions();
        foreach (Action<ServiceBrokerClientOptions> cb in _optionCallbacks)
        {
            cb(options);
        }

        ClientConfigurationValidator.ValidateOptions(options, hasCredentialsProvider: CustomCredentialsProviderType is not null);

        if (string.IsNullOrWhiteSpace(options.ApplicationName))
        {
            options.ApplicationName = Assembly.GetEntryAssembly()?.GetName().Name?.ToLowerInvariant()
                ?? ServiceBrokerClientDefaults.DefaultApplicationName;
        }

        return options;
    }

    private void RegisterExplicitMessageTypes(MessageTypeRegistry registry)
    {
        foreach (Type explicitMessageType in _registeredMessageTypes)
        {
            registry.Register(explicitMessageType);
        }
    }

    private Dictionary<string, ReceiveEndpointConfigurator> ResolveEffectiveEndpoints(IEndpointNameFormatter endpointNameFormatter)
    {
        var effectiveEndpoints = new Dictionary<string, ReceiveEndpointConfigurator>(_endpoints.Count, StringComparer.OrdinalIgnoreCase);
        foreach (KeyValuePair<string, ReceiveEndpointConfigurator> kvp in _endpoints)
        {
            effectiveEndpoints[kvp.Key] = kvp.Value.Clone();
        }

        if (!_configureEndpointsInvoked)
        {
            return effectiveEndpoints;
        }

        var explicitlyBoundConsumers = new HashSet<Type>(
            effectiveEndpoints.Values.SelectMany(static e => e.ConsumerTypes));

        foreach (Type consumerType in _registeredConsumerTypes)
        {
            if (explicitlyBoundConsumers.Contains(consumerType))
            {
                continue;
            }

            string conventionName = endpointNameFormatter.FormatEndpointName(consumerType);
            ClientConfigurationValidator.ValidateEndpointName(conventionName);

            if (!effectiveEndpoints.TryGetValue(conventionName, out ReceiveEndpointConfigurator? endpointCfg))
            {
                endpointCfg = new ReceiveEndpointConfigurator(conventionName, RegisterConsumerType);
                effectiveEndpoints[conventionName] = endpointCfg;
            }

            endpointCfg.AddConsumerType(consumerType);
        }

        return effectiveEndpoints;
    }

    private ClientEndpointRegistration CompileEndpointRegistration(ReceiveEndpointConfigurator ep, MessageTypeRegistry registry)
    {
        ClientConfigurationValidator.ValidateEndpoint(ep);

        var bindings = new List<ConsumerMessageBinding>();
        foreach (Type consumerType in ep.ConsumerTypes)
        {
            foreach (Type messageType in ClientConfigurationValidator.GetConsumedMessageTypes(consumerType))
            {
                RegisteredMessageType reg = registry.Register(messageType);
                bindings.Add(new ConsumerMessageBinding(consumerType, messageType, reg.PrimaryUrn));
            }
        }

        return new ClientEndpointRegistration(
            ep.EndpointName,
            ep.ConcurrencyLimit,
            ep.ReceiveBatchSize,
            ep.ReceiveWaitTimeout,
            ep.EnableNativePoisonMessageHandling,
            ep.PoisonRollbackThreshold,
            ep.UnhandledMessagePolicy,
            ep.ExpiredMessagePolicy,
            bindings,
            [.. ep.ConsumeFilterTypes],
            ep.ImmediateRetryPolicy ?? _globalImmediateRetry,
            ep.DelayedRedeliveryPolicy ?? _globalDelayedRedelivery);
    }

    private void RegisterConsumerType(Type consumerType)
    {
        ClientConfigurationValidator.ValidateAndGetConsumedMessageTypes(consumerType);

        if (!_registeredConsumerTypes.Contains(consumerType))
        {
            _registeredConsumerTypes.Add(consumerType);
        }
    }
}
