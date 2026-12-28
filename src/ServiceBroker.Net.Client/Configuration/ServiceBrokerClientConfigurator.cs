using System.Reflection;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Security;

namespace ServiceBroker.Net.Client.Configuration;

internal sealed class ServiceBrokerClientConfigurator(IServiceCollection? services = null)
    : IServiceBrokerClientConfigurator, IServiceBrokerClientServiceConfigurator
{
    private sealed record PendingTemporaryEndpoint(string? NamePrefix, ReceiveEndpointConfigurator Configurator);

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
    private readonly List<PendingTemporaryEndpoint> _pendingTemporaryEndpoints = [];
    private readonly Dictionary<Type, IConsumerDefinition> _explicitDefinitions = [];
    private readonly Dictionary<Type, IConsumerDefinition> _scannedDefinitions = [];
    private readonly Dictionary<Type, RequestClientRegistration> _requestClients = [];
    private readonly List<StartupRecurringScheduleDefinition> _recurringSchedules = [];
    private readonly HashSet<string> _recurringScheduleKeys = new(StringComparer.OrdinalIgnoreCase);
    private bool _configureEndpointsInvoked;
    private RetryPolicyDefinition _globalImmediateRetry = RetryPolicyDefinition.Disabled;
    private RetryPolicyDefinition _globalDelayedRedelivery = RetryPolicyDefinition.Disabled;
    private KillSwitchPolicyDefinition _globalKillSwitch = KillSwitchPolicyDefinition.Disabled;
    private CircuitBreakerPolicyDefinition _globalCircuitBreaker = CircuitBreakerPolicyDefinition.Disabled;
    private RateLimitPolicyDefinition _globalRateLimit = RateLimitPolicyDefinition.Disabled;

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

    public IServiceBrokerClientConfigurator AddBusObserver<TObserver>() where TObserver : class, IBusObserver
    {
        Services.TryAddEnumerable(ServiceDescriptor.Singleton<IBusObserver, TObserver>());
        return this;
    }

    public IServiceBrokerClientConfigurator AddReceiveObserver<TObserver>() where TObserver : class, IReceiveObserver
    {
        Services.TryAddEnumerable(ServiceDescriptor.Singleton<IReceiveObserver, TObserver>());
        return this;
    }

    public IServiceBrokerClientConfigurator AddConsumeObserver<TObserver>() where TObserver : class, IConsumeObserver
    {
        Services.TryAddEnumerable(ServiceDescriptor.Singleton<IConsumeObserver, TObserver>());
        return this;
    }

    public IServiceBrokerClientConfigurator AddSendObserver<TObserver>() where TObserver : class, ISendObserver
    {
        Services.TryAddEnumerable(ServiceDescriptor.Singleton<ISendObserver, TObserver>());
        return this;
    }

    public IServiceBrokerClientConfigurator AddPublishObserver<TObserver>() where TObserver : class, IPublishObserver
    {
        Services.TryAddEnumerable(ServiceDescriptor.Singleton<IPublishObserver, TObserver>());
        return this;
    }

    public IServiceBrokerClientConfigurator AddConsumer<TConsumer>() where TConsumer : class
    {
        RegisterConsumerType(typeof(TConsumer));
        return this;
    }

    public IServiceBrokerClientConfigurator AddConsumer<TConsumer, TDefinition>()
        where TConsumer : class
        where TDefinition : class, IConsumerDefinition
    {
        AddConsumer(typeof(TConsumer), CreateConsumerDefinition(typeof(TDefinition)));
        return this;
    }

    public void AddConsumer(Type consumerType, IConsumerDefinition? definition = null)
    {
        ArgumentNullException.ThrowIfNull(consumerType);
        RegisterConsumerType(consumerType);

        if (definition is null)
        {
            return;
        }

        ValidateConsumerDefinition(definition);

        if (definition.ConsumerType != consumerType)
        {
            throw new ServiceBrokerConfigurationException(
                $"Consumer definition '{definition.GetType().FullName}' targets consumer '{definition.ConsumerType.FullName}', expected '{consumerType.FullName}'.");
        }

        _explicitDefinitions[consumerType] = definition;
    }

    public IServiceBrokerClientConfigurator AddConsumers(params ReadOnlySpan<Assembly> assemblies)
    {
        foreach (Assembly assembly in assemblies)
        {
            ArgumentNullException.ThrowIfNull(assembly);
            foreach (Type type in assembly.GetTypes())
            {
                if (type is not { IsClass: true, IsAbstract: false, IsGenericTypeDefinition: false })
                {
                    continue;
                }

                if (ClientConfigurationValidator.GetConsumedMessageTypes(type).Count > 0)
                {
                    RegisterConsumerType(type);
                }

                if (typeof(IConsumerDefinition).IsAssignableFrom(type))
                {
                    RegisterScannedDefinition(type);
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

    public IServiceBrokerClientConfigurator TemporaryEndpoint(string namePrefix, Action<ITemporaryEndpointConfigurator> configure)
    {
        ArgumentNullException.ThrowIfNull(namePrefix);
        ArgumentNullException.ThrowIfNull(configure);

        var endpointCfg = new ReceiveEndpointConfigurator(string.Empty, RegisterConsumerType)
        {
            IsTemporary = true,
        };
        endpointCfg.ResetDefaultEnableDeadLetterQueue(false);
        configure(endpointCfg);
        _pendingTemporaryEndpoints.Add(new PendingTemporaryEndpoint(namePrefix, endpointCfg));
        return this;
    }

    public IServiceBrokerClientConfigurator TemporaryEndpoint(Action<ITemporaryEndpointConfigurator> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);

        var endpointCfg = new ReceiveEndpointConfigurator(string.Empty, RegisterConsumerType)
        {
            IsTemporary = true,
        };
        endpointCfg.ResetDefaultEnableDeadLetterQueue(false);
        configure(endpointCfg);
        _pendingTemporaryEndpoints.Add(new PendingTemporaryEndpoint(NamePrefix: null, endpointCfg));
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

    public IServiceBrokerClientConfigurator UseKillSwitch(Action<IKillSwitchConfigurator> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        var impl = new KillSwitchConfigurator();
        configure(impl);
        _globalKillSwitch = impl.Build();
        return this;
    }

    public IServiceBrokerClientConfigurator UseCircuitBreaker(Action<ICircuitBreakerConfigurator> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        var impl = new CircuitBreakerConfigurator();
        configure(impl);
        _globalCircuitBreaker = impl.Build();
        return this;
    }

    public IServiceBrokerClientConfigurator UseRateLimit(int rateLimit, TimeSpan interval) =>
        UseRateLimit(cfg => cfg.SlidingWindow(rateLimit, interval));

    public IServiceBrokerClientConfigurator UseRateLimit(Action<IRateLimitConfigurator> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        var impl = new RateLimitConfigurator();
        configure(impl);
        _globalRateLimit = impl.Build();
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

    public IServiceBrokerClientConfigurator AddRecurringSend<TMessage>(
        string scheduleKey,
        string endpointName,
        string cronExpression,
        TMessage message,
        Action<RecurringScheduleOptions>? configure = null) where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(message);
        RegisterStartupRecurringSchedule(
            scheduleKey,
            isPublish: false,
            endpointName,
            cronExpression,
            message,
            message.GetType(),
            configure);
        AddMessageType<TMessage>();
        return this;
    }

    public IServiceBrokerClientConfigurator AddRecurringPublish<TMessage>(
        string scheduleKey,
        string cronExpression,
        TMessage message,
        Action<RecurringScheduleOptions>? configure = null) where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(message);
        RegisterStartupRecurringSchedule(
            scheduleKey,
            isPublish: true,
            endpointName: null,
            cronExpression,
            message,
            message.GetType(),
            configure);
        AddMessageType<TMessage>();
        return this;
    }

    public ClientConfigurationSnapshot BuildSnapshot(
        MessageTypeRegistry registry,
        IEndpointNameFormatter endpointNameFormatter)
    {
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(endpointNameFormatter);

        ServiceBrokerClientOptions options = BuildAndValidateOptions();
        RegisterExplicitMessageTypes(registry);
        Dictionary<string, ReceiveEndpointConfigurator> effectiveEndpoints = ResolveEffectiveEndpoints(endpointNameFormatter, options);

        var builtEndpoints = new List<ClientEndpointRegistration>(effectiveEndpoints.Count);
        foreach (ReceiveEndpointConfigurator ep in effectiveEndpoints.Values.OrderBy(static e => e.EndpointName, StringComparer.Ordinal))
        {
            builtEndpoints.Add(CompileEndpointRegistration(ep, registry, options));
        }

        return new ClientConfigurationSnapshot(
            options,
            builtEndpoints,
            [.. _globalConsumeFilters],
            [.. _globalSendFilters],
            [.. _globalPublishFilters],
            new Dictionary<Type, RequestClientRegistration>(_requestClients),
            [.. _recurringSchedules]);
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

    private Dictionary<string, ReceiveEndpointConfigurator> ResolveEffectiveEndpoints(
        IEndpointNameFormatter endpointNameFormatter,
        ServiceBrokerClientOptions options)
    {
        Dictionary<string, ReceiveEndpointConfigurator> allExplicitEndpoints = BuildExplicitEndpointMap(options);
        var effectiveEndpoints = new Dictionary<string, ReceiveEndpointConfigurator>(allExplicitEndpoints.Count, StringComparer.OrdinalIgnoreCase);

        if (!_configureEndpointsInvoked)
        {
            foreach (KeyValuePair<string, ReceiveEndpointConfigurator> kvp in allExplicitEndpoints)
            {
                effectiveEndpoints[kvp.Key] = kvp.Value.Clone();
            }

            return effectiveEndpoints;
        }

        var explicitlyBoundConsumers = new HashSet<Type>(
            allExplicitEndpoints.Values.SelectMany(static e => e.ConsumerTypes));
        var endpointDefinitions = new Dictionary<string, List<IConsumerDefinition>>(StringComparer.OrdinalIgnoreCase);
        var autoBoundConsumers = new Dictionary<string, List<Type>>(StringComparer.OrdinalIgnoreCase);

        foreach (KeyValuePair<string, ReceiveEndpointConfigurator> kvp in allExplicitEndpoints)
        {
            foreach (Type consumerType in kvp.Value.ConsumerTypes)
            {
                if (GetEffectiveDefinition(consumerType) is { } definition)
                {
                    AddEndpointDefinition(endpointDefinitions, kvp.Key, definition);
                }
            }
        }

        foreach (Type consumerType in _registeredConsumerTypes)
        {
            if (explicitlyBoundConsumers.Contains(consumerType))
            {
                continue;
            }

            IConsumerDefinition? definition = GetEffectiveDefinition(consumerType);
            string endpointName = definition?.EndpointName ?? endpointNameFormatter.FormatEndpointName(consumerType);
            ClientConfigurationValidator.ValidateEndpointName(endpointName);

            if (!autoBoundConsumers.TryGetValue(endpointName, out List<Type>? consumers))
            {
                consumers = [];
                autoBoundConsumers[endpointName] = consumers;
            }

            consumers.Add(consumerType);

            if (definition is not null)
            {
                AddEndpointDefinition(endpointDefinitions, endpointName, definition);
            }
        }

        var allEndpointNames = new HashSet<string>(allExplicitEndpoints.Keys, StringComparer.OrdinalIgnoreCase);
        allEndpointNames.UnionWith(autoBoundConsumers.Keys);

        foreach (string endpointName in allEndpointNames)
        {
            bool isExplicit = allExplicitEndpoints.TryGetValue(endpointName, out ReceiveEndpointConfigurator? explicitEndpoint);
            var merged = new ReceiveEndpointConfigurator(endpointName, RegisterConsumerType);
            if (isExplicit && explicitEndpoint!.IsTemporary)
            {
                merged.IsTemporary = true;
                merged.ResetDefaultEnableDeadLetterQueue(false);
            }

            if (endpointDefinitions.TryGetValue(endpointName, out List<IConsumerDefinition>? definitions))
            {
                foreach (IConsumerDefinition definition in definitions)
                {
                    definition.Configure(merged);
                }
            }

            explicitEndpoint?.ApplyExplicitOverridesTo(merged);

            if (autoBoundConsumers.TryGetValue(endpointName, out List<Type>? consumers))
            {
                foreach (Type consumerType in consumers)
                {
                    merged.AddConsumerType(consumerType);
                }
            }

            effectiveEndpoints[endpointName] = merged;
        }

        return effectiveEndpoints;
    }

    private Dictionary<string, ReceiveEndpointConfigurator> BuildExplicitEndpointMap(ServiceBrokerClientOptions options)
    {
        var allExplicit = new Dictionary<string, ReceiveEndpointConfigurator>(
            _endpoints.Count + _pendingTemporaryEndpoints.Count,
            StringComparer.OrdinalIgnoreCase);

        foreach (KeyValuePair<string, ReceiveEndpointConfigurator> kvp in _endpoints)
        {
            allExplicit[kvp.Key] = kvp.Value;
        }

        foreach (PendingTemporaryEndpoint pending in _pendingTemporaryEndpoints)
        {
            if (string.IsNullOrWhiteSpace(options.ClientInstanceId))
            {
                throw new ServiceBrokerConfigurationException(
                    "ServiceBrokerClientOptions.ClientInstanceId must not be null or whitespace when configuring a temporary endpoint.");
            }

            string effectivePrefix = pending.NamePrefix ?? options.ApplicationName;
            string slug = TemporaryEndpointSlugGenerator.Generate(effectivePrefix, options.ClientInstanceId);
            ClientConfigurationValidator.ValidateEndpointName(slug);

            if (allExplicit.TryGetValue(slug, out ReceiveEndpointConfigurator? existing))
            {
                string message = existing.IsTemporary
                    ? $"Duplicate temporary endpoint prefix '{effectivePrefix}' (resolved slug '{slug}') configured on ServiceBroker.Net.Client."
                    : $"Temporary endpoint '{slug}' collides with an existing durable receive endpoint of the same name.";
                throw new ServiceBrokerConfigurationException(message);
            }

            allExplicit[slug] = pending.Configurator.Clone(slug);
        }

        return allExplicit;
    }

    private ClientEndpointRegistration CompileEndpointRegistration(
        ReceiveEndpointConfigurator ep,
        MessageTypeRegistry registry,
        ServiceBrokerClientOptions options)
    {
        ClientConfigurationValidator.ValidateEndpoint(ep);

        var bindings = new List<ConsumerMessageBinding>();
        foreach (Type consumerType in ep.ConsumerTypes)
        {
            foreach (Type consumedType in ClientConfigurationValidator.GetConsumedMessageTypes(consumerType))
            {
                if (DefaultMessageTypeNameFormatter.IsClosedGenericBatchType(consumedType))
                {
                    Type innerType = consumedType.GetGenericArguments()[0];
                    if (DefaultMessageTypeNameFormatter.IsClosedGenericBatchType(innerType))
                    {
                        throw new ServiceBrokerConfigurationException(
                            $"Consumer '{consumerType.FullName}' cannot consume nested batch type '{consumedType.FullName}'. Batch<Batch<TMessage>> is not supported.");
                    }

                    BatchOptions batchOptions = ep.GetBatchOptions(consumerType, innerType) ?? new BatchOptions();
                    ClientConfigurationValidator.ValidateBatchOptions(ep.EndpointName, consumerType, innerType, batchOptions);
                    RegisteredMessageType reg = registry.Register(innerType);
                    bindings.Add(new ConsumerMessageBinding(consumerType, innerType, reg.PrimaryUrn, batchOptions));
                }
                else
                {
                    RegisteredMessageType reg = registry.Register(consumedType);
                    bindings.Add(new ConsumerMessageBinding(consumerType, consumedType, reg.PrimaryUrn));
                }
            }
        }

        KillSwitchPolicyDefinition killSwitch = ep.KillSwitchPolicy ?? _globalKillSwitch;
        CircuitBreakerPolicyDefinition circuitBreaker = ep.CircuitBreakerPolicy ?? _globalCircuitBreaker;
        RateLimitPolicyDefinition rateLimit = ep.RateLimitPolicy ?? _globalRateLimit;

        IReadOnlyList<SubscriptionBinding> subscriptionBindings = CompileSubscriptionBindings(ep.EndpointName, bindings, ep.SubscriptionBindings);

        var registration = new ClientEndpointRegistration(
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
            ep.DelayedRedeliveryPolicy ?? _globalDelayedRedelivery,
            killSwitch.IsEnabled ? killSwitch : null,
            circuitBreaker.IsEnabled ? circuitBreaker : null,
            rateLimit.IsEnabled ? rateLimit : null,
            ep.PublishFaults ?? options.PublishFaults,
            ep.IsTemporary,
            ep.IsTemporary ? ep.TtlAfterDisconnect : null,
            ep.EnableDeadLetterQueue)
        {
            SubscriptionBindings = subscriptionBindings,
        };

        ClientConfigurationValidator.ValidateCompiledBatchBindings(registration);
        return registration;
    }

    private static List<SubscriptionBinding> CompileSubscriptionBindings(
        string endpointName,
        List<ConsumerMessageBinding> consumerBindings,
        IReadOnlyList<PendingSubscriptionBinding> pendingBindings)
    {
        var urnByMessageType = new Dictionary<Type, string>();
        var distinctUrns = new List<string>();
        var seenUrns = new HashSet<string>(StringComparer.Ordinal);
        for (int i = 0; i < consumerBindings.Count; i++)
        {
            ConsumerMessageBinding consumerBinding = consumerBindings[i];
            urnByMessageType.TryAdd(consumerBinding.MessageType, consumerBinding.MessageTypeUrn);
            if (seenUrns.Add(consumerBinding.MessageTypeUrn))
            {
                distinctUrns.Add(consumerBinding.MessageTypeUrn);
            }
        }

        var compiled = new List<SubscriptionBinding>();
        var seenBindings = new HashSet<SubscriptionBinding>();
        var explicitlyBoundUrns = new HashSet<string>(StringComparer.Ordinal);

        for (int i = 0; i < pendingBindings.Count; i++)
        {
            PendingSubscriptionBinding pending = pendingBindings[i];
            if (!urnByMessageType.TryGetValue(pending.MessageType, out string? urn))
            {
                throw new ServiceBrokerConfigurationException(
                    $"Endpoint '{endpointName}' declares a subscription binding for message type '{pending.MessageType.FullName}', which is not consumed by any consumer registered on that endpoint.");
            }

            SubscriptionBinding binding = SubscriptionBinding.Create(
                urn,
                pending.RoutingKeyPattern,
                pending.HeaderFilters,
                pending.HeaderMatchMode);
            explicitlyBoundUrns.Add(urn);
            if (seenBindings.Add(binding))
            {
                compiled.Add(binding);
            }
        }

        for (int i = 0; i < distinctUrns.Count; i++)
        {
            string urn = distinctUrns[i];
            if (explicitlyBoundUrns.Contains(urn))
            {
                continue;
            }

            SubscriptionBinding unfiltered = SubscriptionBinding.CreateUnfiltered(urn);
            if (seenBindings.Add(unfiltered))
            {
                compiled.Add(unfiltered);
            }
        }

        return compiled;
    }

    private void RegisterStartupRecurringSchedule(
        string scheduleKey,
        bool isPublish,
        string? endpointName,
        string cronExpression,
        object message,
        Type messageClrType,
        Action<RecurringScheduleOptions>? configure)
    {
        var options = new RecurringScheduleOptions();
        configure?.Invoke(options);

        (string validKey, string normalizedCron, string timeZoneId, Dictionary<string, string> headers, string? routingKey) =
            ClientConfigurationValidator.ValidateRecurringSchedule(
                scheduleKey,
                isPublish,
                endpointName,
                cronExpression,
                options);

        if (!_recurringScheduleKeys.Add(validKey))
        {
            throw new ServiceBrokerConfigurationException(
                $"Duplicate recurring schedule key '{validKey}' configured on ServiceBroker.Net.Client.");
        }

        _recurringSchedules.Add(new StartupRecurringScheduleDefinition(
            ScheduleKey: validKey,
            IsPublish: isPublish,
            EndpointName: isPublish ? null : endpointName,
            CronExpression: normalizedCron,
            TimeZoneId: timeZoneId,
            MisfirePolicy: options.MisfirePolicy,
            PartitionKey: string.IsNullOrWhiteSpace(options.PartitionKey) ? null : options.PartitionKey,
            TimeToLive: options.TimeToLive,
            Headers: headers,
            Message: message,
            MessageClrType: messageClrType,
            RoutingKey: routingKey));
    }

    private void RegisterConsumerType(Type consumerType)
    {
        ClientConfigurationValidator.ValidateAndGetConsumedMessageTypes(consumerType);

        if (!_registeredConsumerTypes.Contains(consumerType))
        {
            _registeredConsumerTypes.Add(consumerType);
        }
    }

    private void RegisterScannedDefinition(Type definitionType)
    {
        IConsumerDefinition definition = CreateConsumerDefinition(definitionType);
        ValidateConsumerDefinition(definition);

        if (_scannedDefinitions.TryGetValue(definition.ConsumerType, out IConsumerDefinition? existing))
        {
            if (existing.GetType() != definition.GetType())
            {
                throw new ServiceBrokerConfigurationException(
                    $"Duplicate conflicting scanned consumer definitions found for consumer '{definition.ConsumerType.FullName}': " +
                    $"'{existing.GetType().FullName}' and '{definition.GetType().FullName}'.");
            }

            return;
        }

        _scannedDefinitions[definition.ConsumerType] = definition;
    }

    private IConsumerDefinition? GetEffectiveDefinition(Type consumerType) =>
        _explicitDefinitions.TryGetValue(consumerType, out IConsumerDefinition? explicitDef)
            ? explicitDef
            : _scannedDefinitions.GetValueOrDefault(consumerType);

    private static void AddEndpointDefinition(
        Dictionary<string, List<IConsumerDefinition>> endpointDefinitions,
        string endpointName,
        IConsumerDefinition definition)
    {
        if (!endpointDefinitions.TryGetValue(endpointName, out List<IConsumerDefinition>? list))
        {
            list = [];
            endpointDefinitions[endpointName] = list;
        }

        if (!list.Contains(definition))
        {
            list.Add(definition);
        }
    }

    private static IConsumerDefinition CreateConsumerDefinition(Type definitionType)
    {
        if (definitionType.IsAbstract || definitionType.IsInterface || definitionType.IsGenericTypeDefinition)
        {
            throw new ServiceBrokerConfigurationException(
                $"Consumer definition type '{definitionType.FullName}' must be a concrete non-generic class implementing IConsumerDefinition.");
        }

        object? instance;
        try
        {
            instance = Activator.CreateInstance(definitionType);
        }
        catch (TargetInvocationException ex)
        {
            Exception inner = ex.InnerException ?? ex;
            throw new ServiceBrokerConfigurationException(
                $"Failed to instantiate consumer definition '{definitionType.FullName}': {inner.Message}",
                inner);
        }
        catch (MemberAccessException ex)
        {
            throw new ServiceBrokerConfigurationException(
                $"Failed to instantiate consumer definition '{definitionType.FullName}'. Ensure it has a public parameterless constructor.",
                ex);
        }

        if (instance is not IConsumerDefinition definition)
        {
            throw new ServiceBrokerConfigurationException(
                $"Consumer definition type '{definitionType.FullName}' does not implement IConsumerDefinition.");
        }

        return definition;
    }

    private static void ValidateConsumerDefinition(IConsumerDefinition definition)
    {
        if (definition.ConsumerType is null)
        {
            throw new ServiceBrokerConfigurationException(
                $"Consumer definition '{definition.GetType().FullName}' returned a null ConsumerType.");
        }

        if (definition.EndpointName is not null)
        {
            ClientConfigurationValidator.ValidateEndpointName(definition.EndpointName);
        }

        if (definition.ConcurrentMessageLimit is { } limit && limit < 1)
        {
            throw new ServiceBrokerConfigurationException(
                $"Consumer definition '{definition.GetType().FullName}' ConcurrentMessageLimit must be >= 1.");
        }
    }
}
