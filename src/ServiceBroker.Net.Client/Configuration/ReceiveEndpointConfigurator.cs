using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Configuration;

internal sealed class ReceiveEndpointConfigurator(string endpointName, Action<Type> registerConsumer)
    : ITemporaryEndpointConfigurator
{
    private readonly Action<Type> _registerConsumer = registerConsumer;
    private readonly List<Type> _consumerTypes = [];
    private readonly List<Type> _consumeFilterTypes = [];
    private readonly List<PendingSubscriptionBinding> _subscriptionBindings = [];
    private readonly Dictionary<(Type ConsumerType, Type MessageType), List<Action<BatchOptions>>> _batchConsumerOptions = [];
    private ExplicitPropertyFlags _explicitProperties;

    public string EndpointName { get; } = endpointName;

    public bool IsTemporary { get; internal set; }

    public TimeSpan TtlAfterDisconnect
    {
        get;
        set
        {
            field = value;
            _explicitProperties |= ExplicitPropertyFlags.TtlAfterDisconnect;
        }
    } = ServiceBrokerClientDefaults.DefaultTemporaryEndpointTtl;

    public bool EnableDeadLetterQueue
    {
        get;
        set
        {
            field = value;
            _explicitProperties |= ExplicitPropertyFlags.EnableDeadLetterQueue;
        }
    } = true;

    public int ConcurrencyLimit
    {
        get;
        set
        {
            field = value;
            _explicitProperties |= ExplicitPropertyFlags.ConcurrencyLimit;
        }
    } = ServiceBrokerClientDefaults.DefaultConcurrencyLimit;

    public int ReceiveBatchSize
    {
        get;
        set
        {
            field = value;
            _explicitProperties |= ExplicitPropertyFlags.ReceiveBatchSize;
        }
    } = ServiceBrokerClientDefaults.DefaultReceiveBatchSize;

    public TimeSpan ReceiveWaitTimeout
    {
        get;
        set
        {
            field = value;
            _explicitProperties |= ExplicitPropertyFlags.ReceiveWaitTimeout;
        }
    } = ServiceBrokerClientDefaults.DefaultReceiveWaitTimeout;

    public bool EnableNativePoisonMessageHandling
    {
        get;
        set
        {
            field = value;
            _explicitProperties |= ExplicitPropertyFlags.EnableNativePoisonMessageHandling;
        }
    } = true;

    public int PoisonRollbackThreshold
    {
        get;
        set
        {
            field = value;
            _explicitProperties |= ExplicitPropertyFlags.PoisonRollbackThreshold;
        }
    } = ServiceBrokerClientDefaults.DefaultPoisonRollbackThreshold;

    public UnhandledMessagePolicy UnhandledMessagePolicy
    {
        get;
        set
        {
            field = value;
            _explicitProperties |= ExplicitPropertyFlags.UnhandledMessagePolicy;
        }
    } = UnhandledMessagePolicy.MoveToDeadLetter;

    public ExpiredMessagePolicy ExpiredMessagePolicy
    {
        get;
        set
        {
            field = value;
            _explicitProperties |= ExplicitPropertyFlags.ExpiredMessagePolicy;
        }
    } = ExpiredMessagePolicy.Discard;

    public bool? PublishFaults
    {
        get;
        set
        {
            field = value;
            _explicitProperties |= ExplicitPropertyFlags.PublishFaults;
        }
    }

    public IReadOnlyList<Type> ConsumerTypes => _consumerTypes;
    public IReadOnlyList<Type> ConsumeFilterTypes => _consumeFilterTypes;
    public IReadOnlyList<PendingSubscriptionBinding> SubscriptionBindings => _subscriptionBindings;
    public RetryPolicyDefinition? ImmediateRetryPolicy { get; private set; }
    public RetryPolicyDefinition? DelayedRedeliveryPolicy { get; private set; }
    public KillSwitchPolicyDefinition? KillSwitchPolicy { get; private set; }
    public CircuitBreakerPolicyDefinition? CircuitBreakerPolicy { get; private set; }
    public RateLimitPolicyDefinition? RateLimitPolicy { get; private set; }

    public IReceiveEndpointConfigurator ConfigureConsumer<TConsumer>() where TConsumer : class =>
        ConfigureConsumer(typeof(TConsumer));

    public IReceiveEndpointConfigurator ConfigureConsumer(Type consumerType)
    {
        ArgumentNullException.ThrowIfNull(consumerType);
        _registerConsumer(consumerType);
        AddConsumerType(consumerType);
        return this;
    }

    public IReceiveEndpointConfigurator ConfigureBatchConsumer<TConsumer, TMessage>(Action<BatchOptions>? configure = null)
        where TConsumer : class, IConsumer<Batch<TMessage>>
        where TMessage : class
    {
        _registerConsumer(typeof(TConsumer));
        AddConsumerType(typeof(TConsumer));
        (Type ConsumerType, Type MessageType) key = (typeof(TConsumer), typeof(TMessage));
        if (!_batchConsumerOptions.TryGetValue(key, out List<Action<BatchOptions>>? configurators))
        {
            configurators = [];
            _batchConsumerOptions[key] = configurators;
        }

        if (configure is not null)
        {
            configurators.Add(configure);
        }

        return this;
    }

    internal BatchOptions? GetBatchOptions(Type consumerType, Type messageType)
    {
        if (!_batchConsumerOptions.TryGetValue((consumerType, messageType), out List<Action<BatchOptions>>? configurators))
        {
            return null;
        }

        var options = new BatchOptions();
        for (int i = 0; i < configurators.Count; i++)
        {
            configurators[i](options);
        }

        return options;
    }

    public IReceiveEndpointConfigurator UseImmediateRetry(Action<IRetryConfigurator> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        var impl = new RetryConfigurator();
        configure(impl);
        ImmediateRetryPolicy = impl.Build();
        return this;
    }

    public IReceiveEndpointConfigurator UseDelayedRedelivery(Action<IDelayedRedeliveryConfigurator> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        var impl = new DelayedRedeliveryConfigurator();
        configure(impl);
        DelayedRedeliveryPolicy = impl.Build();
        return this;
    }

    public IReceiveEndpointConfigurator UseKillSwitch(Action<IKillSwitchConfigurator> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        var impl = new KillSwitchConfigurator();
        configure(impl);
        KillSwitchPolicy = impl.Build();
        return this;
    }

    public IReceiveEndpointConfigurator UseCircuitBreaker(Action<ICircuitBreakerConfigurator> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        var impl = new CircuitBreakerConfigurator();
        configure(impl);
        CircuitBreakerPolicy = impl.Build();
        return this;
    }

    public IReceiveEndpointConfigurator UseRateLimit(int rateLimit, TimeSpan interval) =>
        UseRateLimit(cfg => cfg.SlidingWindow(rateLimit, interval));

    public IReceiveEndpointConfigurator UseRateLimit(Action<IRateLimitConfigurator> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        var impl = new RateLimitConfigurator();
        configure(impl);
        RateLimitPolicy = impl.Build();
        return this;
    }

    public IReceiveEndpointConfigurator AddConsumeFilter<TFilter>() where TFilter : class, IConsumeFilter
    {
        _consumeFilterTypes.Add(typeof(TFilter));
        return this;
    }

    public IReceiveEndpointConfigurator BindRoutingKey<TMessage>(string pattern)
        where TMessage : class =>
        Bind<TMessage>(cfg => cfg.WithRoutingKey(pattern));

    public IReceiveEndpointConfigurator BindHeaders<TMessage>(
        IEnumerable<KeyValuePair<string, string>> requiredHeaders,
        HeaderMatchMode matchMode = HeaderMatchMode.All)
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(requiredHeaders);
        return Bind<TMessage>(cfg => cfg.WithHeaders(requiredHeaders, matchMode));
    }

    public IReceiveEndpointConfigurator Bind<TMessage>(Action<ISubscriptionBindingConfigurator> configure)
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(configure);
        var impl = new SubscriptionBindingConfigurator();
        configure(impl);
        _subscriptionBindings.Add(impl.Build(typeof(TMessage)));
        return this;
    }

    public void AddConsumerType(Type consumerType)
    {
        ArgumentNullException.ThrowIfNull(consumerType);
        if (!_consumerTypes.Contains(consumerType))
        {
            _consumerTypes.Add(consumerType);
        }
    }

    internal void ResetDefaultEnableDeadLetterQueue(bool defaultValue)
    {
        ExplicitPropertyFlags previousFlags = _explicitProperties;
        EnableDeadLetterQueue = defaultValue;
        _explicitProperties = previousFlags;
    }

    public ReceiveEndpointConfigurator Clone(string? endpointNameOverride = null)
    {
        var clone = new ReceiveEndpointConfigurator(endpointNameOverride ?? EndpointName, _registerConsumer)
        {
            IsTemporary = IsTemporary,
            TtlAfterDisconnect = TtlAfterDisconnect,
            EnableDeadLetterQueue = EnableDeadLetterQueue,
            ConcurrencyLimit = ConcurrencyLimit,
            ReceiveBatchSize = ReceiveBatchSize,
            ReceiveWaitTimeout = ReceiveWaitTimeout,
            EnableNativePoisonMessageHandling = EnableNativePoisonMessageHandling,
            PoisonRollbackThreshold = PoisonRollbackThreshold,
            UnhandledMessagePolicy = UnhandledMessagePolicy,
            ExpiredMessagePolicy = ExpiredMessagePolicy,
            PublishFaults = PublishFaults,
            ImmediateRetryPolicy = ImmediateRetryPolicy,
            DelayedRedeliveryPolicy = DelayedRedeliveryPolicy,
            KillSwitchPolicy = KillSwitchPolicy,
            CircuitBreakerPolicy = CircuitBreakerPolicy,
            RateLimitPolicy = RateLimitPolicy,
            _explicitProperties = _explicitProperties,
        };
        clone._consumerTypes.AddRange(_consumerTypes);
        clone._consumeFilterTypes.AddRange(_consumeFilterTypes);
        clone._subscriptionBindings.AddRange(_subscriptionBindings);
        foreach (KeyValuePair<(Type ConsumerType, Type MessageType), List<Action<BatchOptions>>> kvp in _batchConsumerOptions)
        {
            clone._batchConsumerOptions[kvp.Key] = [.. kvp.Value];
        }

        return clone;
    }

    public void ApplyExplicitOverridesTo(ReceiveEndpointConfigurator target)
    {
        ArgumentNullException.ThrowIfNull(target);

        if (IsTemporary)
        {
            target.IsTemporary = true;
            if ((_explicitProperties & ExplicitPropertyFlags.TtlAfterDisconnect) != 0)
            {
                target.TtlAfterDisconnect = TtlAfterDisconnect;
            }

            if ((_explicitProperties & ExplicitPropertyFlags.EnableDeadLetterQueue) != 0)
            {
                target.EnableDeadLetterQueue = EnableDeadLetterQueue;
            }
        }

        if ((_explicitProperties & ExplicitPropertyFlags.ConcurrencyLimit) != 0)
        {
            target.ConcurrencyLimit = ConcurrencyLimit;
        }

        if ((_explicitProperties & ExplicitPropertyFlags.ReceiveBatchSize) != 0)
        {
            target.ReceiveBatchSize = ReceiveBatchSize;
        }

        if ((_explicitProperties & ExplicitPropertyFlags.ReceiveWaitTimeout) != 0)
        {
            target.ReceiveWaitTimeout = ReceiveWaitTimeout;
        }

        if ((_explicitProperties & ExplicitPropertyFlags.EnableNativePoisonMessageHandling) != 0)
        {
            target.EnableNativePoisonMessageHandling = EnableNativePoisonMessageHandling;
        }

        if ((_explicitProperties & ExplicitPropertyFlags.PoisonRollbackThreshold) != 0)
        {
            target.PoisonRollbackThreshold = PoisonRollbackThreshold;
        }

        if ((_explicitProperties & ExplicitPropertyFlags.UnhandledMessagePolicy) != 0)
        {
            target.UnhandledMessagePolicy = UnhandledMessagePolicy;
        }

        if ((_explicitProperties & ExplicitPropertyFlags.ExpiredMessagePolicy) != 0)
        {
            target.ExpiredMessagePolicy = ExpiredMessagePolicy;
        }

        if ((_explicitProperties & ExplicitPropertyFlags.PublishFaults) != 0)
        {
            target.PublishFaults = PublishFaults;
        }

        if (ImmediateRetryPolicy is not null)
        {
            target.ImmediateRetryPolicy = ImmediateRetryPolicy;
        }

        if (DelayedRedeliveryPolicy is not null)
        {
            target.DelayedRedeliveryPolicy = DelayedRedeliveryPolicy;
        }

        if (KillSwitchPolicy is not null)
        {
            target.KillSwitchPolicy = KillSwitchPolicy;
        }

        if (CircuitBreakerPolicy is not null)
        {
            target.CircuitBreakerPolicy = CircuitBreakerPolicy;
        }

        if (RateLimitPolicy is not null)
        {
            target.RateLimitPolicy = RateLimitPolicy;
        }

        foreach (Type consumerType in _consumerTypes)
        {
            target.AddConsumerType(consumerType);
        }

        foreach (KeyValuePair<(Type ConsumerType, Type MessageType), List<Action<BatchOptions>>> kvp in _batchConsumerOptions)
        {
            if (!target._batchConsumerOptions.TryGetValue(kvp.Key, out List<Action<BatchOptions>>? targetConfigurators))
            {
                targetConfigurators = [];
                target._batchConsumerOptions[kvp.Key] = targetConfigurators;
            }

            targetConfigurators.AddRange(kvp.Value);
        }

        foreach (Type filterType in _consumeFilterTypes)
        {
            if (!target._consumeFilterTypes.Contains(filterType))
            {
                target._consumeFilterTypes.Add(filterType);
            }
        }

        target._subscriptionBindings.AddRange(_subscriptionBindings);
    }

    [Flags]
    private enum ExplicitPropertyFlags
    {
        None = 0,
        ConcurrencyLimit = 1 << 0,
        ReceiveBatchSize = 1 << 1,
        ReceiveWaitTimeout = 1 << 2,
        EnableNativePoisonMessageHandling = 1 << 3,
        PoisonRollbackThreshold = 1 << 4,
        UnhandledMessagePolicy = 1 << 5,
        ExpiredMessagePolicy = 1 << 6,
        PublishFaults = 1 << 7,
        TtlAfterDisconnect = 1 << 8,
        EnableDeadLetterQueue = 1 << 9,
    }
}
