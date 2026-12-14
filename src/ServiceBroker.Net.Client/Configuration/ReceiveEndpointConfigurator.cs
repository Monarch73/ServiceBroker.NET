using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Client.Configuration;

internal sealed class ReceiveEndpointConfigurator(string endpointName, Action<Type> registerConsumer) : IReceiveEndpointConfigurator
{
    private readonly Action<Type> _registerConsumer = registerConsumer;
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
        _registerConsumer(typeof(TConsumer));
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
        ArgumentNullException.ThrowIfNull(consumerType);
        if (!_consumerTypes.Contains(consumerType))
        {
            _consumerTypes.Add(consumerType);
        }
    }

    public ReceiveEndpointConfigurator Clone()
    {
        var clone = new ReceiveEndpointConfigurator(EndpointName, _registerConsumer)
        {
            ConcurrencyLimit = ConcurrencyLimit,
            ReceiveBatchSize = ReceiveBatchSize,
            ReceiveWaitTimeout = ReceiveWaitTimeout,
            EnableNativePoisonMessageHandling = EnableNativePoisonMessageHandling,
            PoisonRollbackThreshold = PoisonRollbackThreshold,
            UnhandledMessagePolicy = UnhandledMessagePolicy,
            ExpiredMessagePolicy = ExpiredMessagePolicy,
            ImmediateRetryPolicy = ImmediateRetryPolicy,
            DelayedRedeliveryPolicy = DelayedRedeliveryPolicy,
        };
        clone._consumerTypes.AddRange(_consumerTypes);
        clone._consumeFilterTypes.AddRange(_consumeFilterTypes);
        return clone;
    }
}
