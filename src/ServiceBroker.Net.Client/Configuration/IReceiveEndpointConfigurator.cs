using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Client.Configuration;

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

    /// <summary>
    /// Gets or sets whether <c>Fault&lt;TMessage&gt;</c> events are published atomically on terminal dead-letter failures
    /// for this endpoint. Leave <see langword="null"/> to inherit from consumer definitions or <see cref="ServiceBrokerClientOptions.PublishFaults"/>.
    /// </summary>
    bool? PublishFaults { get; set; }

    /// <summary>Binds a registered (or newly registered) consumer class to this receive endpoint.</summary>
    IReceiveEndpointConfigurator ConfigureConsumer<TConsumer>() where TConsumer : class;

    /// <summary>Binds a registered (or newly registered) concrete consumer type to this receive endpoint.</summary>
    /// <param name="consumerType">The concrete, non-abstract, non-open-generic consumer type implementing <see cref="IConsumer{TMessage}"/>.</param>
    /// <returns>The updated configurator.</returns>
    IReceiveEndpointConfigurator ConfigureConsumer(Type consumerType);

    /// <summary>
    /// Binds a batch consumer implementing <see cref="IConsumer{TMessage}"/> for <see cref="Batch{TMessage}"/>
    /// to this receive endpoint with optional batch threshold configuration.
    /// </summary>
    /// <typeparam name="TConsumer">The concrete batch consumer class.</typeparam>
    /// <typeparam name="TMessage">The inner message contract type collected into each <see cref="Batch{TMessage}"/>.</typeparam>
    /// <param name="configure">Optional callback to customize <see cref="BatchOptions"/>.</param>
    /// <returns>The updated configurator.</returns>
    IReceiveEndpointConfigurator ConfigureBatchConsumer<TConsumer, TMessage>(Action<BatchOptions>? configure = null)
        where TConsumer : class, IConsumer<Batch<TMessage>>
        where TMessage : class;

    /// <summary>Configures an endpoint-specific Tier 1 immediate in-process retry policy overriding the global default (<c>FR-036</c>).</summary>
    IReceiveEndpointConfigurator UseImmediateRetry(Action<IRetryConfigurator> configure);

    /// <summary>Configures an endpoint-specific Tier 2 durable delayed redelivery policy overriding the global default (<c>FR-037</c>).</summary>
    IReceiveEndpointConfigurator UseDelayedRedelivery(Action<IDelayedRedeliveryConfigurator> configure);

    /// <summary>Configures an endpoint-specific kill switch policy overriding the global default (call <see cref="IKillSwitchConfigurator.None"/> to opt out).</summary>
    /// <param name="configure">Configuration callback for <see cref="IKillSwitchConfigurator"/>.</param>
    /// <returns>The updated configurator.</returns>
    IReceiveEndpointConfigurator UseKillSwitch(Action<IKillSwitchConfigurator> configure);

    /// <summary>Configures an endpoint-specific circuit breaker policy overriding the global default (call <see cref="ICircuitBreakerConfigurator.None"/> to opt out).</summary>
    /// <param name="configure">Configuration callback for <see cref="ICircuitBreakerConfigurator"/>.</param>
    /// <returns>The updated configurator.</returns>
    IReceiveEndpointConfigurator UseCircuitBreaker(Action<ICircuitBreakerConfigurator> configure);

    /// <summary>Configures an endpoint-specific sliding-window rate limit overriding the global default.</summary>
    /// <param name="rateLimit">The maximum number of permits allowed per <paramref name="interval"/> (must be &gt;= 1).</param>
    /// <param name="interval">The sliding window duration (must be greater than zero).</param>
    /// <returns>The updated configurator.</returns>
    IReceiveEndpointConfigurator UseRateLimit(int rateLimit, TimeSpan interval);

    /// <summary>Configures an endpoint-specific rate-limiting policy overriding the global default (call <see cref="IRateLimitConfigurator.None"/> to opt out).</summary>
    /// <param name="configure">Configuration callback for <see cref="IRateLimitConfigurator"/>.</param>
    /// <returns>The updated configurator.</returns>
    IReceiveEndpointConfigurator UseRateLimit(Action<IRateLimitConfigurator> configure);

    /// <summary>Adds an endpoint-scoped consume filter executed after global consume filters.</summary>
    IReceiveEndpointConfigurator AddConsumeFilter<TFilter>() where TFilter : class, IConsumeFilter;
}
