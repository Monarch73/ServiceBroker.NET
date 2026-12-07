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

    /// <summary>Binds a registered (or newly registered) consumer class to this receive endpoint.</summary>
    IReceiveEndpointConfigurator ConfigureConsumer<TConsumer>() where TConsumer : class;

    /// <summary>Configures an endpoint-specific Tier 1 immediate in-process retry policy overriding the global default (<c>FR-036</c>).</summary>
    IReceiveEndpointConfigurator UseImmediateRetry(Action<IRetryConfigurator> configure);

    /// <summary>Configures an endpoint-specific Tier 2 durable delayed redelivery policy overriding the global default (<c>FR-037</c>).</summary>
    IReceiveEndpointConfigurator UseDelayedRedelivery(Action<IDelayedRedeliveryConfigurator> configure);

    /// <summary>Adds an endpoint-scoped consume filter executed after global consume filters.</summary>
    IReceiveEndpointConfigurator AddConsumeFilter<TFilter>() where TFilter : class, IConsumeFilter;
}
