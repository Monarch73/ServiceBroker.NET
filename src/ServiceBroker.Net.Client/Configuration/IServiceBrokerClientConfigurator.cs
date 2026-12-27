using System.Reflection;
using System.Text.Json;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Security;

namespace ServiceBroker.Net.Client.Configuration;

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

    /// <summary>
    /// Registers a DI-managed <see cref="IClientCredentialsProvider"/> implementation as a singleton
    /// to attach per-call authentication metadata to outgoing gRPC calls.
    /// </summary>
    /// <typeparam name="TProvider">The credentials provider implementation type.</typeparam>
    /// <returns>The updated configurator.</returns>
    IServiceBrokerClientConfigurator UseCredentialsProvider<TProvider>()
        where TProvider : class, IClientCredentialsProvider;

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

    /// <summary>
    /// Registers a singleton <see cref="IBusObserver"/> deduplicated via <c>TryAddEnumerable</c>.
    /// </summary>
    /// <typeparam name="TObserver">The bus observer implementation type.</typeparam>
    /// <returns>The updated configurator.</returns>
    IServiceBrokerClientConfigurator AddBusObserver<TObserver>() where TObserver : class, IBusObserver;

    /// <summary>
    /// Registers a singleton <see cref="IReceiveObserver"/> deduplicated via <c>TryAddEnumerable</c>.
    /// </summary>
    /// <typeparam name="TObserver">The receive observer implementation type.</typeparam>
    /// <returns>The updated configurator.</returns>
    IServiceBrokerClientConfigurator AddReceiveObserver<TObserver>() where TObserver : class, IReceiveObserver;

    /// <summary>
    /// Registers a singleton <see cref="IConsumeObserver"/> deduplicated via <c>TryAddEnumerable</c>.
    /// </summary>
    /// <typeparam name="TObserver">The consume observer implementation type.</typeparam>
    /// <returns>The updated configurator.</returns>
    IServiceBrokerClientConfigurator AddConsumeObserver<TObserver>() where TObserver : class, IConsumeObserver;

    /// <summary>
    /// Registers a singleton <see cref="ISendObserver"/> deduplicated via <c>TryAddEnumerable</c>.
    /// </summary>
    /// <typeparam name="TObserver">The send observer implementation type.</typeparam>
    /// <returns>The updated configurator.</returns>
    IServiceBrokerClientConfigurator AddSendObserver<TObserver>() where TObserver : class, ISendObserver;

    /// <summary>
    /// Registers a singleton <see cref="IPublishObserver"/> deduplicated via <c>TryAddEnumerable</c>.
    /// </summary>
    /// <typeparam name="TObserver">The publish observer implementation type.</typeparam>
    /// <returns>The updated configurator.</returns>
    IServiceBrokerClientConfigurator AddPublishObserver<TObserver>() where TObserver : class, IPublishObserver;

    /// <summary>Explicitly registers a consumer class implementing one or more <see cref="IConsumer{TMessage}"/> interfaces (<c>FR-017</c>).</summary>
    IServiceBrokerClientConfigurator AddConsumer<TConsumer>() where TConsumer : class;

    /// <summary>
    /// Explicitly registers a consumer class together with its convention-based <see cref="ConsumerDefinition{TConsumer}"/>,
    /// overriding any scanned definition for <typeparamref name="TConsumer"/>.
    /// </summary>
    /// <typeparam name="TConsumer">The consumer class implementing one or more <see cref="IConsumer{TMessage}"/> interfaces.</typeparam>
    /// <typeparam name="TDefinition">The concrete consumer definition type with a public parameterless constructor.</typeparam>
    /// <returns>The updated configurator.</returns>
    IServiceBrokerClientConfigurator AddConsumer<TConsumer, TDefinition>()
        where TConsumer : class
        where TDefinition : class, IConsumerDefinition;

    /// <summary>Scans the specified assemblies and registers all concrete non-abstract <see cref="IConsumer{TMessage}"/> and <see cref="IConsumerDefinition"/> types (<c>FR-017</c>).</summary>
    IServiceBrokerClientConfigurator AddConsumers(params ReadOnlySpan<Assembly> assemblies);

    /// <summary>Explicitly configures a named receive endpoint and its bound consumers (<c>FR-017</c>).</summary>
    IServiceBrokerClientConfigurator ReceiveEndpoint(string endpointName, Action<IReceiveEndpointConfigurator> configure);

    /// <summary>
    /// Configures a temporary, per-instance fan-out receive endpoint whose deterministic slug is derived
    /// from <paramref name="namePrefix"/> and <see cref="ServiceBrokerClientOptions.ClientInstanceId"/>.
    /// </summary>
    /// <param name="namePrefix">Logical prefix sanitized into the generated <c>tmp-{prefix}-{hash12}</c> slug.</param>
    /// <param name="configure">Configuration callback for <see cref="ITemporaryEndpointConfigurator"/>.</param>
    /// <returns>The updated configurator.</returns>
    IServiceBrokerClientConfigurator TemporaryEndpoint(string namePrefix, Action<ITemporaryEndpointConfigurator> configure);

    /// <summary>
    /// Configures a temporary, per-instance fan-out receive endpoint using
    /// <see cref="ServiceBrokerClientOptions.ApplicationName"/> as the logical slug prefix.
    /// </summary>
    /// <param name="configure">Configuration callback for <see cref="ITemporaryEndpointConfigurator"/>.</param>
    /// <returns>The updated configurator.</returns>
    IServiceBrokerClientConfigurator TemporaryEndpoint(Action<ITemporaryEndpointConfigurator> configure);

    /// <summary>Automatically binds any registered consumers not yet assigned to an explicit endpoint using <see cref="IEndpointNameFormatter"/> (<c>FR-017</c>).</summary>
    IServiceBrokerClientConfigurator ConfigureEndpoints();

    /// <summary>Configures the default Tier 1 immediate in-process retry policy applied to all receive endpoints (<c>FR-036</c>).</summary>
    IServiceBrokerClientConfigurator UseImmediateRetry(Action<IRetryConfigurator> configure);

    /// <summary>Configures the default Tier 2 durable delayed redelivery policy applied to all receive endpoints (<c>FR-037</c>).</summary>
    IServiceBrokerClientConfigurator UseDelayedRedelivery(Action<IDelayedRedeliveryConfigurator> configure);

    /// <summary>Configures the default kill switch policy applied to all receive endpoints (each endpoint maintains independent state).</summary>
    /// <param name="configure">Configuration callback for <see cref="IKillSwitchConfigurator"/>.</param>
    /// <returns>The updated configurator.</returns>
    IServiceBrokerClientConfigurator UseKillSwitch(Action<IKillSwitchConfigurator> configure);

    /// <summary>Configures the default circuit breaker policy applied to all receive endpoints (each endpoint maintains independent state).</summary>
    /// <param name="configure">Configuration callback for <see cref="ICircuitBreakerConfigurator"/>.</param>
    /// <returns>The updated configurator.</returns>
    IServiceBrokerClientConfigurator UseCircuitBreaker(Action<ICircuitBreakerConfigurator> configure);

    /// <summary>Configures a default sliding-window rate limit applied to all receive endpoints (each endpoint maintains independent state).</summary>
    /// <param name="rateLimit">The maximum number of permits allowed per <paramref name="interval"/> (must be &gt;= 1).</param>
    /// <param name="interval">The sliding window duration (must be greater than zero).</param>
    /// <returns>The updated configurator.</returns>
    IServiceBrokerClientConfigurator UseRateLimit(int rateLimit, TimeSpan interval);

    /// <summary>Configures the default rate-limiting policy applied to all receive endpoints (each endpoint maintains independent state).</summary>
    /// <param name="configure">Configuration callback for <see cref="IRateLimitConfigurator"/>.</param>
    /// <returns>The updated configurator.</returns>
    IServiceBrokerClientConfigurator UseRateLimit(Action<IRateLimitConfigurator> configure);

    /// <summary>Registers default destination endpoint routing and timeout for strongly typed <see cref="IRequestClient{TRequest}"/> resolution (<c>SPEC-06</c> §3.2).</summary>
    /// <typeparam name="TRequest">The request message contract type.</typeparam>
    /// <param name="destinationEndpoint">Optional explicit destination receive endpoint name.</param>
    /// <param name="timeout">Optional default request timeout.</param>
    /// <returns>The updated configurator.</returns>
    IServiceBrokerClientConfigurator AddRequestClient<TRequest>(
        string? destinationEndpoint = null,
        TimeSpan? timeout = null) where TRequest : class;

    /// <summary>
    /// Declares a recurring point-to-point send CRON schedule that is idempotently upserted when the client host starts
    /// (including producer-only hosts with zero receive endpoints).
    /// </summary>
    /// <typeparam name="TMessage">The command message contract type.</typeparam>
    /// <param name="scheduleKey">Unique, URL-safe logical identifier of the recurring schedule.</param>
    /// <param name="endpointName">Target receive endpoint name.</param>
    /// <param name="cronExpression">A 5-field, 6-field (leading seconds), or standard <c>@</c> macro CRON expression.</param>
    /// <param name="message">The command message payload template cloned on each firing.</param>
    /// <param name="configure">Optional callback to customize timezone, misfire policy, TTL, partition key, or headers.</param>
    /// <returns>The updated configurator.</returns>
    IServiceBrokerClientConfigurator AddRecurringSend<TMessage>(
        string scheduleKey,
        string endpointName,
        string cronExpression,
        TMessage message,
        Action<RecurringScheduleOptions>? configure = null) where TMessage : class;

    /// <summary>
    /// Declares a recurring multicast publish CRON schedule that is idempotently upserted when the client host starts
    /// (including producer-only hosts with zero receive endpoints).
    /// </summary>
    /// <typeparam name="TMessage">The event message contract type.</typeparam>
    /// <param name="scheduleKey">Unique, URL-safe logical identifier of the recurring schedule.</param>
    /// <param name="cronExpression">A 5-field, 6-field (leading seconds), or standard <c>@</c> macro CRON expression.</param>
    /// <param name="message">The event message payload template cloned on each firing.</param>
    /// <param name="configure">Optional callback to customize timezone, misfire policy, TTL, partition key, or headers.</param>
    /// <returns>The updated configurator.</returns>
    IServiceBrokerClientConfigurator AddRecurringPublish<TMessage>(
        string scheduleKey,
        string cronExpression,
        TMessage message,
        Action<RecurringScheduleOptions>? configure = null) where TMessage : class;
}
