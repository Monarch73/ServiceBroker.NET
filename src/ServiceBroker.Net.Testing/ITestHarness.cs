using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Sagas;

namespace ServiceBroker.Net.Testing;

/// <summary>
/// Zero-Docker in-memory test harness running the real <c>ServiceBroker.Net.Client</c> pipeline
/// with awaitable observation probes, virtual <see cref="System.TimeProvider"/> support, and raw/poison simulation hooks.
/// </summary>
public interface ITestHarness : IAsyncDisposable
{
    /// <summary>
    /// Gets the real <see cref="IBus"/> wired to the in-memory broker transport.
    /// </summary>
    IBus Bus { get; }

    /// <summary>
    /// Gets the singleton <see cref="IRecurringMessageScheduler"/> wired to the in-memory recurring CRON scheduler.
    /// </summary>
    IRecurringMessageScheduler RecurringScheduler { get; }

    /// <summary>
    /// Gets the awaitable probe list of sent point-to-point commands and requests.
    /// </summary>
    ISentMessageList Sent { get; }

    /// <summary>
    /// Gets the awaitable probe list of published multicast events.
    /// </summary>
    IPublishedMessageList Published { get; }

    /// <summary>
    /// Gets the awaitable probe list of messages scheduled for future delivery.
    /// </summary>
    IScheduledMessageList Scheduled { get; }

    /// <summary>
    /// Gets the awaitable probe list of successfully consumed deliveries.
    /// </summary>
    IConsumedMessageList Consumed { get; }

    /// <summary>
    /// Gets the awaitable probe list of faulted consumer attempts.
    /// </summary>
    IFaultedMessageList Faulted { get; }

    /// <summary>
    /// Gets the awaitable probe list of dead-lettered deliveries.
    /// </summary>
    IDeadLetteredMessageList DeadLettered { get; }

    /// <summary>
    /// Gets the <see cref="System.TimeProvider"/> used for broker timers, delayed redeliveries, request timeouts, lease expiry, and timestamps.
    /// </summary>
    TimeProvider TimeProvider { get; }

    /// <summary>
    /// Starts the in-memory client hosted service if not already running. Safe to call multiple times or alongside <c>IHost.StartAsync</c>.
    /// </summary>
    /// <param name="cancellationToken">Token used to cancel startup.</param>
    Task StartAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Gracefully stops the in-memory client hosted service if running. Safe to call multiple times.
    /// </summary>
    /// <param name="cancellationToken">Token used to cancel graceful shutdown.</param>
    Task StopAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns a live filtered probe harness scoped to <typeparamref name="TConsumer"/>.
    /// </summary>
    /// <typeparam name="TConsumer">The consumer CLR type to observe.</typeparam>
    /// <returns>An <see cref="IConsumerTestHarness{TConsumer}"/> bound to this harness's probes.</returns>
    IConsumerTestHarness<TConsumer> GetConsumerHarness<TConsumer>()
        where TConsumer : class;

    /// <summary>
    /// Returns a live event-driven saga test harness scoped to <typeparamref name="TStateMachine"/> and <typeparamref name="TState"/>.
    /// </summary>
    /// <typeparam name="TStateMachine">The concrete saga state machine type.</typeparam>
    /// <typeparam name="TState">The saga state CLR type.</typeparam>
    /// <returns>An <see cref="ISagaStateMachineTestHarness{TStateMachine, TState}"/> bound to this harness's probes and query repository.</returns>
    ISagaStateMachineTestHarness<TStateMachine, TState> GetSagaStateMachineHarness<TStateMachine, TState>()
        where TStateMachine : ServiceBrokerStateMachine<TState>
        where TState : class, ISagaState;

    /// <summary>
    /// Creates an <see cref="IRequestClient{TRequest}"/> routed through the in-memory broker.
    /// </summary>
    /// <typeparam name="TRequest">The request message contract type.</typeparam>
    /// <param name="destinationEndpoint">Optional explicit destination endpoint name override.</param>
    /// <param name="timeout">Optional default request timeout override.</param>
    /// <returns>A configured <see cref="IRequestClient{TRequest}"/>.</returns>
    IRequestClient<TRequest> CreateRequestClient<TRequest>(
        string? destinationEndpoint = null,
        TimeSpan? timeout = null)
        where TRequest : class;

    /// <summary>
    /// Injects raw UTF-8 envelope bytes directly into an endpoint's in-memory queue (for corrupt JSON, unknown URN, or custom header testing).
    /// </summary>
    /// <param name="endpointName">The target endpoint name.</param>
    /// <param name="rawEnvelopeJsonUtf8">Raw UTF-8 bytes representing the wire envelope (may be intentionally malformed).</param>
    /// <param name="expectsResponse"><see langword="true"/> if the injected delivery expects a Request/Response reply; otherwise <see langword="false"/>.</param>
    /// <param name="cancellationToken">Token used to cancel injection.</param>
    Task InjectRawEnvelopeAsync(
        string endpointName,
        ReadOnlyMemory<byte> rawEnvelopeJsonUtf8,
        bool expectsResponse = false,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Simulates an ungraceful delivery abandon (broker rollback) on an in-flight delivery, quarantining it as poison once the threshold is reached.
    /// </summary>
    /// <param name="deliveryId">The in-flight broker delivery identifier to abandon.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    /// <returns><see langword="true"/> if the matching in-flight delivery was found and abandoned; otherwise <see langword="false"/>.</returns>
    Task<bool> SimulateDeliveryAbandonAsync(string deliveryId, CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns the number of queued (not yet dispatched) deliveries waiting on <paramref name="endpointName"/>.
    /// </summary>
    /// <param name="endpointName">The endpoint name to inspect.</param>
    /// <returns>The pending delivery count, or <c>0</c> if the endpoint has not been created yet.</returns>
    int GetPendingDeliveryCount(string endpointName);

    /// <summary>
    /// Returns the number of pending scheduled messages waiting for virtual timer expiration.
    /// </summary>
    /// <returns>The pending scheduled message count.</returns>
    int GetPendingScheduledMessageCount();

    /// <summary>
    /// Returns the number of active (unpaused) recurring CRON schedules currently registered on the in-memory broker.
    /// </summary>
    /// <returns>The active recurring schedule count.</returns>
    int GetActiveRecurringScheduleCount();

    /// <summary>
    /// Returns <see langword="true"/> if <paramref name="endpointName"/> is currently registered
    /// and has not been unregistered or expired as an orphaned temporary endpoint.
    /// </summary>
    /// <param name="endpointName">The receive endpoint name to check.</param>
    /// <returns><see langword="true"/> if currently registered; otherwise <see langword="false"/>.</returns>
    bool HasRegisteredEndpoint(string endpointName);
}
