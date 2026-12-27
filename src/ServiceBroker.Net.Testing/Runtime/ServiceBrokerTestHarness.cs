using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Sagas;
using ServiceBroker.Net.Testing.Observation;
using ServiceBroker.Net.Testing.Transport;

namespace ServiceBroker.Net.Testing.Runtime;

internal sealed class ServiceBrokerTestHarness : ITestHarness
{
    private readonly InMemoryBrokerState _state;
    private readonly InMemoryBrokerObserver _observer;
    private readonly SentMessageList _sent;
    private readonly PublishedMessageList _published;
    private readonly ScheduledMessageList _scheduled;
    private readonly ConsumedMessageList _consumed;
    private readonly FaultedMessageList _faulted;
    private readonly DeadLetteredMessageList _deadLettered;
    private readonly SagaHarnessRegistry _sagaRegistry;
    private readonly IServiceProvider _serviceProvider;
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly TestHarnessOptions _options;
    private readonly IReadOnlyList<IServiceBrokerHostedService> _serviceBrokerHostedServices;
    private readonly IEndpointStreamStateProvider? _streamStateProvider;
    private readonly SemaphoreSlim _lifecycleLock = new(1, 1);

    private bool _started;
    private bool _stopped;
    private int _disposed;

    public ServiceBrokerTestHarness(
        IBus bus,
        IRecurringMessageScheduler recurringScheduler,
        InMemoryBrokerState state,
        InMemoryBrokerObserver observer,
        SentMessageList sent,
        PublishedMessageList published,
        ScheduledMessageList scheduled,
        ConsumedMessageList consumed,
        FaultedMessageList faulted,
        DeadLetteredMessageList deadLettered,
        SagaHarnessRegistry sagaRegistry,
        IServiceProvider serviceProvider,
        IServiceScopeFactory scopeFactory,
        TestHarnessOptions options,
        IEnumerable<IHostedService> hostedServices,
        IEndpointStreamStateProvider? streamStateProvider = null)
    {
        ArgumentNullException.ThrowIfNull(bus);
        ArgumentNullException.ThrowIfNull(recurringScheduler);
        ArgumentNullException.ThrowIfNull(state);
        ArgumentNullException.ThrowIfNull(observer);
        ArgumentNullException.ThrowIfNull(sent);
        ArgumentNullException.ThrowIfNull(published);
        ArgumentNullException.ThrowIfNull(scheduled);
        ArgumentNullException.ThrowIfNull(consumed);
        ArgumentNullException.ThrowIfNull(faulted);
        ArgumentNullException.ThrowIfNull(deadLettered);
        ArgumentNullException.ThrowIfNull(sagaRegistry);
        ArgumentNullException.ThrowIfNull(serviceProvider);
        ArgumentNullException.ThrowIfNull(scopeFactory);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(hostedServices);

        Bus = bus;
        RecurringScheduler = recurringScheduler;
        _state = state;
        _observer = observer;
        _sent = sent;
        _published = published;
        _scheduled = scheduled;
        _consumed = consumed;
        _faulted = faulted;
        _deadLettered = deadLettered;
        _sagaRegistry = sagaRegistry;
        _serviceProvider = serviceProvider;
        _scopeFactory = scopeFactory;
        _options = options;
        _serviceBrokerHostedServices = [.. hostedServices.OfType<IServiceBrokerHostedService>()];
        _streamStateProvider = streamStateProvider;
    }

    public IBus Bus { get; }

    public IRecurringMessageScheduler RecurringScheduler { get; }

    public ISentMessageList Sent => _sent;

    public IPublishedMessageList Published => _published;

    public IScheduledMessageList Scheduled => _scheduled;

    public IConsumedMessageList Consumed => _consumed;

    public IFaultedMessageList Faulted => _faulted;

    public IDeadLetteredMessageList DeadLettered => _deadLettered;

    public TimeProvider TimeProvider => _state.TimeProvider;

    public async Task StartAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

        await _lifecycleLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            if (_started)
            {
                return;
            }

            bool clientAlreadyRunning = IsHostedServiceAlreadyRunning();
            foreach (IServiceBrokerHostedService hostedService in _serviceBrokerHostedServices)
            {
                if (clientAlreadyRunning && hostedService is ServiceBrokerClientHostedService)
                {
                    continue;
                }

                await hostedService.StartAsync(cancellationToken).ConfigureAwait(false);
            }

            _started = true;
            _stopped = false;
        }
        finally
        {
            _lifecycleLock.Release();
        }
    }

    public async Task StopAsync(CancellationToken cancellationToken = default)
    {
        if (Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        try
        {
            await _lifecycleLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (ObjectDisposedException) when (Volatile.Read(ref _disposed) != 0)
        {
            return;
        }

        try
        {
            await StopCoreAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _lifecycleLock.Release();
        }
    }

    public IConsumerTestHarness<TConsumer> GetConsumerHarness<TConsumer>()
        where TConsumer : class =>
        new ConsumerTestHarness<TConsumer>(_consumed, _faulted);

    public ISagaStateMachineTestHarness<TStateMachine, TState> GetSagaStateMachineHarness<TStateMachine, TState>()
        where TStateMachine : ServiceBrokerStateMachine<TState>
        where TState : class, ISagaState
    {
        TStateMachine stateMachine = _serviceProvider.GetRequiredService<TStateMachine>();
        string machineName = stateMachine.CompiledGraph.MachineName;
        (SagaProbeList<TState> created, SagaProbeList<TState> sagas) = _sagaRegistry.GetOrCreateProbes<TState>(machineName);

        return new SagaStateMachineTestHarness<TStateMachine, TState>(
            stateMachine,
            created,
            sagas,
            _scopeFactory,
            _consumed,
            _faulted,
            _options,
            _state.HasActiveDeliveries);
    }

    public IRequestClient<TRequest> CreateRequestClient<TRequest>(
        string? destinationEndpoint = null,
        TimeSpan? timeout = null)
        where TRequest : class =>
        Bus.CreateRequestClient<TRequest>(destinationEndpoint, timeout);

    public Task InjectRawEnvelopeAsync(
        string endpointName,
        ReadOnlyMemory<byte> rawEnvelopeJsonUtf8,
        bool expectsResponse = false,
        CancellationToken cancellationToken = default) =>
        _state.InjectRawEnvelopeAsync(
            endpointName,
            rawEnvelopeJsonUtf8,
            partitionKey: null,
            expectsResponse,
            cancellationToken);

    public Task<bool> SimulateDeliveryAbandonAsync(string deliveryId, CancellationToken cancellationToken = default) =>
        _state.SimulateDeliveryAbandonAsync(deliveryId, exceptionMessage: null, cancellationToken);

    public int GetPendingDeliveryCount(string endpointName) =>
        _state.GetPendingDeliveryCount(endpointName);

    public int GetPendingScheduledMessageCount() =>
        _state.PendingScheduledCount;

    public int GetActiveRecurringScheduleCount() =>
        _state.ActiveRecurringScheduleCount;

    public bool HasRegisteredEndpoint(string endpointName) =>
        _state.HasRegisteredEndpoint(endpointName);

    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        await _lifecycleLock.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        try
        {
            // Keep observation active until all in-flight deliveries finish draining during StopCoreAsync.
            await StopCoreAsync(CancellationToken.None).ConfigureAwait(false);
        }
        finally
        {
            _lifecycleLock.Release();
            _lifecycleLock.Dispose();
        }

        _observer.Detach();
        await _state.DisposeAsync().ConfigureAwait(false);
    }

    private async Task StopCoreAsync(CancellationToken cancellationToken)
    {
        if (_stopped || (!_started && !IsHostedServiceAlreadyRunning()))
        {
            return;
        }

        for (int i = _serviceBrokerHostedServices.Count - 1; i >= 0; i--)
        {
            await _serviceBrokerHostedServices[i].StopAsync(cancellationToken).ConfigureAwait(false);
        }

        _started = false;
        _stopped = true;
    }

    private bool IsHostedServiceAlreadyRunning() =>
        _streamStateProvider is not null && _streamStateProvider.GetEndpointStates().Count > 0;
}
