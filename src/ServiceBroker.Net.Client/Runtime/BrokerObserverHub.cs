using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client.Resilience;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Singleton lifecycle observer dispatcher combining lazily resolved DI-registered observers with
/// dynamically connected <see cref="BrokerObserverRegistry"/> observers using lock-free immutable
/// snapshot reads and per-observer exception isolation.
/// </summary>
internal sealed partial class BrokerObserverHub
{
    private readonly ILogger<BrokerObserverHub> _logger;
    private readonly ObserverSlot<IBusObserver> _busObservers;
    private readonly ObserverSlot<IReceiveObserver> _receiveObservers;
    private readonly ObserverSlot<IConsumeObserver> _consumeObservers;
    private readonly ObserverSlot<ISendObserver> _sendObservers;
    private readonly ObserverSlot<IPublishObserver> _publishObservers;

    public BrokerObserverHub(
        IServiceProvider serviceProvider,
        BrokerObserverRegistry registry,
        ILogger<BrokerObserverHub> logger)
    {
        ArgumentNullException.ThrowIfNull(serviceProvider);
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(logger);

        _logger = logger;
        _busObservers = new ObserverSlot<IBusObserver>(serviceProvider, registry.GetDynamicBusObservers);
        _receiveObservers = new ObserverSlot<IReceiveObserver>(serviceProvider, registry.GetDynamicReceiveObservers);
        _consumeObservers = new ObserverSlot<IConsumeObserver>(serviceProvider, registry.GetDynamicConsumeObservers);
        _sendObservers = new ObserverSlot<ISendObserver>(serviceProvider, registry.GetDynamicSendObservers);
        _publishObservers = new ObserverSlot<IPublishObserver>(serviceProvider, registry.GetDynamicPublishObservers);
    }

    public bool HasReceiveObservers => _receiveObservers.GetObservers().Length > 0;

    public bool HasConsumeObservers => _consumeObservers.GetObservers().Length > 0;

    public bool HasSendObservers => _sendObservers.GetObservers().Length > 0;

    public bool HasPublishObservers => _publishObservers.GetObservers().Length > 0;

    public Task PreStartAsync(IBus bus, CancellationToken cancellationToken) =>
        InvokeAsync(
            _busObservers,
            (Bus: bus, CancellationToken: cancellationToken),
            static (observer, state) => observer.PreStartAsync(state.Bus, state.CancellationToken),
            ServiceBrokerDiagnostics.ObserverKinds.Bus,
            nameof(IBusObserver.PreStartAsync));

    public Task PostStartAsync(IBus bus, CancellationToken cancellationToken) =>
        InvokeAsync(
            _busObservers,
            (Bus: bus, CancellationToken: cancellationToken),
            static (observer, state) => observer.PostStartAsync(state.Bus, state.CancellationToken),
            ServiceBrokerDiagnostics.ObserverKinds.Bus,
            nameof(IBusObserver.PostStartAsync));

    public Task StartFaultedAsync(IBus bus, Exception exception, CancellationToken cancellationToken) =>
        InvokeAsync(
            _busObservers,
            (Bus: bus, Exception: exception, CancellationToken: cancellationToken),
            static (observer, state) => observer.StartFaultedAsync(state.Bus, state.Exception, state.CancellationToken),
            ServiceBrokerDiagnostics.ObserverKinds.Bus,
            nameof(IBusObserver.StartFaultedAsync));

    public Task PreStopAsync(IBus bus, CancellationToken cancellationToken) =>
        InvokeAsync(
            _busObservers,
            (Bus: bus, CancellationToken: cancellationToken),
            static (observer, state) => observer.PreStopAsync(state.Bus, state.CancellationToken),
            ServiceBrokerDiagnostics.ObserverKinds.Bus,
            nameof(IBusObserver.PreStopAsync));

    public Task PostStopAsync(IBus bus, CancellationToken cancellationToken) =>
        InvokeAsync(
            _busObservers,
            (Bus: bus, CancellationToken: cancellationToken),
            static (observer, state) => observer.PostStopAsync(state.Bus, state.CancellationToken),
            ServiceBrokerDiagnostics.ObserverKinds.Bus,
            nameof(IBusObserver.PostStopAsync));

    public Task StopFaultedAsync(IBus bus, Exception exception, CancellationToken cancellationToken) =>
        InvokeAsync(
            _busObservers,
            (Bus: bus, Exception: exception, CancellationToken: cancellationToken),
            static (observer, state) => observer.StopFaultedAsync(state.Bus, state.Exception, state.CancellationToken),
            ServiceBrokerDiagnostics.ObserverKinds.Bus,
            nameof(IBusObserver.StopFaultedAsync));

    public Task PreReceiveAsync(ReceiveContext context, CancellationToken cancellationToken) =>
        InvokeAsync(
            _receiveObservers,
            (Context: context, CancellationToken: cancellationToken),
            static (observer, state) => observer.PreReceiveAsync(state.Context, state.CancellationToken),
            ServiceBrokerDiagnostics.ObserverKinds.Receive,
            nameof(IReceiveObserver.PreReceiveAsync));

    public Task PostReceiveAsync(ReceiveContext context, CancellationToken cancellationToken) =>
        InvokeAsync(
            _receiveObservers,
            (Context: context, CancellationToken: cancellationToken),
            static (observer, state) => observer.PostReceiveAsync(state.Context, state.CancellationToken),
            ServiceBrokerDiagnostics.ObserverKinds.Receive,
            nameof(IReceiveObserver.PostReceiveAsync));

    public Task ReceiveFaultAsync(ReceiveContext context, Exception exception, CancellationToken cancellationToken) =>
        InvokeAsync(
            _receiveObservers,
            (Context: context, Exception: exception, CancellationToken: cancellationToken),
            static (observer, state) => observer.ReceiveFaultAsync(state.Context, state.Exception, state.CancellationToken),
            ServiceBrokerDiagnostics.ObserverKinds.Receive,
            nameof(IReceiveObserver.ReceiveFaultAsync));

    public Task PreConsumeAsync<TMessage>(ConsumeContext<TMessage> context, CancellationToken cancellationToken)
        where TMessage : class =>
        InvokeAsync(
            _consumeObservers,
            (Context: context, CancellationToken: cancellationToken),
            static (observer, state) => observer.PreConsumeAsync(state.Context, state.CancellationToken),
            ServiceBrokerDiagnostics.ObserverKinds.Consume,
            nameof(IConsumeObserver.PreConsumeAsync));

    public Task PostConsumeAsync<TMessage>(ConsumeContext<TMessage> context, CancellationToken cancellationToken)
        where TMessage : class =>
        InvokeAsync(
            _consumeObservers,
            (Context: context, CancellationToken: cancellationToken),
            static (observer, state) => observer.PostConsumeAsync(state.Context, state.CancellationToken),
            ServiceBrokerDiagnostics.ObserverKinds.Consume,
            nameof(IConsumeObserver.PostConsumeAsync));

    public Task ConsumeFaultAsync<TMessage>(ConsumeContext<TMessage> context, Exception exception, CancellationToken cancellationToken)
        where TMessage : class =>
        InvokeAsync(
            _consumeObservers,
            (Context: context, Exception: exception, CancellationToken: cancellationToken),
            static (observer, state) => observer.ConsumeFaultAsync(state.Context, state.Exception, state.CancellationToken),
            ServiceBrokerDiagnostics.ObserverKinds.Consume,
            nameof(IConsumeObserver.ConsumeFaultAsync));

    public Task PreSendAsync<TMessage>(SendContext<TMessage> context, CancellationToken cancellationToken)
        where TMessage : class =>
        InvokeAsync(
            _sendObservers,
            (Context: context, CancellationToken: cancellationToken),
            static (observer, state) => observer.PreSendAsync(state.Context, state.CancellationToken),
            ServiceBrokerDiagnostics.ObserverKinds.Send,
            nameof(ISendObserver.PreSendAsync));

    public Task PostSendAsync<TMessage>(SendContext<TMessage> context, CancellationToken cancellationToken)
        where TMessage : class =>
        InvokeAsync(
            _sendObservers,
            (Context: context, CancellationToken: cancellationToken),
            static (observer, state) => observer.PostSendAsync(state.Context, state.CancellationToken),
            ServiceBrokerDiagnostics.ObserverKinds.Send,
            nameof(ISendObserver.PostSendAsync));

    public Task SendFaultAsync<TMessage>(SendContext<TMessage> context, Exception exception, CancellationToken cancellationToken)
        where TMessage : class =>
        InvokeAsync(
            _sendObservers,
            (Context: context, Exception: exception, CancellationToken: cancellationToken),
            static (observer, state) => observer.SendFaultAsync(state.Context, state.Exception, state.CancellationToken),
            ServiceBrokerDiagnostics.ObserverKinds.Send,
            nameof(ISendObserver.SendFaultAsync));

    public Task PrePublishAsync<TMessage>(PublishContext<TMessage> context, CancellationToken cancellationToken)
        where TMessage : class =>
        InvokeAsync(
            _publishObservers,
            (Context: context, CancellationToken: cancellationToken),
            static (observer, state) => observer.PrePublishAsync(state.Context, state.CancellationToken),
            ServiceBrokerDiagnostics.ObserverKinds.Publish,
            nameof(IPublishObserver.PrePublishAsync));

    public Task PostPublishAsync<TMessage>(PublishContext<TMessage> context, CancellationToken cancellationToken)
        where TMessage : class =>
        InvokeAsync(
            _publishObservers,
            (Context: context, CancellationToken: cancellationToken),
            static (observer, state) => observer.PostPublishAsync(state.Context, state.CancellationToken),
            ServiceBrokerDiagnostics.ObserverKinds.Publish,
            nameof(IPublishObserver.PostPublishAsync));

    public Task PublishFaultAsync<TMessage>(PublishContext<TMessage> context, Exception exception, CancellationToken cancellationToken)
        where TMessage : class =>
        InvokeAsync(
            _publishObservers,
            (Context: context, Exception: exception, CancellationToken: cancellationToken),
            static (observer, state) => observer.PublishFaultAsync(state.Context, state.Exception, state.CancellationToken),
            ServiceBrokerDiagnostics.ObserverKinds.Publish,
            nameof(IPublishObserver.PublishFaultAsync));

    private Task InvokeAsync<TObserver, TState>(
        ObserverSlot<TObserver> slot,
        TState state,
        Func<TObserver, TState, Task> invoke,
        string observerKind,
        string callbackName)
        where TObserver : class
    {
        TObserver[] observers = slot.GetObservers();
        if (observers.Length == 0)
        {
            return Task.CompletedTask;
        }

        for (int i = 0; i < observers.Length; i++)
        {
            Task task;
            try
            {
                task = invoke(observers[i], state);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                HandleObserverException(observerKind, callbackName, ex);
                continue;
            }

            if (!task.IsCompletedSuccessfully)
            {
                return InvokeRemainingAsync(observers, i, task, state, invoke, observerKind, callbackName);
            }
        }

        return Task.CompletedTask;
    }

    private async Task InvokeRemainingAsync<TObserver, TState>(
        TObserver[] observers,
        int startIndex,
        Task firstPendingTask,
        TState state,
        Func<TObserver, TState, Task> invoke,
        string observerKind,
        string callbackName)
        where TObserver : class
    {
        try
        {
            await firstPendingTask.ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            HandleObserverException(observerKind, callbackName, ex);
        }

        for (int i = startIndex + 1; i < observers.Length; i++)
        {
            try
            {
                await invoke(observers[i], state).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                HandleObserverException(observerKind, callbackName, ex);
            }
        }
    }

    private void HandleObserverException(string observerKind, string callbackName, Exception ex)
    {
        string scrubbedMessage = SensitiveDataRedactor.ScrubSecrets(ex.Message);
        LogObserverCallbackFaulted(_logger, observerKind, callbackName, ex.GetType().Name, scrubbedMessage);
        ServiceBrokerMetrics.RecordObserverError(observerKind);
    }

    [LoggerMessage(
        EventId = ClientLogEventIds.ObserverCallbackFaulted,
        EventName = "ObserverCallbackFaulted",
        Level = LogLevel.Warning,
        Message = "Lifecycle observer '{ObserverKind}' callback '{CallbackName}' faulted with {ExceptionType}: {ExceptionMessage}.")]
    private static partial void LogObserverCallbackFaulted(
        ILogger logger,
        string observerKind,
        string callbackName,
        string exceptionType,
        string exceptionMessage);

    private sealed class ObserverSlot<TObserver>(
        IServiceProvider serviceProvider,
        Func<(TObserver[] Observers, long Version)> getDynamic)
        where TObserver : class
    {
        private readonly Lock _gate = new();
        private TObserver[]? _diObservers;
        private Snapshot? _snapshot;

        public TObserver[] GetObservers()
        {
            (TObserver[] _, long version) = getDynamic();
            Snapshot? current = Volatile.Read(ref _snapshot);
            if (current is not null && current.Version == version)
            {
                return current.Observers;
            }

            lock (_gate)
            {
                // Resolve DI observers lazily once outside constructors to prevent circular DI when observers inject IBus.
                _diObservers ??= [.. serviceProvider.GetServices<TObserver>()];

                (TObserver[] dynamicObservers, version) = getDynamic();
                current = _snapshot;
                if (current is not null && current.Version == version)
                {
                    return current.Observers;
                }

                TObserver[] combined = BuildCombined(_diObservers, dynamicObservers);
                Volatile.Write(ref _snapshot, new Snapshot(version, combined));
                return combined;
            }
        }

        private static TObserver[] BuildCombined(TObserver[] diObservers, TObserver[] dynamicObservers)
        {
            if (diObservers.Length == 0 && dynamicObservers.Length == 0)
            {
                return [];
            }

            if (dynamicObservers.Length == 0)
            {
                return diObservers;
            }

            if (diObservers.Length == 0)
            {
                return dynamicObservers;
            }

            return [.. diObservers, .. dynamicObservers];
        }

        private sealed record Snapshot(long Version, TObserver[] Observers);
    }
}
