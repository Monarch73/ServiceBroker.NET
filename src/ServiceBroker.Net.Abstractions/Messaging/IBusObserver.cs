namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Observes bus startup and shutdown lifecycle transitions.
/// </summary>
public interface IBusObserver
{
    /// <summary>
    /// Invoked before the bus starts receive endpoints and transport connections.
    /// </summary>
    /// <param name="bus">The bus instance starting up.</param>
    /// <param name="cancellationToken">Cancellation token for the startup operation.</param>
    /// <returns>A task representing the asynchronous observer callback.</returns>
    Task PreStartAsync(IBus bus, CancellationToken cancellationToken = default) => Task.CompletedTask;

    /// <summary>
    /// Invoked after the bus has started successfully.
    /// </summary>
    /// <param name="bus">The started bus instance.</param>
    /// <param name="cancellationToken">Cancellation token for the startup operation.</param>
    /// <returns>A task representing the asynchronous observer callback.</returns>
    Task PostStartAsync(IBus bus, CancellationToken cancellationToken = default) => Task.CompletedTask;

    /// <summary>
    /// Invoked when bus startup fails with an exception.
    /// </summary>
    /// <param name="bus">The bus instance that failed to start.</param>
    /// <param name="exception">The exception thrown during startup.</param>
    /// <param name="cancellationToken">Cancellation token for the startup operation.</param>
    /// <returns>A task representing the asynchronous observer callback.</returns>
    Task StartFaultedAsync(IBus bus, Exception exception, CancellationToken cancellationToken = default) => Task.CompletedTask;

    /// <summary>
    /// Invoked before the bus begins shutting down receive endpoints.
    /// </summary>
    /// <param name="bus">The bus instance stopping.</param>
    /// <param name="cancellationToken">Cancellation token for the shutdown operation.</param>
    /// <returns>A task representing the asynchronous observer callback.</returns>
    Task PreStopAsync(IBus bus, CancellationToken cancellationToken = default) => Task.CompletedTask;

    /// <summary>
    /// Invoked after the bus has stopped cleanly.
    /// </summary>
    /// <param name="bus">The stopped bus instance.</param>
    /// <param name="cancellationToken">Cancellation token for the shutdown operation.</param>
    /// <returns>A task representing the asynchronous observer callback.</returns>
    Task PostStopAsync(IBus bus, CancellationToken cancellationToken = default) => Task.CompletedTask;

    /// <summary>
    /// Invoked when bus shutdown fails with an exception.
    /// </summary>
    /// <param name="bus">The bus instance that failed to stop cleanly.</param>
    /// <param name="exception">The exception thrown during shutdown.</param>
    /// <param name="cancellationToken">Cancellation token for the shutdown operation.</param>
    /// <returns>A task representing the asynchronous observer callback.</returns>
    Task StopFaultedAsync(IBus bus, Exception exception, CancellationToken cancellationToken = default) => Task.CompletedTask;
}
