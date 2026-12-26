using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Sagas.Configuration;

/// <summary>
/// Fluent configurator defining the policy executed when an incoming saga event does not match
/// any persisted saga instance and cannot initiate a new instance.
/// </summary>
/// <typeparam name="TState">The saga state type.</typeparam>
/// <typeparam name="TMessage">The incoming message contract type.</typeparam>
public interface IMissingInstanceConfigurator<TState, TMessage>
    where TState : class, ISagaState
    where TMessage : class
{
    /// <summary>
    /// Discards and acknowledges the message without mutating state or raising an exception.
    /// </summary>
    void Discard();

    /// <summary>
    /// Throws <c>SagaNotFoundException</c> so retry or dead-letter handling surfaces the missing instance.
    /// </summary>
    void Fault();

    /// <summary>
    /// Executes a synchronous callback (for example, logging or sending a notification) and acknowledges.
    /// </summary>
    /// <param name="handler">The callback invoked with the unmatched message consume context.</param>
    void Execute(Action<ConsumeContext<TMessage>> handler);

    /// <summary>
    /// Executes an asynchronous callback (for example, sending a not-found response via <c>RespondAsync</c>)
    /// and acknowledges.
    /// </summary>
    /// <param name="handler">The asynchronous callback invoked with the unmatched message consume context.</param>
    void ExecuteAsync(Func<ConsumeContext<TMessage>, Task> handler);
}
