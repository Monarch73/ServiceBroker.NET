using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Sagas.Configuration;

internal sealed class MissingInstanceConfigurator<TState, TMessage>
    : IMissingInstanceConfigurator<TState, TMessage>
    where TState : class, ISagaState
    where TMessage : class
{
    public MissingInstancePolicy Policy { get; private set; } = MissingInstancePolicy.Fault;

    public Func<ConsumeContext<TMessage>, Task>? Handler { get; private set; }

    public void Discard()
    {
        Policy = MissingInstancePolicy.Discard;
        Handler = null;
    }

    public void Fault()
    {
        Policy = MissingInstancePolicy.Fault;
        Handler = null;
    }

    public void Execute(Action<ConsumeContext<TMessage>> handler)
    {
        ArgumentNullException.ThrowIfNull(handler);
        Policy = MissingInstancePolicy.Execute;
        Handler = ctx =>
        {
            handler(ctx);
            return Task.CompletedTask;
        };
    }

    public void ExecuteAsync(Func<ConsumeContext<TMessage>, Task> handler)
    {
        ArgumentNullException.ThrowIfNull(handler);
        Policy = MissingInstancePolicy.Execute;
        Handler = handler;
    }
}
