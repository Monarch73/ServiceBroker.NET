using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Sagas.Activities;

internal static class SagaCorrelationHeaderHelper
{
    internal static void ApplySagaCorrelation<TState>(
        BehaviorContext<TState> context,
        SendContext outgoingContext,
        bool overwriteCorrelationId = false)
        where TState : class, ISagaState
    {
        if (overwriteCorrelationId)
        {
            outgoingContext.CorrelationId = context.Saga.CorrelationId;
        }
        else
        {
            outgoingContext.CorrelationId ??= context.Saga.CorrelationId;
        }

        if (outgoingContext.CausationId is null && context.ConsumeContext.MessageId != Guid.Empty)
        {
            outgoingContext.CausationId = context.ConsumeContext.MessageId;
        }
    }
}
