namespace ServiceBroker.Net.Testing.Observation;

internal sealed class FilteredFaultedMessageList(
    FaultedMessageList source,
    Func<FaultedMessageRecord, bool> scopePredicate)
    : FilteredMessageProbeListBase<FaultedMessageRecord>(source, scopePredicate), IFaultedMessageList
{
    protected override object? ExtractMessage(FaultedMessageRecord item) => item.Message;
}
