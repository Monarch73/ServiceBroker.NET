namespace ServiceBroker.Net.Testing.Observation;

internal sealed class FilteredConsumedMessageList(
    ConsumedMessageList source,
    Func<ConsumedMessageRecord, bool> scopePredicate)
    : FilteredMessageProbeListBase<ConsumedMessageRecord>(source, scopePredicate), IConsumedMessageList
{
    protected override object? ExtractMessage(ConsumedMessageRecord item) => item.Message;
}
