namespace ServiceBroker.Net.Testing.Observation;

internal sealed class ConsumedMessageList(TestHarnessOptions options)
    : MessageProbeListBase<ConsumedMessageRecord>(options), IConsumedMessageList
{
    protected override object? ExtractMessage(ConsumedMessageRecord item) => item.Message;
}
