namespace ServiceBroker.Net.Testing.Observation;

internal sealed class FaultedMessageList(TestHarnessOptions options)
    : MessageProbeListBase<FaultedMessageRecord>(options), IFaultedMessageList
{
    protected override object? ExtractMessage(FaultedMessageRecord item) => item.Message;
}
