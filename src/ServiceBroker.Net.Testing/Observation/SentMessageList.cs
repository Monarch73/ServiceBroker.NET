namespace ServiceBroker.Net.Testing.Observation;

internal sealed class SentMessageList(TestHarnessOptions options)
    : MessageProbeListBase<SentMessageRecord>(options), ISentMessageList
{
    protected override object? ExtractMessage(SentMessageRecord item) => item.Message;
}
