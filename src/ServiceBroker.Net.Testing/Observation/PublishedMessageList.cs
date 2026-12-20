namespace ServiceBroker.Net.Testing.Observation;

internal sealed class PublishedMessageList(TestHarnessOptions options)
    : MessageProbeListBase<PublishedMessageRecord>(options), IPublishedMessageList
{
    protected override object? ExtractMessage(PublishedMessageRecord item) => item.Message;
}
