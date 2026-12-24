namespace ServiceBroker.Net.Testing.Observation;

internal sealed class ScheduledMessageList(TestHarnessOptions options)
    : MessageProbeListBase<ScheduledMessageRecord>(options), IScheduledMessageList
{
    protected override object? ExtractMessage(ScheduledMessageRecord item) => item.Message;
}
