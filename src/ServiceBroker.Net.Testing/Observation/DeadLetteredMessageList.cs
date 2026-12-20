namespace ServiceBroker.Net.Testing.Observation;

internal sealed class DeadLetteredMessageList(TestHarnessOptions options)
    : MessageProbeListBase<DeadLetteredMessageRecord>(options), IDeadLetteredMessageList
{
    protected override object? ExtractMessage(DeadLetteredMessageRecord item) => null;
}
