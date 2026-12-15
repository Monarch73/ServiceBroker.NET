namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Distinguishes point-to-point send from topic publish operations in <see cref="OutgoingMessagePipeline"/>.
/// </summary>
internal enum OutgoingDispatchKind
{
    Send,
    Publish,
}
