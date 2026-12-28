namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Internal marker implemented by consume contexts so <see cref="OutgoingMessagePipeline"/> can read the
/// propagated <c>sb-alternate-hops</c> value uniformly (including batch contexts whose top-level <c>Headers</c> is empty).
/// </summary>
internal interface IAlternateHopProvider
{
    string? PropagatedAlternateHops { get; }
}
