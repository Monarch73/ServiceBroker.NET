using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Shared helper matching <see cref="MessageEnvelope"/> primary and polymorphic message types against an expected URN.
/// </summary>
internal static class MessageEnvelopeMatcher
{
    public static bool MatchesMessageType(MessageEnvelope envelope, string expectedUrn)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        ArgumentException.ThrowIfNullOrWhiteSpace(expectedUrn);

        return string.Equals(envelope.MessageType, expectedUrn, StringComparison.Ordinal)
            || envelope.MessageTypes.Contains(expectedUrn, StringComparer.Ordinal);
    }
}
