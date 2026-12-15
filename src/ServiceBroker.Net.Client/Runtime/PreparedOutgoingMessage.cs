using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Prepared outgoing envelope, serialized payload bytes, resolved message type registration, and send context.
/// </summary>
internal readonly record struct PreparedOutgoingMessage(
    MessageEnvelope Envelope,
    ReadOnlyMemory<byte> EnvelopeBytes,
    RegisteredMessageType MessageType,
    SendContext Context);
