using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Envelope whose property, header, and serialized form all carry the same routing key, or none.
/// </summary>
/// <param name="Envelope">The deserialized envelope.</param>
/// <param name="EnvelopeUtf8Bytes">The serialized form of <paramref name="Envelope"/>.</param>
internal readonly record struct ReconciledEnvelope(MessageEnvelope Envelope, ReadOnlyMemory<byte> EnvelopeUtf8Bytes);
