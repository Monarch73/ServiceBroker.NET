using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Reconciles routing keys on incoming broker messages (gRPC publish/send/schedule/request and received envelopes)
/// so both <see cref="MessageEnvelope.RoutingKey"/> and the <c>sb-routing-key</c> header agree and consumers see the key
/// used for routing. (Recurring schedule templates and the T-SQL bridge procedures also populate the routing key directly.)
/// </summary>
internal static class EnvelopeRoutingKeyReconciler
{
    /// <summary>
    /// Returns an envelope whose property and header both carry <paramref name="routingKey"/>; the same instance when
    /// they already do.
    /// </summary>
    public static MessageEnvelope ApplyRoutingKey(MessageEnvelope envelope, string routingKey)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        ArgumentException.ThrowIfNullOrEmpty(routingKey);

        if (string.Equals(envelope.RoutingKey, routingKey, StringComparison.Ordinal)
            && envelope.Headers.TryGetValue(ServiceBrokerHeaders.RoutingKey, out string? headerValue)
            && string.Equals(headerValue, routingKey, StringComparison.Ordinal))
        {
            return envelope;
        }

        return envelope with
        {
            RoutingKey = routingKey,
            Headers = new Dictionary<string, string>(envelope.Headers, StringComparer.OrdinalIgnoreCase)
            {
                [ServiceBrokerHeaders.RoutingKey] = routingKey,
            },
        };
    }

    /// <summary>
    /// Deserializes an incoming envelope, validates its effective routing key, and writes the key into property and
    /// header. The original bytes are kept when the envelope already agrees.
    /// </summary>
    /// <exception cref="ServiceBrokerConfigurationException">Thrown when the effective routing key is invalid.</exception>
    /// <exception cref="MessageSerializationException">Thrown when the payload is not a valid envelope.</exception>
    public static ReconciledEnvelope Reconcile(
        IMessageSerializer serializer,
        string? explicitRoutingKey,
        ReadOnlyMemory<byte> envelopeUtf8Bytes)
    {
        ArgumentNullException.ThrowIfNull(serializer);

        return Reconcile(serializer, explicitRoutingKey, serializer.DeserializeEnvelope(envelopeUtf8Bytes), envelopeUtf8Bytes);
    }

    /// <summary>
    /// Attempts to deserialize <paramref name="messageBody"/> as a <see cref="MessageEnvelope"/>, returning
    /// <see langword="null"/> when the payload is not a valid envelope or exceeds size limits.
    /// </summary>
    internal static MessageEnvelope? TryPeekEnvelope(IMessageSerializer serializer, ReadOnlyMemory<byte> messageBody)
    {
        ArgumentNullException.ThrowIfNull(serializer);

        try
        {
            return serializer.DeserializeEnvelope(messageBody);
        }
        catch (Exception ex) when (ex is MessageSerializationException or MessageTooLargeException)
        {
            return null;
        }
    }

    /// <summary>
    /// Like <see cref="Reconcile(IMessageSerializer, string?, ReadOnlyMemory{byte})"/>, but passes a payload that is not
    /// an envelope through unchanged with a <see langword="null"/> envelope. An explicit routing key cannot be applied
    /// to such a payload and is rejected instead of being ignored. Invalid routing keys inside an envelope are also
    /// rejected.
    /// </summary>
    public static (MessageEnvelope? Envelope, ReadOnlyMemory<byte> EnvelopeUtf8Bytes) ReconcileIfEnvelope(
        IMessageSerializer serializer,
        string? explicitRoutingKey,
        ReadOnlyMemory<byte> envelopeUtf8Bytes)
    {
        ArgumentNullException.ThrowIfNull(serializer);

        MessageEnvelope? envelope;
        if (string.IsNullOrEmpty(explicitRoutingKey))
        {
            try
            {
                envelope = serializer.DeserializeEnvelope(envelopeUtf8Bytes);
            }
            catch (MessageSerializationException ex) when (ex.InnerException is ServiceBrokerConfigurationException)
            {
                throw;
            }
            catch (Exception ex) when (ex is MessageSerializationException or MessageTooLargeException)
            {
                envelope = null;
            }
        }
        else
        {
            envelope = serializer.DeserializeEnvelope(envelopeUtf8Bytes);
        }

        if (envelope is null)
        {
            return (null, envelopeUtf8Bytes);
        }

        ReconciledEnvelope reconciled = Reconcile(serializer, explicitRoutingKey, envelope, envelopeUtf8Bytes);
        return (reconciled.Envelope, reconciled.EnvelopeUtf8Bytes);
    }

    private static ReconciledEnvelope Reconcile(
        IMessageSerializer serializer,
        string? explicitRoutingKey,
        MessageEnvelope envelope,
        ReadOnlyMemory<byte> envelopeUtf8Bytes)
    {
        string? routingKey = RoutingKeyValidator.ValidateOptionalRoutingKey(
            SubscriptionRouteMatcher.ResolveEffectiveRoutingKey(explicitRoutingKey, envelope));
        if (routingKey is null)
        {
            return new ReconciledEnvelope(envelope, envelopeUtf8Bytes);
        }

        MessageEnvelope updated = ApplyRoutingKey(envelope, routingKey);
        return new ReconciledEnvelope(
            updated,
            ReferenceEquals(updated, envelope) ? envelopeUtf8Bytes : serializer.SerializeEnvelope(updated));
    }
}
