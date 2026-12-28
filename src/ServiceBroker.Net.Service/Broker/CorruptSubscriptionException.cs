using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Thrown when a message cannot be routed because a stored subscription row is unusable. The message itself is valid.
/// </summary>
internal sealed class CorruptSubscriptionException(string messageType, string subscriberService)
    : ServiceBrokerException(
        $"The stored subscription of '{subscriberService}' to '{messageType}' is corrupt, so events of this type cannot be routed. "
        + "The published message is not the cause. Restart the subscriber to register it again, or delete the subscription.");
