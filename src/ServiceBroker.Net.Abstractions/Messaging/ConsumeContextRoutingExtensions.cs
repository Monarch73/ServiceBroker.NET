using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Routing extension members for <see cref="ConsumeContext"/>.
/// </summary>
public static class ConsumeContextRoutingExtensions
{
    extension(ConsumeContext context)
    {
        /// <summary>
        /// Gets the routing key the message was published with, or <see langword="null"/> when it has none.
        /// </summary>
        public string? RoutingKey
        {
            get
            {
                ArgumentNullException.ThrowIfNull(context);
                return SubscriptionRouteMatcher.TryGetHeader(context.Headers, ServiceBrokerHeaders.RoutingKey, out string? value)
                    && !string.IsNullOrWhiteSpace(value)
                        ? value
                        : null;
            }
        }
    }
}
