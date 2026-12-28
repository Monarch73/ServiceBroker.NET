using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Checks subscription rows against the SQL Server size limit of a clustered index key.
/// </summary>
internal static class SubscriptionKeySize
{
    private const int MaxClusteredIndexKeyBytes = 900;

    /// <summary>
    /// Ensures that every binding of <paramref name="subscriberService"/> can be stored.
    /// </summary>
    /// <exception cref="ServiceBrokerConfigurationException">Thrown when a binding exceeds the limit.</exception>
    public static void EnsureWithinLimit(IEnumerable<SubscriptionBinding> bindings, string subscriberService)
    {
        ArgumentNullException.ThrowIfNull(bindings);
        ArgumentNullException.ThrowIfNull(subscriberService);

        foreach (SubscriptionBinding binding in bindings)
        {
            int keyBytes = (binding.MessageTypeUrn.Length + subscriberService.Length + binding.BindingKey.Length) * sizeof(char);
            if (keyBytes > MaxClusteredIndexKeyBytes)
            {
                throw new ServiceBrokerConfigurationException(
                    $"Subscription of '{subscriberService}' to '{binding.MessageTypeUrn}' needs a {keyBytes}-byte key, exceeding the SQL Server limit of {MaxClusteredIndexKeyBytes} bytes. Use a shorter message type URN, service prefix, or endpoint name.");
            }
        }
    }
}
