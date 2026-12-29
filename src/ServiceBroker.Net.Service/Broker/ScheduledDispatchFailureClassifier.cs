using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Classifies dispatch failures that cannot succeed on retry so <c>[sb].[q_scheduler]</c> is not disabled
/// by SQL Server poison-message rollback handling.
/// </summary>
internal static class ScheduledDispatchFailureClassifier
{
    /// <summary>
    /// Returns <see langword="true"/> when <paramref name="exception"/> represents a deterministic dispatch failure
    /// (serialization, payload/header size, configuration, or corrupt subscription state) rather than a transient
    /// infrastructure failure such as <see cref="InvalidOperationException"/> from connection pool exhaustion.
    /// </summary>
    public static bool IsPermanentDispatchException(Exception exception) =>
        exception is MessageSerializationException
            or MessageTooLargeException
            or ServiceBrokerConfigurationException
            or CorruptSubscriptionException
            or EndpointNotFoundException;
}
