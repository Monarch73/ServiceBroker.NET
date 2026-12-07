using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Service.Management;

/// <summary>
/// Exception thrown when a Management REST API request fails explicit validation or confirmation requirements.
/// </summary>
public sealed class ManagementOperationValidationException(string message) : ServiceBrokerException(message);
