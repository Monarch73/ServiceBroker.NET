using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Service.Management;

/// <summary>
/// Exception thrown when a Management REST API request references a resource that does not exist
/// or is intentionally unavailable (for example, a dead-letter queue on a DLQ-less temporary endpoint).
/// </summary>
public sealed class ManagementResourceNotFoundException(string message) : ServiceBrokerException(message);
