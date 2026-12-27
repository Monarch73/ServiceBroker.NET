using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Service.Management;

/// <summary>
/// Exception thrown when a Management REST API mutation conflicts with an existing resource
/// (mapped to HTTP <c>409 Conflict</c>).
/// </summary>
public sealed class ManagementOperationConflictException(string message) : ServiceBrokerException(message);
