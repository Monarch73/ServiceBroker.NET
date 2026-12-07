using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Service.Management;

/// <summary>
/// Exception thrown when a Management REST API operation is forbidden by configuration guardrails
/// (e.g., <see cref="ManagementOptions.ReadOnlyMode"/> or <see cref="ManagementOptions.AllowAdministrativeDialogCleanup"/> disabled).
/// </summary>
public sealed class ManagementOperationForbiddenException(string message) : ServiceBrokerException(message);
