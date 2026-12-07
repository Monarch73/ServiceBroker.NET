namespace ServiceBroker.Net.Service.Transport;

/// <summary>
/// Parsed diagnostic payload from a native SQL Server Service Broker
/// <c>http://schemas.microsoft.com/SQL/ServiceBroker/Error</c> system message (<c>FR-012</c>).
/// </summary>
/// <param name="Code">The numeric Service Broker error code (e.g., <c>-8490</c>, <c>-8494</c>, or user error code), if present.</param>
/// <param name="Description">The error description text.</param>
public sealed record ServiceBrokerErrorInfo(int? Code, string Description);
