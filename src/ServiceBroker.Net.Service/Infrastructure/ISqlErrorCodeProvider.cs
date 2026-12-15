namespace ServiceBroker.Net.Service.Infrastructure;

/// <summary>
/// Exposes a SQL Server error code on transport-neutral test exceptions so unit tests can exercise
/// SQL error classification without instantiating <c>SqlException</c> via reflection.
/// </summary>
internal interface ISqlErrorCodeProvider
{
    int SqlErrorNumber { get; }
}
