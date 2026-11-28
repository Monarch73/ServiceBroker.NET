using Microsoft.Data.SqlClient;

namespace ServiceBroker.Net.Service.Infrastructure;

/// <summary>
/// Creates and opens <see cref="SqlConnection"/> instances for <c>ServiceBroker.Net.Service</c>
/// while supporting passwordless/Managed Identity token hooks and credential-safe diagnostics (<c>SPEC-03</c>, <c>NFR-011</c>).
/// </summary>
public interface ISqlConnectionFactory
{
    /// <summary>
    /// Creates and asynchronously opens a new <see cref="SqlConnection"/>.
    /// </summary>
    /// <param name="cancellationToken">A token to cancel the connection open operation.</param>
    /// <returns>An open <see cref="SqlConnection"/> owned by the caller.</returns>
    ValueTask<SqlConnection> CreateOpenConnectionAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns a credential-redacted description of the target SQL Server (<c>DataSource/InitialCatalog</c>)
    /// safe for logs, exceptions, and health checks (<c>NFR-011</c>).
    /// </summary>
    /// <returns>A sanitized target description containing zero passwords or tokens.</returns>
    string DescribeTarget();
}
