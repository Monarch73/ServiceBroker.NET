namespace ServiceBroker.Net.TestBench.Configuration;

/// <summary>
/// Configuration options for <c>ServiceBroker.Net.TestBench</c> connecting externally to both
/// SQL Server (inside-view DMVs &amp; guarded fault injection) and <c>ServiceBroker.Net.Service</c>
/// (<c>FR-050</c>, <c>FR-051</c>, <c>NFR-022</c>, <c>ADR-013</c>).
/// </summary>
public sealed class TestBenchOptions
{
    /// <summary>Gets or sets the direct SQL Server connection string used for inside-view DMV inspection and guarded fault injection.</summary>
    public string SqlConnectionString { get; set; } = string.Empty;

    /// <summary>Gets or sets the gRPC HTTP/2 URL of <c>ServiceBroker.Net.Service</c> (default <c>http://localhost:5001</c>).</summary>
    public string ServiceGrpcUrl { get; set; } = "http://localhost:5001";

    /// <summary>Gets or sets the HTTP control-plane URL of <c>ServiceBroker.Net.Service</c> (default <c>http://localhost:5000</c>).</summary>
    public string ServiceHttpUrl { get; set; } = "http://localhost:5000";

    /// <summary>Gets or sets the Service Broker SQL schema name (default <c>sb</c>).</summary>
    public string SchemaName { get; set; } = "sb";

    /// <summary>
    /// Gets or sets the required database name prefix for destructive SQL fault-injection operations (default <c>sb_test_</c>, <c>NFR-022</c>).
    /// </summary>
    public string AllowedTestDatabasePrefix { get; set; } = "sb_test_";

    /// <summary>
    /// Gets or sets an explicit override allowing destructive fault injection even when the database name does not start with
    /// <see cref="AllowedTestDatabasePrefix"/> (default <see langword="false"/>, <c>NFR-022</c>).
    /// </summary>
    public bool AllowDestructiveOperations { get; set; }
}
