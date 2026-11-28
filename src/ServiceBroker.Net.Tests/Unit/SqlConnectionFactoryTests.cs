using Microsoft.Data.SqlClient;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Verifies <see cref="SqlConnectionFactory"/> validation and credential redaction (<c>NFR-011</c>).
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class SqlConnectionFactoryTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public void DescribeTargetRedactsPasswordsAndCredentials()
    {
        const string secretPassword = "SuperSecret!Password#99";
        var factory = new SqlConnectionFactory(
            $"Server=sql.internal,1433;Database=ServiceBrokerDb;User Id=sb_runtime;Password={secretPassword};Encrypt=True;");

        string target = factory.DescribeTarget();

        Assert.AreEqual("sql.internal,1433/ServiceBrokerDb", target);
        Assert.IsFalse(target.Contains(secretPassword, StringComparison.Ordinal));
        Assert.IsFalse(target.Contains("sb_runtime", StringComparison.Ordinal));
    }

    [TestMethod]
    [DataRow(null)]
    [DataRow("")]
    [DataRow("   ")]
    [DataRow("InvalidKeywordWithoutEquals")]
    public void ConstructorRejectsMissingOrMalformedConnectionStrings(string? connectionString)
    {
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => new SqlConnectionFactory(connectionString!));
    }

    [TestMethod]
    public void RedactConnectionStringHandlesNullMalformedAndValidInputs()
    {
        Assert.AreEqual("(unconfigured)", SqlConnectionFactory.RedactConnectionString(null));
        Assert.AreEqual("(invalid-connection-string)", SqlConnectionFactory.RedactConnectionString("NoEqualsHere"));
        Assert.AreEqual(
            "localhost/TestDb",
            SqlConnectionFactory.RedactConnectionString("Data Source=localhost;Initial Catalog=TestDb;Password=hidden;"));
    }

    [TestMethod]
    public async Task CustomFactoryNullReturnThrowsConfigurationException()
    {
        var factory = new SqlConnectionFactory(
            _ => ValueTask.FromResult<SqlConnection>(null!),
            "managed-identity/db");

        Assert.AreEqual("managed-identity/db", factory.DescribeTarget());

        await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(
            async () => await factory.CreateOpenConnectionAsync(TestContext.CancellationToken));
    }

    [TestMethod]
    public void CustomFactoryUsesFallbackDescriptionWhenOmitted()
    {
        var factory = new SqlConnectionFactory(_ => ValueTask.FromResult(new SqlConnection()));
        Assert.AreEqual("custom-sql-connection-factory", factory.DescribeTarget());
    }
}
