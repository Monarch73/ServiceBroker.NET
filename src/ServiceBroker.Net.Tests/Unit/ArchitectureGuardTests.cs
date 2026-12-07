using System.Reflection;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.TestBench;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Verifies <c>UT-10</c>, <c>ADR-011</c>, <c>NFR-009</c>, and <c>NFR-022</c>:
/// strict project dependency isolation across Abstractions, Client, Service, and TestBench.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ArchitectureGuardTests
{
    [TestMethod]
    public void AbstractionsAssemblyHasZeroSqlClientAndZeroGrpcDependencies()
    {
        Assembly abstractionsAssembly = typeof(ServiceBrokerException).Assembly;
        string[] referencedNames = abstractionsAssembly
            .GetReferencedAssemblies()
            .Select(static a => a.Name ?? string.Empty)
            .ToArray();

        Assert.IsFalse(
            referencedNames.Any(static name => name.Contains("SqlClient", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Abstractions MUST NEVER reference Microsoft.Data.SqlClient (ADR-011).");
        Assert.IsFalse(
            referencedNames.Any(static name => name.Contains("Grpc", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Abstractions MUST remain free of gRPC runtime dependencies (SPEC-03).");
        Assert.IsFalse(
            referencedNames.Any(static name => name.Contains("TestBench", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Abstractions MUST NEVER reference ServiceBroker.Net.TestBench (NFR-022).");
    }

    [TestMethod]
    public void ClientAssemblyHasZeroSqlClientAndZeroTestBenchDependencies()
    {
        Assembly clientAssembly = typeof(ServiceBrokerClientDefaults).Assembly;
        string[] referencedNames = clientAssembly
            .GetReferencedAssemblies()
            .Select(static a => a.Name ?? string.Empty)
            .ToArray();

        Assert.IsFalse(
            referencedNames.Any(static name => name.Contains("SqlClient", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Client MUST NEVER reference Microsoft.Data.SqlClient (ADR-011, NFR-009).");
        Assert.IsFalse(
            referencedNames.Any(static name => name.Contains("TestBench", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Client MUST NEVER reference ServiceBroker.Net.TestBench (NFR-022).");
        Assert.IsFalse(
            referencedNames.Any(static name => name.Equals("ServiceBroker.Net.Service", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Client MUST NEVER reference ServiceBroker.Net.Service directly.");
    }

    [TestMethod]
    public void ServiceAssemblyHasZeroTestBenchDependency()
    {
        Assembly serviceAssembly = typeof(ServiceAssemblyMarker).Assembly;
        string[] referencedNames = serviceAssembly
            .GetReferencedAssemblies()
            .Select(static a => a.Name ?? string.Empty)
            .ToArray();

        Assert.IsFalse(
            referencedNames.Any(static name => name.Contains("TestBench", StringComparison.OrdinalIgnoreCase)),
            "Production ServiceBroker.Net.Service MUST NEVER reference ServiceBroker.Net.TestBench (ADR-013, NFR-022).");
    }

    [TestMethod]
    public void TestBenchAssemblyIsPresentAndReferencesClientAndAbstractions()
    {
        Assembly testBenchAssembly = typeof(TestBenchAssemblyMarker).Assembly;
        Assert.AreEqual("ServiceBroker.Net.TestBench", testBenchAssembly.GetName().Name);

        string[] referencedNames = testBenchAssembly
            .GetReferencedAssemblies()
            .Select(static a => a.Name ?? string.Empty)
            .ToArray();

        Assert.IsTrue(
            referencedNames.Any(static name => name.Equals("ServiceBroker.Net.Client", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.TestBench must reference ServiceBroker.Net.Client.");
        Assert.IsTrue(
            referencedNames.Any(static name => name.Equals("ServiceBroker.Net.Abstractions", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.TestBench must reference ServiceBroker.Net.Abstractions.");
        Assert.IsFalse(
            referencedNames.Any(static name => name.Equals("ServiceBroker.Net.Service", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.TestBench must remain isolated from ServiceBroker.Net.Service internals.");
    }

    [TestMethod]
    public void ClientDefaultsExposeExpectedBaselineValues()
    {
        Assert.AreEqual(new Uri("http://localhost:5001"), ServiceBrokerClientDefaults.DefaultServiceAddress);
        Assert.AreEqual(4 * 1024 * 1024, ServiceBrokerClientDefaults.DefaultMaxMessageSizeBytes);
    }
}
