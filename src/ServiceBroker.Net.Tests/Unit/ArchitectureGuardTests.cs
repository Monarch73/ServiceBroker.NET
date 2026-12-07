using System.Reflection;
using System.Text;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Exceptions;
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

    [TestMethod]
    public void RuntimeMessagingPathsContainZeroWithCleanupOutsideAdministrativeCleanup()
    {
        // SPEC-11 §5 item 5 & ADR-003: WITH CLEANUP must NEVER appear in Client or Service messaging runtime paths;
        // the sole permitted SQL execution is ServiceBrokerManagementService.CleanupOrphanedDialogsAsync.
        string repoRoot = FindRepositoryRoot();
        string[] scanRoots =
        [
            Path.Combine(repoRoot, "src", "ServiceBroker.Net.Client"),
            Path.Combine(repoRoot, "src", "ServiceBroker.Net.Service"),
        ];

        var violations = new List<string>();
        foreach (string root in scanRoots)
        {
            foreach (string filePath in Directory.EnumerateFiles(root, "*.cs", SearchOption.AllDirectories))
            {
                if (filePath.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase)
                    || filePath.Contains($"{Path.DirectorySeparatorChar}bin{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                string fileName = Path.GetFileName(filePath);
                string source = File.ReadAllText(filePath);
                string stripped = StripComments(source);

                if (stripped.Contains("WITH CLEANUP", StringComparison.OrdinalIgnoreCase))
                {
                    if (string.Equals(fileName, "ServiceBrokerManagementService.cs", StringComparison.Ordinal))
                    {
                        continue;
                    }

                    // MonitoringWebUiEndpoints only renders static explanatory HTML prose stating runtime never invokes WITH CLEANUP.
                    if (string.Equals(fileName, "MonitoringWebUiEndpoints.cs", StringComparison.Ordinal)
                        && !stripped.Contains("SqlCommand", StringComparison.OrdinalIgnoreCase))
                    {
                        continue;
                    }

                    violations.Add(Path.GetRelativePath(repoRoot, filePath));
                }
            }
        }

        Assert.AreEqual(
            0,
            violations.Count,
            $"Found prohibited non-comment 'WITH CLEANUP' outside ServiceBrokerManagementService.cs: {string.Join(", ", violations)}");
    }

    private static string FindRepositoryRoot()
    {
        DirectoryInfo? dir = new(AppContext.BaseDirectory);
        while (dir is not null)
        {
            if (File.Exists(Path.Combine(dir.FullName, "ServiceBroker.Net.slnx")))
            {
                return dir.FullName;
            }

            dir = dir.Parent;
        }

        throw new InvalidOperationException("Could not locate ServiceBroker.Net.slnx repository root.");
    }

    private static string StripComments(string source)
    {
        var sb = new StringBuilder(source.Length);
        bool inLineComment = false;
        bool inBlockComment = false;
        bool inString = false;
        bool inVerbatimString = false;

        for (int i = 0; i < source.Length; i++)
        {
            char c = source[i];
            char next = i + 1 < source.Length ? source[i + 1] : '\0';

            if (inLineComment)
            {
                if (c is '\r' or '\n')
                {
                    inLineComment = false;
                    sb.Append(c);
                }

                continue;
            }

            if (inBlockComment)
            {
                if (c == '*' && next == '/')
                {
                    inBlockComment = false;
                    i++;
                }

                continue;
            }

            if (inVerbatimString)
            {
                sb.Append(c);
                if (c == '"' && next == '"')
                {
                    sb.Append(next);
                    i++;
                }
                else if (c == '"')
                {
                    inVerbatimString = false;
                }

                continue;
            }

            if (inString)
            {
                sb.Append(c);
                if (c == '\\' && next != '\0')
                {
                    sb.Append(next);
                    i++;
                }
                else if (c == '"')
                {
                    inString = false;
                }

                continue;
            }

            if (c == '/' && next == '/')
            {
                inLineComment = true;
                i++;
                continue;
            }

            if (c == '/' && next == '*')
            {
                inBlockComment = true;
                i++;
                continue;
            }

            if (c == '@' && next == '"')
            {
                inVerbatimString = true;
                sb.Append(c).Append(next);
                i++;
                continue;
            }

            if (c == '"')
            {
                inString = true;
            }

            sb.Append(c);
        }

        return sb.ToString();
    }
}
