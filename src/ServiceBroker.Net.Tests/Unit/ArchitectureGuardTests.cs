using System.Reflection;
using System.Text;
using System.Text.RegularExpressions;
using System.Xml.Linq;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.EntityFrameworkCore.Entities;
using ServiceBroker.Net.EntityFrameworkCore.Runtime;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Outbox;
using ServiceBroker.Net.Sagas;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.TestBench;
using ServiceBroker.Net.Testing;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Verifies <c>UT-10</c>, <c>ADR-011</c>, <c>NFR-009</c>, and <c>NFR-022</c>:
/// strict project dependency isolation across Abstractions, Client, Service, and TestBench.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed partial class ArchitectureGuardTests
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
            referencedNames.Any(static name => name.Contains("AspNetCore", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Abstractions MUST remain free of ASP.NET Core dependencies.");
        Assert.IsFalse(
            referencedNames.Any(static name => name.Contains("TestBench", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Abstractions MUST NEVER reference ServiceBroker.Net.TestBench (NFR-022).");
        Assert.IsFalse(
            referencedNames.Any(static name => name.Contains("EntityFrameworkCore", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Abstractions MUST NEVER reference EntityFrameworkCore (ADR-011).");
        Assert.IsFalse(
            referencedNames.Any(static name => name.Equals("ServiceBroker.Net.Service", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Abstractions MUST NEVER reference ServiceBroker.Net.Service (ADR-011).");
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
            referencedNames.Any(static name => name.Contains("EntityFrameworkCore", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Client MUST NEVER reference EntityFrameworkCore (ADR-011).");
        Assert.IsFalse(
            referencedNames.Any(static name => name.Contains("TestBench", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Client MUST NEVER reference ServiceBroker.Net.TestBench (NFR-022).");
        Assert.IsFalse(
            referencedNames.Any(static name => name.Contains("Microsoft.AspNetCore.Authentication", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Client MUST NEVER reference Microsoft.AspNetCore.Authentication assemblies.");
        Assert.IsFalse(
            referencedNames.Any(static name => name.Contains("System.Threading.RateLimiting", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Client MUST NEVER reference System.Threading.RateLimiting (uses TimeProvider-native EndpointRateLimiter).");
        Assert.IsFalse(
            referencedNames.Any(static name => name.Equals("ServiceBroker.Net.Service", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Client MUST NEVER reference ServiceBroker.Net.Service directly.");

        string repoRoot = FindRepositoryRoot();
        string clientDir = Path.Combine(repoRoot, "src", "ServiceBroker.Net.Client");
        string csprojPath = Path.Combine(clientDir, "ServiceBroker.Net.Client.csproj");
        XDocument csproj = XDocument.Load(csprojPath);
        string[] csprojReferences = csproj
            .Descendants()
            .Where(static el => el.Name.LocalName is "PackageReference" or "ProjectReference")
            .Select(static el => el.Attribute("Include")?.Value ?? string.Empty)
            .ToArray();

        string[] prohibitedReferences =
        [
            "Microsoft.Data.SqlClient",
            "EntityFrameworkCore",
            "Microsoft.AspNetCore.Authentication",
            "System.Threading.RateLimiting",
            "ServiceBroker.Net.Service",
        ];

        foreach (string prohibited in prohibitedReferences)
        {
            Assert.IsFalse(
                csprojReferences.Any(reference => reference.Contains(prohibited, StringComparison.OrdinalIgnoreCase)),
                $"ServiceBroker.Net.Client.csproj MUST NOT reference '{prohibited}'.");
        }

        var importViolations = new List<string>();
        foreach (string filePath in Directory.EnumerateFiles(clientDir, "*.cs", SearchOption.AllDirectories))
        {
            if (filePath.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase)
                || filePath.Contains($"{Path.DirectorySeparatorChar}bin{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase)
                || filePath.EndsWith(".g.cs", StringComparison.OrdinalIgnoreCase)
                || filePath.EndsWith(".Designer.cs", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            string cleaned = StripCommentsAndStrings(File.ReadAllText(filePath));
            if (ProhibitedClientUsingRegex().IsMatch(cleaned))
            {
                importViolations.Add(Path.GetRelativePath(repoRoot, filePath));
            }
        }

        Assert.AreEqual(
            0,
            importViolations.Count,
            $"ServiceBroker.Net.Client contains prohibited imports (Microsoft.Data.SqlClient, EntityFrameworkCore, Microsoft.AspNetCore.Authentication, System.Threading.RateLimiting, or ServiceBroker.Net.Service): {string.Join(", ", importViolations)}");
    }

    [TestMethod]
    public void ClientInternalNamespacesHaveZeroCyclesAndRespectLayeredDependencies()
    {
        const string nsPrefix = "ServiceBroker.Net.Client";
        Dictionary<string, HashSet<string>> allowedByNamespace = new(StringComparer.Ordinal)
        {
            [$"{nsPrefix}.Security"] = [],
            [$"{nsPrefix}.Configuration"] = [$"{nsPrefix}.Security", nsPrefix],
            [$"{nsPrefix}.Resilience"] = [$"{nsPrefix}.Configuration", nsPrefix],
            [$"{nsPrefix}.Extensibility"] = [],
            [$"{nsPrefix}.Transport"] = [$"{nsPrefix}.Configuration", nsPrefix],
            [$"{nsPrefix}.Runtime"] =
            [
                $"{nsPrefix}.Configuration",
                $"{nsPrefix}.Extensibility",
                $"{nsPrefix}.Resilience",
                $"{nsPrefix}.Transport",
                nsPrefix,
            ],
            [$"{nsPrefix}.Health"] = [$"{nsPrefix}.Configuration", $"{nsPrefix}.Runtime", nsPrefix],
            [nsPrefix] =
            [
                $"{nsPrefix}.Configuration",
                $"{nsPrefix}.Extensibility",
                $"{nsPrefix}.Health",
                $"{nsPrefix}.Resilience",
                $"{nsPrefix}.Runtime",
                $"{nsPrefix}.Security",
                $"{nsPrefix}.Transport",
            ],
        };

        Dictionary<string, HashSet<string>> graph = BuildProjectNamespaceDependencyGraph(
            Path.Combine("src", "ServiceBroker.Net.Client"),
            nsPrefix);

        var color = new Dictionary<string, int>(StringComparer.Ordinal);
        var stack = new List<string>();
        var cycles = new List<string>();
        foreach (string node in graph.Keys.OrderBy(static k => k, StringComparer.Ordinal))
        {
            if (color.GetValueOrDefault(node) == 0)
            {
                DetectCycles(node, graph, color, stack, cycles);
            }
        }

        Assert.AreEqual(
            0,
            cycles.Count,
            $"Detected circular internal namespace dependencies in ServiceBroker.Net.Client:{Environment.NewLine}{string.Join(Environment.NewLine, cycles)}");

        var violations = new List<string>();
        foreach (string sourceNs in graph.Keys.OrderBy(static k => k, StringComparer.Ordinal))
        {
            if (!allowedByNamespace.TryGetValue(sourceNs, out HashSet<string>? allowedTargets))
            {
                violations.Add($"Undeclared Client internal namespace '{sourceNs}' is not in the layered DAG matrix.");
                continue;
            }

            foreach (string targetNs in graph[sourceNs].OrderBy(static k => k, StringComparer.Ordinal))
            {
                if (!allowedByNamespace.ContainsKey(targetNs) || !allowedTargets.Contains(targetNs))
                {
                    violations.Add($"{sourceNs} -> {targetNs}: prohibited dependency edge (violates Client layered namespace DAG).");
                }
            }
        }

        Assert.AreEqual(
            0,
            violations.Count,
            $"Found layered namespace dependency violations in ServiceBroker.Net.Client:{Environment.NewLine}{string.Join(Environment.NewLine, violations)}");
    }

    [TestMethod]
    public void OutboxAbstractionsAssemblyHasZeroInfrastructureAndClientDependencies()
    {
        Assembly outboxAbstractionsAssembly = typeof(IOutboxStore).Assembly;
        Assert.AreEqual("ServiceBroker.Net.Outbox.Abstractions", outboxAbstractionsAssembly.GetName().Name);

        string[] referencedNames = outboxAbstractionsAssembly
            .GetReferencedAssemblies()
            .Select(static a => a.Name ?? string.Empty)
            .ToArray();

        Assert.IsFalse(
            referencedNames.Any(static name => name.Contains("EntityFrameworkCore", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Outbox.Abstractions MUST NEVER reference EntityFrameworkCore.");
        Assert.IsFalse(
            referencedNames.Any(static name => name.Contains("SqlClient", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Outbox.Abstractions MUST NEVER reference SqlClient.");
        Assert.IsFalse(
            referencedNames.Any(static name => name.Contains("Grpc", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Outbox.Abstractions MUST NEVER reference gRPC packages.");
        Assert.IsFalse(
            referencedNames.Any(static name => name.Equals("ServiceBroker.Net.Client", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Outbox.Abstractions MUST NEVER reference ServiceBroker.Net.Client.");
        Assert.IsFalse(
            referencedNames.Any(static name => name.Equals("ServiceBroker.Net.Service", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Outbox.Abstractions MUST NEVER reference ServiceBroker.Net.Service.");
        Assert.IsFalse(
            referencedNames.Any(static name => name.Contains("TestBench", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Outbox.Abstractions MUST NEVER reference ServiceBroker.Net.TestBench.");
    }

    [TestMethod]
    public void EntityFrameworkCoreAssemblyHasZeroProviderDriverServiceAndTestBenchDependencies()
    {
        Assembly efCoreAssembly = typeof(OutboxMessage).Assembly;
        Assert.AreEqual("ServiceBroker.Net.EntityFrameworkCore", efCoreAssembly.GetName().Name);

        string[] referencedNames = efCoreAssembly
            .GetReferencedAssemblies()
            .Select(static a => a.Name ?? string.Empty)
            .ToArray();

        Assert.IsFalse(
            referencedNames.Any(static name => name.Equals("Microsoft.Data.SqlClient", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.EntityFrameworkCore MUST NEVER reference Microsoft.Data.SqlClient.");
        Assert.IsFalse(
            referencedNames.Any(static name => name.Contains("Npgsql", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.EntityFrameworkCore MUST NEVER reference Npgsql.");
        Assert.IsFalse(
            referencedNames.Any(static name => name.Equals("Microsoft.Data.Sqlite", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.EntityFrameworkCore MUST NEVER reference Microsoft.Data.Sqlite.");
        Assert.IsFalse(
            referencedNames.Any(static name => name.Equals("ServiceBroker.Net.Service", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.EntityFrameworkCore MUST NEVER reference ServiceBroker.Net.Service.");
        Assert.IsFalse(
            referencedNames.Any(static name => name.Equals("ServiceBroker.Net.TestBench", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.EntityFrameworkCore MUST NEVER reference ServiceBroker.Net.TestBench.");
    }

    [TestMethod]
    public void EntityFrameworkCoreInternalNamespacesHaveZeroCyclesAndRespectLayeredDependencies()
    {
        const string nsPrefix = "ServiceBroker.Net.EntityFrameworkCore";
        Assert.AreEqual(
            $"{nsPrefix}.Runtime",
            typeof(OutboxMessageScheduler<>).Namespace,
            "OutboxMessageScheduler<TDbContext> must reside in ServiceBroker.Net.EntityFrameworkCore.Runtime.");

        Dictionary<string, HashSet<string>> allowedByNamespace = new(StringComparer.Ordinal)
        {
            [$"{nsPrefix}.Entities"] = [],
            [$"{nsPrefix}.Configuration"] = [$"{nsPrefix}.Entities", $"{nsPrefix}.Locking"],
            [$"{nsPrefix}.Locking"] = [$"{nsPrefix}.Entities"],
            [$"{nsPrefix}.Stores"] = [$"{nsPrefix}.Entities", $"{nsPrefix}.Configuration", $"{nsPrefix}.Locking"],
            [$"{nsPrefix}.Runtime"] = [$"{nsPrefix}.Entities", $"{nsPrefix}.Configuration", $"{nsPrefix}.Locking", $"{nsPrefix}.Stores"],
            [nsPrefix] = [$"{nsPrefix}.Configuration", $"{nsPrefix}.Locking", $"{nsPrefix}.Stores", $"{nsPrefix}.Runtime"],
        };

        Dictionary<string, HashSet<string>> graph = BuildProjectNamespaceDependencyGraph(
            Path.Combine("src", "ServiceBroker.Net.EntityFrameworkCore"),
            nsPrefix);

        var color = new Dictionary<string, int>(StringComparer.Ordinal);
        var stack = new List<string>();
        var cycles = new List<string>();
        foreach (string node in graph.Keys.OrderBy(static k => k, StringComparer.Ordinal))
        {
            if (color.GetValueOrDefault(node) == 0)
            {
                DetectCycles(node, graph, color, stack, cycles);
            }
        }

        Assert.AreEqual(
            0,
            cycles.Count,
            $"Detected circular internal namespace dependencies in ServiceBroker.Net.EntityFrameworkCore:{Environment.NewLine}{string.Join(Environment.NewLine, cycles)}");

        var violations = new List<string>();
        foreach (string sourceNs in graph.Keys.OrderBy(static k => k, StringComparer.Ordinal))
        {
            if (!allowedByNamespace.TryGetValue(sourceNs, out HashSet<string>? allowedTargets))
            {
                violations.Add($"Undeclared EntityFrameworkCore internal namespace '{sourceNs}' is not in the layered DAG matrix.");
                continue;
            }

            foreach (string targetNs in graph[sourceNs].OrderBy(static k => k, StringComparer.Ordinal))
            {
                if (!allowedByNamespace.ContainsKey(targetNs) || !allowedTargets.Contains(targetNs))
                {
                    violations.Add($"{sourceNs} -> {targetNs}: prohibited dependency edge (violates EntityFrameworkCore layered namespace DAG).");
                }
            }
        }

        Assert.AreEqual(
            0,
            violations.Count,
            $"Found layered namespace dependency violations in ServiceBroker.Net.EntityFrameworkCore:{Environment.NewLine}{string.Join(Environment.NewLine, violations)}");
    }

    [TestMethod]
    public void ServiceAssemblyHasZeroTestBenchDependency()
    {
        Assembly serviceAssembly = typeof(ServiceBrokerServiceExtensions).Assembly;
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
    public void TestingAssemblyHasZeroSqlClientZeroServiceAndZeroTestBenchDependencies()
    {
        Assembly testingAssembly = typeof(ITestHarness).Assembly;
        Assert.AreEqual("ServiceBroker.Net.Testing", testingAssembly.GetName().Name);

        string[] referencedNames = testingAssembly
            .GetReferencedAssemblies()
            .Select(static a => a.Name ?? string.Empty)
            .ToArray();

        Assert.IsFalse(
            referencedNames.Any(static name => name.Contains("SqlClient", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Testing MUST NEVER reference Microsoft.Data.SqlClient.");
        Assert.IsFalse(
            referencedNames.Any(static name => name.Contains("EntityFrameworkCore", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Testing MUST NEVER reference EntityFrameworkCore.");
        Assert.IsFalse(
            referencedNames.Any(static name => name.Equals("ServiceBroker.Net.Service", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Testing MUST NEVER reference ServiceBroker.Net.Service.");
        Assert.IsFalse(
            referencedNames.Any(static name => name.Contains("TestBench", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Testing MUST NEVER reference ServiceBroker.Net.TestBench.");
    }

    [TestMethod]
    public void TestingInternalNamespacesHaveZeroCyclesAndRespectLayeredDependencies()
    {
        const string nsPrefix = "ServiceBroker.Net.Testing";
        Dictionary<string, HashSet<string>> allowedByNamespace = new(StringComparer.Ordinal)
        {
            [$"{nsPrefix}.Observation"] = [nsPrefix],
            [$"{nsPrefix}.Transport"] = [nsPrefix],
            [$"{nsPrefix}.Runtime"] = [nsPrefix, $"{nsPrefix}.Observation", $"{nsPrefix}.Transport"],
            [nsPrefix] = [$"{nsPrefix}.Observation", $"{nsPrefix}.Transport", $"{nsPrefix}.Runtime"],
        };

        Dictionary<string, HashSet<string>> graph = BuildProjectNamespaceDependencyGraph(
            Path.Combine("src", "ServiceBroker.Net.Testing"),
            nsPrefix);

        var color = new Dictionary<string, int>(StringComparer.Ordinal);
        var stack = new List<string>();
        var cycles = new List<string>();
        foreach (string node in graph.Keys.OrderBy(static k => k, StringComparer.Ordinal))
        {
            if (color.GetValueOrDefault(node) == 0)
            {
                DetectCycles(node, graph, color, stack, cycles);
            }
        }

        Assert.AreEqual(
            0,
            cycles.Count,
            $"Detected circular internal namespace dependencies in ServiceBroker.Net.Testing:{Environment.NewLine}{string.Join(Environment.NewLine, cycles)}");

        var violations = new List<string>();
        foreach (string sourceNs in graph.Keys.OrderBy(static k => k, StringComparer.Ordinal))
        {
            if (!allowedByNamespace.TryGetValue(sourceNs, out HashSet<string>? allowedTargets))
            {
                violations.Add($"Undeclared Testing internal namespace '{sourceNs}' is not in the layered DAG matrix.");
                continue;
            }

            foreach (string targetNs in graph[sourceNs].OrderBy(static k => k, StringComparer.Ordinal))
            {
                if (!allowedByNamespace.ContainsKey(targetNs) || !allowedTargets.Contains(targetNs))
                {
                    violations.Add($"{sourceNs} -> {targetNs}: prohibited dependency edge (violates Testing layered namespace DAG).");
                }
            }
        }

        Assert.AreEqual(
            0,
            violations.Count,
            $"Found layered namespace dependency violations in ServiceBroker.Net.Testing:{Environment.NewLine}{string.Join(Environment.NewLine, violations)}");
    }

    [TestMethod]
    public void SagasAssemblyHasZeroEfCoreSqlClientTestingServiceAndTestBenchDependencies()
    {
        Assembly sagasAssembly = typeof(ISagaState).Assembly;
        Assert.AreEqual("ServiceBroker.Net.Sagas", sagasAssembly.GetName().Name);

        string[] referencedNames = sagasAssembly
            .GetReferencedAssemblies()
            .Select(static a => a.Name ?? string.Empty)
            .ToArray();

        Assert.IsFalse(
            referencedNames.Any(static name => name.Contains("EntityFrameworkCore", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Sagas MUST NEVER reference EntityFrameworkCore.");
        Assert.IsFalse(
            referencedNames.Any(static name => name.Contains("SqlClient", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Sagas MUST NEVER reference SqlClient.");
        Assert.IsFalse(
            referencedNames.Any(static name => name.Contains("Npgsql", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Sagas MUST NEVER reference Npgsql.");
        Assert.IsFalse(
            referencedNames.Any(static name => name.Contains("Sqlite", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Sagas MUST NEVER reference Sqlite.");
        Assert.IsFalse(
            referencedNames.Any(static name => name.Equals("ServiceBroker.Net.Testing", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Sagas MUST NEVER reference ServiceBroker.Net.Testing.");
        Assert.IsFalse(
            referencedNames.Any(static name => name.Equals("ServiceBroker.Net.Service", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Sagas MUST NEVER reference ServiceBroker.Net.Service.");
        Assert.IsFalse(
            referencedNames.Any(static name => name.Contains("TestBench", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Sagas MUST NEVER reference ServiceBroker.Net.TestBench.");
    }

    [TestMethod]
    public void SagasInternalNamespacesHaveZeroCyclesAndRespectLayeredDependencies()
    {
        const string nsPrefix = "ServiceBroker.Net.Sagas";
        Dictionary<string, HashSet<string>> allowedByNamespace = new(StringComparer.Ordinal)
        {
            [$"{nsPrefix}.Exceptions"] = [],
            [$"{nsPrefix}.Diagnostics"] = [],
            [$"{nsPrefix}.Activities"] = [$"{nsPrefix}.Exceptions", $"{nsPrefix}.Diagnostics"],
            [$"{nsPrefix}.Configuration"] = [$"{nsPrefix}.Exceptions", $"{nsPrefix}.Diagnostics", $"{nsPrefix}.Activities"],
            [$"{nsPrefix}.Persistence"] = [$"{nsPrefix}.Exceptions", $"{nsPrefix}.Diagnostics", $"{nsPrefix}.Configuration"],
            [$"{nsPrefix}.Runtime"] =
            [
                $"{nsPrefix}.Exceptions",
                $"{nsPrefix}.Diagnostics",
                $"{nsPrefix}.Activities",
                $"{nsPrefix}.Configuration",
                $"{nsPrefix}.Persistence",
            ],
            [nsPrefix] =
            [
                $"{nsPrefix}.Exceptions",
                $"{nsPrefix}.Diagnostics",
                $"{nsPrefix}.Activities",
                $"{nsPrefix}.Configuration",
                $"{nsPrefix}.Persistence",
                $"{nsPrefix}.Runtime",
            ],
        };

        Dictionary<string, HashSet<string>> graph = BuildProjectNamespaceDependencyGraph(
            Path.Combine("src", "ServiceBroker.Net.Sagas"),
            nsPrefix);

        var color = new Dictionary<string, int>(StringComparer.Ordinal);
        var stack = new List<string>();
        var cycles = new List<string>();
        foreach (string node in graph.Keys.OrderBy(static k => k, StringComparer.Ordinal))
        {
            if (color.GetValueOrDefault(node) == 0)
            {
                DetectCycles(node, graph, color, stack, cycles);
            }
        }

        Assert.AreEqual(
            0,
            cycles.Count,
            $"Detected circular internal namespace dependencies in ServiceBroker.Net.Sagas:{Environment.NewLine}{string.Join(Environment.NewLine, cycles)}");

        var violations = new List<string>();
        foreach (string sourceNs in graph.Keys.OrderBy(static k => k, StringComparer.Ordinal))
        {
            if (!allowedByNamespace.TryGetValue(sourceNs, out HashSet<string>? allowedTargets))
            {
                violations.Add($"Undeclared Sagas internal namespace '{sourceNs}' is not in the layered DAG matrix.");
                continue;
            }

            foreach (string targetNs in graph[sourceNs].OrderBy(static k => k, StringComparer.Ordinal))
            {
                if (!allowedByNamespace.ContainsKey(targetNs) || !allowedTargets.Contains(targetNs))
                {
                    violations.Add($"{sourceNs} -> {targetNs}: prohibited dependency edge (violates Sagas layered namespace DAG).");
                }
            }
        }

        Assert.AreEqual(
            0,
            violations.Count,
            $"Found layered namespace dependency violations in ServiceBroker.Net.Sagas:{Environment.NewLine}{string.Join(Environment.NewLine, violations)}");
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
        // the sole permitted SQL execution is SqlDialogMaintenanceStore.CleanupStaleDialogsAsync.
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
                    if (string.Equals(fileName, "SqlDialogMaintenanceStore.cs", StringComparison.Ordinal))
                    {
                        continue;
                    }

                    // DialogMaintenanceService only logs the gated administrative cleanup warning; SQL execution is isolated to SqlDialogMaintenanceStore.cs.
                    if (string.Equals(fileName, "DialogMaintenanceService.cs", StringComparison.Ordinal)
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
            $"Found prohibited non-comment 'WITH CLEANUP' outside SqlDialogMaintenanceStore.cs: {string.Join(", ", violations)}");

        // Explicitly confirm scheduled message runtime files are present and scanned without exemption.
        Assert.IsTrue(
            File.Exists(Path.Combine(repoRoot, "src", "ServiceBroker.Net.Service", "Persistence", "SqlScheduledMessageStore.cs")),
            "Expected SqlScheduledMessageStore.cs to exist and be covered by the WITH CLEANUP guard.");
        Assert.IsTrue(
            File.Exists(Path.Combine(repoRoot, "src", "ServiceBroker.Net.Service", "Broker", "ScheduledMessageService.cs")),
            "Expected ScheduledMessageService.cs to exist and be covered by the WITH CLEANUP guard.");
        Assert.IsTrue(
            File.Exists(Path.Combine(repoRoot, "src", "ServiceBroker.Net.Service", "Persistence", "SqlRecurringScheduleStore.cs")),
            "Expected SqlRecurringScheduleStore.cs to exist and be covered by the WITH CLEANUP guard.");
        Assert.IsTrue(
            File.Exists(Path.Combine(repoRoot, "src", "ServiceBroker.Net.Service", "Broker", "RecurringScheduleService.cs")),
            "Expected RecurringScheduleService.cs to exist and be covered by the WITH CLEANUP guard.");
        Assert.IsTrue(
            File.Exists(Path.Combine(repoRoot, "src", "ServiceBroker.Net.Service", "Persistence", "SqlTSqlDialogPoolStore.cs")),
            "Expected SqlTSqlDialogPoolStore.cs to exist and be covered by the WITH CLEANUP guard.");
        Assert.IsTrue(
            File.Exists(Path.Combine(repoRoot, "src", "ServiceBroker.Net.Service", "Broker", "TSqlInitiatorCleanerWorker.cs")),
            "Expected TSqlInitiatorCleanerWorker.cs to exist and be covered by the WITH CLEANUP guard.");
    }

    [TestMethod]
    public void SourceFilesHaveAtMostOneTopLevelTypePerFile()
    {
        string repoRoot = FindRepositoryRoot();
        string srcRoot = Path.Combine(repoRoot, "src");
        var violations = new List<string>();

        foreach (string filePath in Directory.EnumerateFiles(srcRoot, "*.cs", SearchOption.AllDirectories))
        {
            if (filePath.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase)
                || filePath.Contains($"{Path.DirectorySeparatorChar}bin{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase)
                || filePath.EndsWith(".g.cs", StringComparison.OrdinalIgnoreCase)
                || filePath.EndsWith(".Designer.cs", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            string source = File.ReadAllText(filePath);
            string cleaned = StripCommentsAndStrings(source);
            int topLevelTypeCount = CountTopLevelTypes(cleaned);

            if (topLevelTypeCount > 1)
            {
                string relativePath = Path.GetRelativePath(repoRoot, filePath);
                violations.Add($"{relativePath}: declares {topLevelTypeCount} top-level types (RCS1060 requires at most 1).");
            }
        }

        Assert.AreEqual(
            0,
            violations.Count,
            $"Found files declaring multiple top-level types:{Environment.NewLine}{string.Join(Environment.NewLine, violations)}");
    }

    [TestMethod]
    public void SourceFilesHaveNoBlockScopedNamespacesOrTypesInTopLevelFiles()
    {
        string repoRoot = FindRepositoryRoot();
        string srcRoot = Path.Combine(repoRoot, "src");
        var violations = new List<string>();

        foreach (string filePath in Directory.EnumerateFiles(srcRoot, "*.cs", SearchOption.AllDirectories))
        {
            if (filePath.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase)
                || filePath.Contains($"{Path.DirectorySeparatorChar}bin{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase)
                || filePath.EndsWith(".g.cs", StringComparison.OrdinalIgnoreCase)
                || filePath.EndsWith(".Designer.cs", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            string source = File.ReadAllText(filePath);
            string cleaned = StripCommentsAndStrings(source);
            string relativePath = Path.GetRelativePath(repoRoot, filePath);

            if (BlockScopedNamespaceRegex().IsMatch(cleaned))
            {
                violations.Add($"{relativePath}: contains a block-scoped namespace declaration");
            }

            if (!FileScopedNamespaceRegex().IsMatch(cleaned) && TopLevelTypeDeclarationRegex().IsMatch(cleaned))
            {
                violations.Add($"{relativePath}: declares a type in a file without a file-scoped namespace (e.g., top-level-statements file)");
            }
        }

        Assert.AreEqual(
            0,
            violations.Count,
            $"Found namespace/top-level file layout violations:{Environment.NewLine}{string.Join(Environment.NewLine, violations)}");
    }

    [TestMethod]
    public void ServiceInternalNamespacesHaveZeroCircularDependencies()
    {
        Dictionary<string, HashSet<string>> graph = BuildServiceNamespaceDependencyGraph();

        // 3-color DFS: 0 = White (Unvisited), 1 = Gray (Visiting), 2 = Black (Visited)
        var color = new Dictionary<string, int>(StringComparer.Ordinal);
        var stack = new List<string>();
        var cycles = new List<string>();

        foreach (string node in graph.Keys.OrderBy(static k => k, StringComparer.Ordinal))
        {
            if (color.GetValueOrDefault(node) == 0)
            {
                DetectCycles(node, graph, color, stack, cycles);
            }
        }

        Assert.AreEqual(
            0,
            cycles.Count,
            $"Detected circular internal namespace dependencies in ServiceBroker.Net.Service:{Environment.NewLine}{string.Join(Environment.NewLine, cycles)}");
    }

    [TestMethod]
    public void ServiceInternalNamespacesRespectLayeredDependencyRules()
    {
        const string nsPrefix = "ServiceBroker.Net.Service";
        Dictionary<string, HashSet<string>> allowedByNamespace = new(StringComparer.Ordinal)
        {
            [$"{nsPrefix}.Infrastructure"] = [],
            [$"{nsPrefix}.Configuration"] = [$"{nsPrefix}.Infrastructure"],
            [$"{nsPrefix}.Security"] = [$"{nsPrefix}.Infrastructure", $"{nsPrefix}.Configuration"],
            [$"{nsPrefix}.Topology"] = [$"{nsPrefix}.Infrastructure", $"{nsPrefix}.Configuration"],
            [$"{nsPrefix}.Transport"] = [$"{nsPrefix}.Infrastructure", $"{nsPrefix}.Configuration"],
            [$"{nsPrefix}.Persistence"] = [$"{nsPrefix}.Infrastructure", $"{nsPrefix}.Configuration", $"{nsPrefix}.Topology", $"{nsPrefix}.Transport"],
            [$"{nsPrefix}.Broker"] = [$"{nsPrefix}.Infrastructure", $"{nsPrefix}.Configuration", $"{nsPrefix}.Security", $"{nsPrefix}.Topology", $"{nsPrefix}.Transport", $"{nsPrefix}.Persistence"],
            [$"{nsPrefix}.Grpc"] = [$"{nsPrefix}.Broker", $"{nsPrefix}.Configuration", $"{nsPrefix}.Infrastructure", $"{nsPrefix}.Security"],
            [$"{nsPrefix}.Health"] = [$"{nsPrefix}.Broker", $"{nsPrefix}.Configuration", $"{nsPrefix}.Infrastructure", $"{nsPrefix}.Persistence", $"{nsPrefix}.Topology"],
            [$"{nsPrefix}.Management"] = [$"{nsPrefix}.Broker", $"{nsPrefix}.Configuration", $"{nsPrefix}.Infrastructure", $"{nsPrefix}.Persistence", $"{nsPrefix}.Security", $"{nsPrefix}.Topology", $"{nsPrefix}.Transport"],
            [$"{nsPrefix}.WebUi"] = [$"{nsPrefix}.Configuration"],
            [nsPrefix] =
            [
                $"{nsPrefix}.Infrastructure",
                $"{nsPrefix}.Configuration",
                $"{nsPrefix}.Security",
                $"{nsPrefix}.Topology",
                $"{nsPrefix}.Transport",
                $"{nsPrefix}.Persistence",
                $"{nsPrefix}.Broker",
                $"{nsPrefix}.Grpc",
                $"{nsPrefix}.Health",
                $"{nsPrefix}.Management",
                $"{nsPrefix}.WebUi",
            ],
        };

        Dictionary<string, HashSet<string>> graph = BuildServiceNamespaceDependencyGraph();
        var violations = new List<string>();

        foreach (string sourceNs in graph.Keys.OrderBy(static k => k, StringComparer.Ordinal))
        {
            if (!allowedByNamespace.TryGetValue(sourceNs, out HashSet<string>? allowedTargets))
            {
                violations.Add($"Undeclared Service internal namespace '{sourceNs}' is not in the layered DAG matrix.");
                continue;
            }

            foreach (string targetNs in graph[sourceNs].OrderBy(static k => k, StringComparer.Ordinal))
            {
                if (!allowedByNamespace.ContainsKey(targetNs))
                {
                    violations.Add($"{sourceNs} -> {targetNs}: target namespace is undeclared in the layered DAG matrix.");
                    continue;
                }

                if (!allowedTargets.Contains(targetNs))
                {
                    violations.Add($"{sourceNs} -> {targetNs}: prohibited dependency edge (violates layered namespace DAG).");
                }
            }
        }

        Assert.AreEqual(
            0,
            violations.Count,
            $"Found layered namespace dependency violations in ServiceBroker.Net.Service:{Environment.NewLine}{string.Join(Environment.NewLine, violations)}");
    }

    [TestMethod]
    public void ServiceBrokerNamespaceHasZeroAspNetCoreAndZeroGrpcImports()
    {
        string repoRoot = FindRepositoryRoot();
        string brokerDir = Path.Combine(repoRoot, "src", "ServiceBroker.Net.Service", "Broker");
        var violations = new List<string>();

        foreach (string filePath in Directory.EnumerateFiles(brokerDir, "*.cs", SearchOption.AllDirectories))
        {
            if (filePath.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase)
                || filePath.Contains($"{Path.DirectorySeparatorChar}bin{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase)
                || filePath.EndsWith(".g.cs", StringComparison.OrdinalIgnoreCase)
                || filePath.EndsWith(".Designer.cs", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            string source = File.ReadAllText(filePath);
            string cleaned = StripCommentsAndStrings(source);
            string relativePath = Path.GetRelativePath(repoRoot, filePath);

            if (ProhibitedBrokerUsingRegex().IsMatch(cleaned))
            {
                violations.Add($"{relativePath}: contains prohibited 'using Microsoft.AspNetCore' or 'using Grpc' directive.");
            }
        }

        Assert.AreEqual(
            0,
            violations.Count,
            $"ServiceBroker.Net.Service.Broker must remain free of ASP.NET Core and gRPC imports:{Environment.NewLine}{string.Join(Environment.NewLine, violations)}");
    }

    [TestMethod]
    public void ServiceWebUiNamespaceHasZeroBrokerPersistenceGrpcSecurityAndSqlClientImports()
    {
        string repoRoot = FindRepositoryRoot();
        string webUiDir = Path.Combine(repoRoot, "src", "ServiceBroker.Net.Service", "WebUi");
        var violations = new List<string>();

        foreach (string filePath in Directory.EnumerateFiles(webUiDir, "*.cs", SearchOption.AllDirectories))
        {
            if (filePath.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase)
                || filePath.Contains($"{Path.DirectorySeparatorChar}bin{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase)
                || filePath.EndsWith(".g.cs", StringComparison.OrdinalIgnoreCase)
                || filePath.EndsWith(".Designer.cs", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            string source = File.ReadAllText(filePath);
            string cleaned = StripCommentsAndStrings(source);
            string relativePath = Path.GetRelativePath(repoRoot, filePath);

            if (ProhibitedWebUiUsingRegex().IsMatch(cleaned))
            {
                violations.Add($"{relativePath}: contains prohibited Broker, Persistence, Grpc, Security, or Microsoft.Data.SqlClient import.");
            }
        }

        Assert.AreEqual(
            0,
            violations.Count,
            $"ServiceBroker.Net.Service.WebUi must remain free of Broker, Persistence, Grpc, Security, and Microsoft.Data.SqlClient imports:{Environment.NewLine}{string.Join(Environment.NewLine, violations)}");
    }

    [TestMethod]
    public void CoreAssembliesHaveZeroAspireDependencies()
    {
        Assembly[] coreAssemblies =
        [
            typeof(ServiceBrokerException).Assembly,
            typeof(ServiceBrokerClientDefaults).Assembly,
            typeof(ServiceBrokerServiceExtensions).Assembly,
            typeof(ISagaState).Assembly,
            typeof(IOutboxStore).Assembly,
            typeof(OutboxMessage).Assembly,
            typeof(ITestHarness).Assembly,
            typeof(TestBenchAssemblyMarker).Assembly,
        ];

        foreach (Assembly assembly in coreAssemblies)
        {
            string[] referencedNames = assembly
                .GetReferencedAssemblies()
                .Select(static a => a.Name ?? string.Empty)
                .ToArray();

            Assert.IsFalse(
                referencedNames.Any(static name =>
                    name.Contains("Aspire.", StringComparison.OrdinalIgnoreCase)
                    || name.Contains("ServiceBroker.Net.Aspire", StringComparison.OrdinalIgnoreCase)),
                $"{assembly.GetName().Name} MUST NEVER reference Aspire assemblies.");
        }

        string repoRoot = FindRepositoryRoot();
        string[] coreProjects =
        [
            "ServiceBroker.Net.Abstractions",
            "ServiceBroker.Net.Client",
            "ServiceBroker.Net.Service",
            "ServiceBroker.Net.Sagas",
            "ServiceBroker.Net.Outbox.Abstractions",
            "ServiceBroker.Net.EntityFrameworkCore",
            "ServiceBroker.Net.Testing",
            "ServiceBroker.Net.TestBench",
        ];

        foreach (string projectName in coreProjects)
        {
            string csprojPath = Path.Combine(repoRoot, "src", projectName, $"{projectName}.csproj");
            XDocument csproj = XDocument.Load(csprojPath);
            string[] references = csproj
                .Descendants()
                .Where(static el => el.Name.LocalName is "PackageReference" or "ProjectReference")
                .Select(static el => el.Attribute("Include")?.Value ?? string.Empty)
                .ToArray();

            Assert.IsFalse(
                references.Any(static r =>
                    r.Contains("Aspire.", StringComparison.OrdinalIgnoreCase)
                    || r.Contains("ServiceBroker.Net.Aspire", StringComparison.OrdinalIgnoreCase)),
                $"{projectName}.csproj MUST NEVER reference Aspire packages or projects.");
        }

        string testsCsprojPath = Path.Combine(repoRoot, "src", "ServiceBroker.Net.Tests", "ServiceBroker.Net.Tests.csproj");
        XDocument testsCsproj = XDocument.Load(testsCsprojPath);
        string[] testReferences = testsCsproj
            .Descendants()
            .Where(static el => el.Name.LocalName is "PackageReference" or "ProjectReference")
            .Select(static el => el.Attribute("Include")?.Value ?? string.Empty)
            .ToArray();

        Assert.IsFalse(
            testReferences.Any(static r => r.Contains("Aspire.", StringComparison.OrdinalIgnoreCase)),
            "ServiceBroker.Net.Tests.csproj MUST NEVER reference Aspire packages or projects.");
    }

    [TestMethod]
    public void AspireHostingProjectHasZeroCoreProjectAndAppHostDependencies()
    {
        string repoRoot = FindRepositoryRoot();
        string csprojPath = Path.Combine(
            repoRoot,
            "src",
            "ServiceBroker.Net.Aspire.Hosting",
            "ServiceBroker.Net.Aspire.Hosting.csproj");
        XDocument csproj = XDocument.Load(csprojPath);

        string[] projectReferences = csproj
            .Descendants()
            .Where(static el => el.Name.LocalName == "ProjectReference")
            .Select(static el => el.Attribute("Include")?.Value ?? string.Empty)
            .ToArray();

        Assert.AreEqual(
            0,
            projectReferences.Length,
            "ServiceBroker.Net.Aspire.Hosting.csproj MUST have zero ProjectReference items.");

        string[] packageReferences = csproj
            .Descendants()
            .Where(static el => el.Name.LocalName == "PackageReference")
            .Select(static el => el.Attribute("Include")?.Value ?? string.Empty)
            .ToArray();

        string[] prohibitedPackages =
        [
            "Aspire.Hosting.AppHost",
            "Microsoft.Data.SqlClient",
            "Grpc.",
            "EntityFrameworkCore",
            "ServiceBroker.Net.",
        ];

        foreach (string prohibited in prohibitedPackages)
        {
            Assert.IsFalse(
                packageReferences.Any(r => r.Contains(prohibited, StringComparison.OrdinalIgnoreCase)),
                $"ServiceBroker.Net.Aspire.Hosting.csproj MUST NOT reference '{prohibited}'.");
        }

        Assert.IsTrue(
            packageReferences.Any(static r => string.Equals(r, "Aspire.Hosting", StringComparison.Ordinal)),
            "ServiceBroker.Net.Aspire.Hosting.csproj must reference Aspire.Hosting.");
        Assert.IsTrue(
            packageReferences.Any(static r => string.Equals(r, "Aspire.Hosting.SqlServer", StringComparison.Ordinal)),
            "ServiceBroker.Net.Aspire.Hosting.csproj must reference Aspire.Hosting.SqlServer.");
    }

    private static Dictionary<string, HashSet<string>> BuildServiceNamespaceDependencyGraph() =>
        BuildProjectNamespaceDependencyGraph(
            Path.Combine("src", "ServiceBroker.Net.Service"),
            "ServiceBroker.Net.Service");

    private static Dictionary<string, HashSet<string>> BuildProjectNamespaceDependencyGraph(
        string relativeProjectDir,
        string rootNamespace)
    {
        string repoRoot = FindRepositoryRoot();
        string projectRoot = Path.Combine(repoRoot, relativeProjectDir);
        var usingRegex = new Regex(
            $"(?m)^\\s*(?:global\\s+)?using\\s+(?:static\\s+)?(?:[A-Za-z_][A-Za-z0-9_]*\\s*=\\s*)?({Regex.Escape(rootNamespace)}(?:\\.[A-Za-z_][A-Za-z0-9_]*)*)\\s*;",
            RegexOptions.Compiled);
        var qualifiedRegex = new Regex(
            $"\\b{Regex.Escape(rootNamespace)}(?:\\.[A-Za-z_][A-Za-z0-9_]*)+",
            RegexOptions.Compiled);

        var files = new List<(string FilePath, string SourceNs, string CleanedSource)>();
        var declaredNamespaces = new HashSet<string>(StringComparer.Ordinal) { rootNamespace };

        foreach (string filePath in Directory.EnumerateFiles(projectRoot, "*.cs", SearchOption.AllDirectories))
        {
            if (filePath.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase)
                || filePath.Contains($"{Path.DirectorySeparatorChar}bin{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase)
                || filePath.EndsWith(".g.cs", StringComparison.OrdinalIgnoreCase)
                || filePath.EndsWith(".Designer.cs", StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            string source = File.ReadAllText(filePath);
            string cleaned = StripCommentsAndStrings(source);
            Match nsMatch = FileScopedNamespaceRegex().Match(cleaned);
            string sourceNs = nsMatch.Success
                ? nsMatch.Groups[1].Value
                : rootNamespace;

            declaredNamespaces.Add(sourceNs);
            files.Add((filePath, sourceNs, cleaned));
        }

        var siblingNamespaces = new Dictionary<string, string>(StringComparer.Ordinal);
        string childPrefix = $"{rootNamespace}.";
        foreach (string ns in declaredNamespaces)
        {
            if (ns.StartsWith(childPrefix, StringComparison.Ordinal))
            {
                string remainder = ns[childPrefix.Length..];
                int dotIndex = remainder.IndexOf('.');
                string childSegment = dotIndex >= 0 ? remainder[..dotIndex] : remainder;
                siblingNamespaces.TryAdd(childSegment, childPrefix + childSegment);
            }
        }

        Regex? siblingQualifiedRegex = siblingNamespaces.Count > 0
            ? new Regex(
                $"(?<![A-Za-z0-9_.])({string.Join('|', siblingNamespaces.Keys.OrderByDescending(static k => k.Length).Select(Regex.Escape))})\\.[A-Z][A-Za-z0-9_]*",
                RegexOptions.Compiled)
            : null;

        var graph = new Dictionary<string, HashSet<string>>(StringComparer.Ordinal);
        foreach (string ns in declaredNamespaces)
        {
            graph[ns] = new HashSet<string>(StringComparer.Ordinal);
        }

        foreach ((_, string sourceNs, string cleaned) in files)
        {
            HashSet<string> targets = graph[sourceNs];

            foreach (Match usingMatch in usingRegex.Matches(cleaned))
            {
                string rawTarget = usingMatch.Groups[1].Value;
                string resolved = ResolveTargetNamespace(rawTarget, declaredNamespaces, isStaticOrTypeReference: usingMatch.Groups[0].Value.Contains("static", StringComparison.Ordinal) || usingMatch.Groups[0].Value.Contains('='));
                if (!string.Equals(resolved, sourceNs, StringComparison.Ordinal))
                {
                    targets.Add(resolved);
                }
            }

            string bodyWithoutDirectives = FileScopedNamespaceRegex().Replace(cleaned, string.Empty);
            bodyWithoutDirectives = usingRegex.Replace(bodyWithoutDirectives, string.Empty);

            foreach (Match fqMatch in qualifiedRegex.Matches(bodyWithoutDirectives))
            {
                string rawTarget = fqMatch.Value;
                string resolved = ResolveTargetNamespace(rawTarget, declaredNamespaces, isStaticOrTypeReference: true);
                if (!string.Equals(resolved, sourceNs, StringComparison.Ordinal))
                {
                    targets.Add(resolved);
                }
            }

            if (siblingQualifiedRegex is not null && sourceNs.StartsWith(childPrefix, StringComparison.Ordinal))
            {
                foreach (Match siblingMatch in siblingQualifiedRegex.Matches(bodyWithoutDirectives))
                {
                    string childSegment = siblingMatch.Groups[1].Value;
                    string resolved = siblingNamespaces[childSegment];
                    if (!string.Equals(resolved, sourceNs, StringComparison.Ordinal))
                    {
                        targets.Add(resolved);
                    }
                }
            }
        }

        return graph;
    }

    private static string ResolveTargetNamespace(
        string candidate,
        HashSet<string> declaredNamespaces,
        bool isStaticOrTypeReference)
    {
        if (declaredNamespaces.Contains(candidate))
        {
            return candidate;
        }

        if (!isStaticOrTypeReference)
        {
            return candidate;
        }

        string current = candidate;
        while (true)
        {
            int lastDot = current.LastIndexOf('.');
            if (lastDot <= 0)
            {
                break;
            }

            current = current[..lastDot];
            if (declaredNamespaces.Contains(current))
            {
                return current;
            }
        }

        return candidate;
    }

    private static void DetectCycles(
        string node,
        Dictionary<string, HashSet<string>> graph,
        Dictionary<string, int> color,
        List<string> stack,
        List<string> cycles)
    {
        color[node] = 1;
        stack.Add(node);

        if (graph.TryGetValue(node, out HashSet<string>? neighbors))
        {
            foreach (string neighbor in neighbors.OrderBy(static n => n, StringComparer.Ordinal))
            {
                int neighborColor = color.GetValueOrDefault(neighbor);
                if (neighborColor == 1)
                {
                    int cycleStart = stack.IndexOf(neighbor);
                    string cyclePath = string.Join(" -> ", stack.Skip(cycleStart).Append(neighbor));
                    cycles.Add(cyclePath);
                }
                else if (neighborColor == 0)
                {
                    DetectCycles(neighbor, graph, color, stack, cycles);
                }
            }
        }

        stack.RemoveAt(stack.Count - 1);
        color[node] = 2;
    }

    [GeneratedRegex(@"(?m)^\s*(?:global\s+)?using\s+(?:static\s+)?(?:[A-Za-z_][A-Za-z0-9_]*\s*=\s*)?(?:Microsoft\.Data\.SqlClient|Microsoft\.EntityFrameworkCore|Microsoft\.AspNetCore\.Authentication|System\.Threading\.RateLimiting|ServiceBroker\.Net\.Service)(?:\.[A-Za-z_][A-Za-z0-9_]*)*\s*;")]
    private static partial Regex ProhibitedClientUsingRegex();

    [GeneratedRegex(@"(?m)^\s*(?:global\s+)?using\s+(?:static\s+)?(?:[A-Za-z_][A-Za-z0-9_]*\s*=\s*)?(?:Microsoft\.AspNetCore|Grpc)(?:\.[A-Za-z_][A-Za-z0-9_]*)*\s*;")]
    private static partial Regex ProhibitedBrokerUsingRegex();

    [GeneratedRegex(@"(?m)^\s*(?:global\s+)?using\s+(?:static\s+)?(?:[A-Za-z_][A-Za-z0-9_]*\s*=\s*)?(?:ServiceBroker\.Net\.Service\.(?:Broker|Persistence|Grpc|Security)|Grpc|Microsoft\.Data\.SqlClient)(?:\.[A-Za-z_][A-Za-z0-9_]*)*\s*;")]
    private static partial Regex ProhibitedWebUiUsingRegex();

    [GeneratedRegex(@"(?m)^\s*namespace\s+[A-Za-z_][A-Za-z0-9_.]*\s*(?:\r?\n\s*)?\{")]
    private static partial Regex BlockScopedNamespaceRegex();

    [GeneratedRegex(@"(?m)^\s*namespace\s+([A-Za-z_][A-Za-z0-9_.]*)\s*;")]
    private static partial Regex FileScopedNamespaceRegex();

    [GeneratedRegex(@"(?m)^\s*(?:(?:public|internal|private|protected|file|static|sealed|abstract|readonly|partial|ref|unsafe|new)\s+)*(?:class|interface|struct|record(?:\s+(?:class|struct))?|enum|delegate)\s+[A-Za-z_]")]
    private static partial Regex TopLevelTypeDeclarationRegex();

    [GeneratedRegex(@"^\s*(?:(?:public|internal|private|protected|file|static|sealed|abstract|readonly|partial|ref|unsafe|new)\s+)*(?:class|interface|struct|record(?:\s+(?:class|struct))?|enum|delegate)\s+([A-Za-z_][A-Za-z0-9_]*)")]
    private static partial Regex TopLevelTypeNameRegex();

    private static int CountTopLevelTypes(string cleanedSource)
    {
        int braceDepth = 0;
        int count = 0;
        string[] lines = cleanedSource.Split('\n');
        var typeNames = new HashSet<string>(StringComparer.Ordinal);
        Regex nameRegex = TopLevelTypeNameRegex();

        foreach (string line in lines)
        {
            if (braceDepth == 0)
            {
                Match match = nameRegex.Match(line);
                if (match.Success && typeNames.Add(match.Groups[1].Value))
                {
                    count++;
                }
            }

            foreach (char c in line)
            {
                if (c == '{')
                {
                    braceDepth++;
                }
                else if (c == '}')
                {
                    braceDepth = Math.Max(0, braceDepth - 1);
                }
            }
        }

        return count;
    }

    private static string StripCommentsAndStrings(string source)
    {
        var sb = new StringBuilder(source.Length);
        int i = 0;

        while (i < source.Length)
        {
            char c = source[i];
            char next = i + 1 < source.Length ? source[i + 1] : '\0';

            if (c == '/' && next == '/')
            {
                i += 2;
                while (i < source.Length && source[i] != '\n')
                {
                    i++;
                }

                continue;
            }

            if (c == '/' && next == '*')
            {
                i += 2;
                while (i < source.Length)
                {
                    if (source[i] == '\n')
                    {
                        sb.Append('\n');
                    }

                    if (source[i] == '*' && i + 1 < source.Length && source[i + 1] == '/')
                    {
                        i += 2;
                        break;
                    }

                    i++;
                }

                continue;
            }

            if (c == '@' && next == '"')
            {
                i += 2;
                while (i < source.Length)
                {
                    if (source[i] == '\n')
                    {
                        sb.Append('\n');
                    }

                    if (source[i] == '"')
                    {
                        if (i + 1 < source.Length && source[i + 1] == '"')
                        {
                            i += 2;
                            continue;
                        }

                        i++;
                        break;
                    }

                    i++;
                }

                continue;
            }

            if (c == '"')
            {
                int quoteCount = 0;
                while (i + quoteCount < source.Length && source[i + quoteCount] == '"')
                {
                    quoteCount++;
                }

                if (quoteCount >= 3)
                {
                    i += quoteCount;
                    while (i < source.Length)
                    {
                        if (source[i] == '\n')
                        {
                            sb.Append('\n');
                            i++;
                            continue;
                        }

                        if (source[i] == '"')
                        {
                            int closeCount = 0;
                            while (i + closeCount < source.Length && source[i + closeCount] == '"')
                            {
                                closeCount++;
                            }

                            if (closeCount >= quoteCount)
                            {
                                i += quoteCount;
                                break;
                            }

                            i += closeCount;
                            continue;
                        }

                        i++;
                    }

                    continue;
                }

                i++;
                while (i < source.Length)
                {
                    if (source[i] == '\\' && i + 1 < source.Length)
                    {
                        i += 2;
                        continue;
                    }

                    if (source[i] == '"')
                    {
                        i++;
                        break;
                    }

                    i++;
                }

                continue;
            }

            if (c == '\'')
            {
                i++;
                while (i < source.Length)
                {
                    if (source[i] == '\\' && i + 1 < source.Length)
                    {
                        i += 2;
                        continue;
                    }

                    if (source[i] == '\'')
                    {
                        i++;
                        break;
                    }

                    i++;
                }

                continue;
            }

            sb.Append(c);
            i++;
        }

        return sb.ToString();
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
