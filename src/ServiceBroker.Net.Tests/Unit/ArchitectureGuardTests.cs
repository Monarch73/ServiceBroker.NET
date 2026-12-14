using System.Reflection;
using System.Text;
using System.Text.RegularExpressions;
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
    public void ClientDefaultsExposeExpectedBaselineValues()
    {
        Assert.AreEqual(new Uri("http://localhost:5001"), ServiceBrokerClientDefaults.DefaultServiceAddress);
        Assert.AreEqual(4 * 1024 * 1024, ServiceBrokerClientDefaults.DefaultMaxMessageSizeBytes);
    }

    [TestMethod]
    public void RuntimeMessagingPathsContainZeroWithCleanupOutsideAdministrativeCleanup()
    {
        // SPEC-11 §5 item 5 & ADR-003: WITH CLEANUP must NEVER appear in Client or Service messaging runtime paths;
        // the sole permitted SQL execution is DialogMaintenanceService.CleanupOrphanedDialogsAsync.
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
                    if (string.Equals(fileName, "DialogMaintenanceService.cs", StringComparison.Ordinal))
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
            $"Found prohibited non-comment 'WITH CLEANUP' outside DialogMaintenanceService.cs: {string.Join(", ", violations)}");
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

    [GeneratedRegex(@"(?m)^\s*namespace\s+[A-Za-z_][A-Za-z0-9_.]*\s*(?:\r?\n\s*)?\{")]
    private static partial Regex BlockScopedNamespaceRegex();

    [GeneratedRegex(@"(?m)^\s*namespace\s+[A-Za-z_][A-Za-z0-9_.]*\s*;")]
    private static partial Regex FileScopedNamespaceRegex();

    [GeneratedRegex(@"(?m)^\s*(?:(?:public|internal|private|protected|file|static|sealed|abstract|readonly|partial|ref|unsafe|new)\s+)*(?:class|interface|struct|record(?:\s+(?:class|struct))?|enum|delegate)\s+[A-Za-z_]")]
    private static partial Regex TopLevelTypeDeclarationRegex();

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
