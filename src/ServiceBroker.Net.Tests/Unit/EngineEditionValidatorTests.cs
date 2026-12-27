using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service.Topology;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Verifies <c>UT-08</c>, <c>FR-006</c>, and <c>NFR-016</c>: SQL Server <c>EngineEdition</c> allowlist and fail-fast rejection.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class EngineEditionValidatorTests
{
    [TestMethod]
    [DataRow(EngineEditionValidator.StandardEdition)]
    [DataRow(EngineEditionValidator.EnterpriseOrDeveloperEdition)]
    [DataRow(EngineEditionValidator.ExpressOrLocalDbEdition)]
    [DataRow(EngineEditionValidator.AzureSqlManagedInstanceEdition)]
    public void SupportedEngineEditionsAreAccepted(int engineEdition)
    {
        Assert.IsTrue(EngineEditionValidator.IsSupported(engineEdition));
        EngineEditionValidator.Validate(engineEdition, "OrdersDb");
    }

    [TestMethod]
    public void ExpressEditionLogsInformationalDevelopmentScopeMessage()
    {
        var logger = new CapturingLogger();

        EngineEditionValidator.Validate(EngineEditionValidator.ExpressOrLocalDbEdition, "DevDb", logger);

        Assert.AreEqual(1, logger.Messages.Count);
        StringAssert.Contains(logger.Messages[0], "EngineEdition = 4", StringComparison.Ordinal);
        StringAssert.Contains(logger.Messages[0], "DevDb", StringComparison.Ordinal);
    }

    [TestMethod]
    [DataRow(EngineEditionValidator.AzureSqlDatabaseEdition, "Azure SQL Database")]
    [DataRow(EngineEditionValidator.AzureSynapseEdition, "Azure Synapse")]
    [DataRow(EngineEditionValidator.AzureSqlEdgeEdition, "Azure SQL Edge")]
    [DataRow(EngineEditionValidator.MicrosoftFabricEdition, "Microsoft Fabric")]
    [DataRow(99, "Unsupported SQL engine")]
    public void UnsupportedEngineEditionsFailFastWithDescriptiveException(int engineEdition, string expectedSnippet)
    {
        Assert.IsFalse(EngineEditionValidator.IsSupported(engineEdition));

        ServiceBrokerUnsupportedEngineException ex = Assert.ThrowsExactly<ServiceBrokerUnsupportedEngineException>(
            () => EngineEditionValidator.Validate(engineEdition, "CloudDb"));

        Assert.AreEqual(engineEdition, ex.EngineEdition);
        StringAssert.Contains(ex.Message, expectedSnippet, StringComparison.Ordinal);
        StringAssert.Contains(ex.Message, "CloudDb", StringComparison.Ordinal);
        StringAssert.Contains(ex.Message, "2022/2025", StringComparison.Ordinal);
        Assert.IsFalse(ex.Message.Contains("2019", StringComparison.Ordinal));
    }

    [TestMethod]
    [DataRow(EngineEditionValidator.StandardEdition)]
    [DataRow(EngineEditionValidator.EnterpriseOrDeveloperEdition)]
    [DataRow(EngineEditionValidator.ExpressOrLocalDbEdition)]
    public void SqlServer2019ProductMajorVersion15IsRejectedOnOnPremEditions(int engineEdition)
    {
        ServiceBrokerUnsupportedEngineException ex = Assert.ThrowsExactly<ServiceBrokerUnsupportedEngineException>(
            () => EngineEditionValidator.Validate(
                engineEdition,
                "LegacyDb",
                productMajorVersion: 15,
                compatibilityLevel: 160));

        Assert.AreEqual(engineEdition, ex.EngineEdition);
        StringAssert.Contains(ex.Message, "15", StringComparison.Ordinal);
        StringAssert.Contains(ex.Message, "LegacyDb", StringComparison.Ordinal);
        StringAssert.Contains(ex.Message, "2022/2025", StringComparison.Ordinal);
    }

    [TestMethod]
    [DataRow(EngineEditionValidator.StandardEdition, 16, 160)]
    [DataRow(EngineEditionValidator.EnterpriseOrDeveloperEdition, 16, 160)]
    [DataRow(EngineEditionValidator.ExpressOrLocalDbEdition, 16, 160)]
    [DataRow(EngineEditionValidator.StandardEdition, 17, 170)]
    [DataRow(EngineEditionValidator.EnterpriseOrDeveloperEdition, 17, 170)]
    [DataRow(EngineEditionValidator.ExpressOrLocalDbEdition, 17, 160)]
    public void SqlServer2022And2025WithCompat160AreAccepted(
        int engineEdition,
        int productMajorVersion,
        int compatibilityLevel)
    {
        EngineEditionValidator.Validate(
            engineEdition,
            "ModernDb",
            productMajorVersion,
            compatibilityLevel);
    }

    [TestMethod]
    public void AzureSqlManagedInstanceWithProductMajorVersion12AndCompat160IsAccepted()
    {
        EngineEditionValidator.Validate(
            EngineEditionValidator.AzureSqlManagedInstanceEdition,
            "ManagedInstanceDb",
            productMajorVersion: 12,
            compatibilityLevel: 160);
    }

    [TestMethod]
    [DataRow(EngineEditionValidator.StandardEdition, 16)]
    [DataRow(EngineEditionValidator.EnterpriseOrDeveloperEdition, 16)]
    [DataRow(EngineEditionValidator.ExpressOrLocalDbEdition, 16)]
    [DataRow(EngineEditionValidator.AzureSqlManagedInstanceEdition, 12)]
    public void DatabaseCompatibilityLevelBelow160IsRejectedAcrossAllSupportedEditions(
        int engineEdition,
        int productMajorVersion)
    {
        ServiceBrokerUnsupportedEngineException ex = Assert.ThrowsExactly<ServiceBrokerUnsupportedEngineException>(
            () => EngineEditionValidator.Validate(
                engineEdition,
                "CompatDb",
                productMajorVersion,
                compatibilityLevel: 150));

        Assert.AreEqual(engineEdition, ex.EngineEdition);
        StringAssert.Contains(ex.Message, "150", StringComparison.Ordinal);
        StringAssert.Contains(ex.Message, "ALTER DATABASE [CompatDb] SET COMPATIBILITY_LEVEL = 160;", StringComparison.Ordinal);
    }

    [TestMethod]
    public void DatabaseCompatibilityLevelBelow160EscapesClosingBracketInDatabaseName()
    {
        ServiceBrokerUnsupportedEngineException ex = Assert.ThrowsExactly<ServiceBrokerUnsupportedEngineException>(
            () => EngineEditionValidator.Validate(
                EngineEditionValidator.StandardEdition,
                "Compat]Db",
                productMajorVersion: 16,
                compatibilityLevel: 150));

        StringAssert.Contains(ex.Message, "ALTER DATABASE [Compat]]Db] SET COMPATIBILITY_LEVEL = 160;", StringComparison.Ordinal);
    }

    private sealed class CapturingLogger : ILogger
    {
        public List<string> Messages { get; } = [];

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            Messages.Add(formatter(state, exception));
        }
    }
}
