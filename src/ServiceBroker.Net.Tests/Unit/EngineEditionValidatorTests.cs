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
