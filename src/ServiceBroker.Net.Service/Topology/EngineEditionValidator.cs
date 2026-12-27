using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Topology;

/// <summary>
/// Enforces SQL Server platform support boundaries based on <c>SERVERPROPERTY('EngineEdition')</c>
/// (<c>FR-006</c>, <c>NFR-016</c>, <c>SPEC-00</c> Section 5.2).
/// </summary>
public static partial class EngineEditionValidator
{
    /// <summary>SQL Server Standard edition (Windows/Linux).</summary>
    public const int StandardEdition = 2;

    /// <summary>SQL Server Enterprise / Developer / Evaluation edition (Windows/Linux).</summary>
    public const int EnterpriseOrDeveloperEdition = 3;

    /// <summary>SQL Server Express / LocalDB edition (development/single-database scope).</summary>
    public const int ExpressOrLocalDbEdition = 4;

    /// <summary>Azure SQL Database Single Database / Elastic Pool (unsupported — no native Service Broker).</summary>
    public const int AzureSqlDatabaseEdition = 5;

    /// <summary>Azure Synapse Analytics (unsupported).</summary>
    public const int AzureSynapseEdition = 6;

    /// <summary>Azure SQL Managed Instance (Tier 1 supported).</summary>
    public const int AzureSqlManagedInstanceEdition = 8;

    /// <summary>Azure SQL Edge (unsupported).</summary>
    public const int AzureSqlEdgeEdition = 9;

    /// <summary>Microsoft Fabric SQL Database (unsupported).</summary>
    public const int MicrosoftFabricEdition = 11;

    /// <summary>Minimum supported SQL Server product major version for on-prem/IaaS editions (SQL Server 2022).</summary>
    public const int MinimumProductMajorVersion = 16;

    /// <summary>Minimum supported database compatibility level across all supported editions (SQL Server 2022).</summary>
    public const int MinimumDatabaseCompatibilityLevel = 160;

    private const string SupportedBaselineMessage =
        "ServiceBroker.NET requires SQL Server 2022/2025 (Windows/Linux) or Azure SQL Managed Instance (EngineEdition 2, 3, 4, or 8; COMPATIBILITY_LEVEL >= 160).";

    /// <summary>
    /// Determines whether the specified SQL Server <c>EngineEdition</c> supports native SQL Server Service Broker.
    /// </summary>
    /// <param name="engineEdition">The integer returned by <c>SERVERPROPERTY('EngineEdition')</c>.</param>
    /// <returns><see langword="true"/> for editions 2, 3, 4, and 8; otherwise <see langword="false"/>.</returns>
    public static bool IsSupported(int engineEdition) =>
        engineEdition is StandardEdition
            or EnterpriseOrDeveloperEdition
            or ExpressOrLocalDbEdition
            or AzureSqlManagedInstanceEdition;

    /// <summary>
    /// Validates the reported SQL Server <c>EngineEdition</c>, failing fast on unsupported engines
    /// and logging a development-scope notice on SQL Server Express / LocalDB (<c>FR-006</c>).
    /// </summary>
    /// <param name="engineEdition">The integer returned by <c>SERVERPROPERTY('EngineEdition')</c>.</param>
    /// <param name="databaseName">The target database name for diagnostic messages.</param>
    /// <param name="logger">An optional logger for Express/LocalDB diagnostics.</param>
    /// <exception cref="ServiceBrokerUnsupportedEngineException">Thrown when <paramref name="engineEdition"/> is unsupported.</exception>
    public static void Validate(int engineEdition, string databaseName, ILogger? logger = null) =>
        Validate(engineEdition, databaseName, productMajorVersion: null, compatibilityLevel: null, logger);

    /// <summary>
    /// Validates the reported SQL Server <c>EngineEdition</c>, <c>ProductMajorVersion</c>, and database
    /// <c>compatibility_level</c>, failing fast on unsupported engines or pre-SQL Server 2022 baselines (<c>FR-006</c>).
    /// Azure SQL Managed Instance (<c>EngineEdition = 8</c>) is exempt from the <c>ProductMajorVersion &gt;= 16</c> check
    /// because its cloud engine reports <c>ProductMajorVersion = 12</c>, while <c>compatibility_level &gt;= 160</c> is enforced
    /// across all supported editions.
    /// </summary>
    /// <param name="engineEdition">The integer returned by <c>SERVERPROPERTY('EngineEdition')</c>.</param>
    /// <param name="databaseName">The target database name for diagnostic messages.</param>
    /// <param name="productMajorVersion">Optional integer returned by <c>SERVERPROPERTY('ProductMajorVersion')</c>.</param>
    /// <param name="compatibilityLevel">Optional integer returned by <c>sys.databases.compatibility_level</c>.</param>
    /// <param name="logger">An optional logger for Express/LocalDB diagnostics.</param>
    /// <exception cref="ServiceBrokerUnsupportedEngineException">
    /// Thrown when <paramref name="engineEdition"/>, <paramref name="productMajorVersion"/>, or <paramref name="compatibilityLevel"/> is unsupported.
    /// </exception>
    public static void Validate(
        int engineEdition,
        string databaseName,
        int? productMajorVersion,
        int? compatibilityLevel,
        ILogger? logger = null)
    {
        if (!IsSupported(engineEdition))
        {
            string engineLabel = engineEdition switch
            {
                AzureSqlDatabaseEdition => "Azure SQL Database (Single DB / Elastic Pool, EngineEdition = 5)",
                AzureSynapseEdition => "Azure Synapse Analytics (EngineEdition = 6)",
                AzureSqlEdgeEdition => "Azure SQL Edge (EngineEdition = 9)",
                MicrosoftFabricEdition => "Microsoft Fabric SQL Database (EngineEdition = 11)",
                _ => $"Unsupported SQL engine (EngineEdition = {engineEdition})",
            };

            throw new ServiceBrokerUnsupportedEngineException(
                engineEdition,
                $"{engineLabel} on database '{databaseName}' does not support native SQL Server Service Broker. " +
                SupportedBaselineMessage);
        }

        if (engineEdition != AzureSqlManagedInstanceEdition && productMajorVersion is < MinimumProductMajorVersion)
        {
            throw new ServiceBrokerUnsupportedEngineException(
                engineEdition,
                $"SQL Server major version {productMajorVersion.Value} on database '{databaseName}' is no longer supported. " +
                SupportedBaselineMessage);
        }

        if (compatibilityLevel is < MinimumDatabaseCompatibilityLevel)
        {
            string escapedDatabase = SqlIdentifierValidator.EscapeBracketIdentifier(databaseName);
            throw new ServiceBrokerUnsupportedEngineException(
                engineEdition,
                $"Database '{databaseName}' has COMPATIBILITY_LEVEL = {compatibilityLevel.Value}, which is below the minimum required level {MinimumDatabaseCompatibilityLevel}. " +
                $"{SupportedBaselineMessage} " +
                $"Run: ALTER DATABASE {escapedDatabase} SET COMPATIBILITY_LEVEL = {MinimumDatabaseCompatibilityLevel};");
        }

        if (engineEdition == ExpressOrLocalDbEdition && logger is not null)
        {
            LogExpressEditionWarning(logger, databaseName);
        }
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.ExpressEditionNotice,
        Level = LogLevel.Information,
        Message = "Connected to SQL Server Express / LocalDB (EngineEdition = 4) for database '{DatabaseName}'. Supported for single-database development/testing; cross-instance Express-to-Express Service Broker routing is not supported.")]
    private static partial void LogExpressEditionWarning(ILogger logger, string databaseName);
}
