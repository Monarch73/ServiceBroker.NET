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
    public static void Validate(int engineEdition, string databaseName, ILogger? logger = null)
    {
        if (engineEdition == ExpressOrLocalDbEdition)
        {
            if (logger is not null)
            {
                LogExpressEditionWarning(logger, databaseName);
            }

            return;
        }

        if (IsSupported(engineEdition))
        {
            return;
        }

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
            "ServiceBroker.NET requires SQL Server 2019/2022/2025 (Windows/Linux) or Azure SQL Managed Instance (EngineEdition 2, 3, 4, or 8).");
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.ExpressEditionNotice,
        Level = LogLevel.Information,
        Message = "Connected to SQL Server Express / LocalDB (EngineEdition = 4) for database '{DatabaseName}'. Supported for single-database development/testing; cross-instance Express-to-Express Service Broker routing is not supported.")]
    private static partial void LogExpressEditionWarning(ILogger logger, string databaseName);
}
