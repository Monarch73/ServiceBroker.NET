using System.Data;
using System.Globalization;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Management;

/// <summary>
/// Gated administrative cleanup service for stale orphaned SQL Server Service Broker dialogs
/// (<c>ADR-003</c>, <c>ADR-012</c>, <c>FR-049</c>).
/// </summary>
public sealed partial class DialogMaintenanceService
{
    private const int MaxDialogLifetimeSeconds = int.MaxValue;
    private const int DefaultLifetimeDetectionHorizonYears = 50;
    private const string SqlMinValidSecurityTimestamp = "1900-01-02";
    private const string SqlMaxDateTimeLiteral = "9999-12-31";

    private readonly ITopologyStateProvider _topologyStateProvider;
    private readonly ISqlConnectionFactory _connectionFactory;
    private readonly IDialogPool _dialogPool;
    private readonly ManagementOptions _options;
    private readonly ILogger<DialogMaintenanceService>? _logger;

    /// <summary>
    /// Initializes a new instance of the <see cref="DialogMaintenanceService"/> class.
    /// </summary>
    public DialogMaintenanceService(
        ITopologyStateProvider topologyStateProvider,
        ISqlConnectionFactory connectionFactory,
        IDialogPool dialogPool,
        IOptions<ManagementOptions>? options = null,
        ILogger<DialogMaintenanceService>? logger = null)
    {
        ArgumentNullException.ThrowIfNull(topologyStateProvider);
        ArgumentNullException.ThrowIfNull(connectionFactory);
        ArgumentNullException.ThrowIfNull(dialogPool);

        _topologyStateProvider = topologyStateProvider;
        _connectionFactory = connectionFactory;
        _dialogPool = dialogPool;
        _options = options?.Value ?? new ManagementOptions();
        _logger = logger;
    }

    /// <summary>Gets the active <see cref="ManagementOptions"/>.</summary>
    public ManagementOptions Options => _options;

    /// <summary>
    /// Explicitly gated administrative cleanup of stale orphaned Service Broker dialogs (<c>ADR-003</c>, <c>ADR-012</c>, <c>FR-049</c>).
    /// This is the SOLE administrative operation permitted to execute <c>END CONVERSATION WITH CLEANUP</c>, and ONLY when
    /// <see cref="ManagementOptions.ReadOnlyMode"/> is <see langword="false"/>,
    /// <see cref="ManagementOptions.AllowAdministrativeDialogCleanup"/> is <see langword="true"/>,
    /// <see cref="CleanupDialogsRequest.ConfirmForce"/> is <see langword="true"/>, and
    /// <see cref="CleanupDialogsRequest.OlderThanMinutes"/> is strictly greater than zero.
    /// </summary>
    public async Task<CleanupDialogsResponse> CleanupOrphanedDialogsAsync(
        CleanupDialogsRequest? request,
        CancellationToken cancellationToken = default)
    {
        ManagementGuard.EnsureWriteAllowed(_options, "administrative dialog cleanup");

        if (!_options.AllowAdministrativeDialogCleanup)
        {
            throw new ManagementOperationForbiddenException(
                "Administrative dialog cleanup is disabled. Enable ManagementOptions.AllowAdministrativeDialogCleanup = true to opt in (ADR-012).");
        }

        if (request is null || !request.ConfirmForce)
        {
            throw new ManagementOperationValidationException(
                "Administrative dialog cleanup requires explicit double-confirmation (confirmForce = true).");
        }

        if (request.OlderThanMinutes <= 0)
        {
            throw new ManagementOperationValidationException(
                "olderThanMinutes must be strictly greater than 0.");
        }

        int maxDialogs = Math.Clamp(request.MaxDialogs, 1, _options.MaxDialogCleanupCount);
        TopologyModel model = _topologyStateProvider.CurrentModel;
        string servicePrefix = $"{model.ServicePrefix}/";
        string dialogPoolTable = SqlIdentifierValidator.FormatSchemaQualifiedObject(
            model.SchemaName,
            TopologyModel.DialogPoolTableName);
        var staleHandles = new List<Guid>();

        await using SqlConnection connection = await _connectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);
        await using var transaction = (SqlTransaction)await connection
            .BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken)
            .ConfigureAwait(false);

        string selectStaleDialogsSql = string.Create(
            CultureInfo.InvariantCulture,
            $"""
             SELECT TOP (@maxDialogs) ce.conversation_handle
             FROM sys.conversation_endpoints AS ce
             LEFT JOIN {dialogPoolTable} AS dp ON dp.[ConversationHandle] = ce.conversation_handle
             WHERE LEFT(ce.far_service, LEN(@servicePrefix)) = @servicePrefix
               AND ce.state IN ('ER', 'DI', 'DO')
               AND (
                   (dp.[ConversationHandle] IS NOT NULL AND dp.[CreatedAtUtc] < DATEADD(MINUTE, -@olderThanMinutes, SYSUTCDATETIME()))
                   OR (dp.[ConversationHandle] IS NULL AND (
                       (ce.security_timestamp > CAST('{SqlMinValidSecurityTimestamp}' AS DATETIME) AND ce.security_timestamp < DATEADD(MINUTE, -@olderThanMinutes, SYSUTCDATETIME()))
                       OR ce.lifetime < DATEADD(MINUTE, -@olderThanMinutes, SYSUTCDATETIME())
                       OR (CASE WHEN ce.lifetime > DATEADD(YEAR, {DefaultLifetimeDetectionHorizonYears}, SYSUTCDATETIME()) THEN DATEADD(SECOND, -{MaxDialogLifetimeSeconds}, ce.lifetime) ELSE CAST('{SqlMaxDateTimeLiteral}' AS DATETIME) END) < DATEADD(MINUTE, -@olderThanMinutes, SYSUTCDATETIME())
                   ))
               );
             """);

        await using (var selectCmd = new SqlCommand(
            selectStaleDialogsSql,
            connection,
            transaction))
        {
            selectCmd.Parameters.Add(new SqlParameter("@maxDialogs", SqlDbType.Int) { Value = maxDialogs });
            selectCmd.Parameters.Add(new SqlParameter("@servicePrefix", SqlDbType.NVarChar, 256) { Value = servicePrefix });
            selectCmd.Parameters.Add(new SqlParameter("@olderThanMinutes", SqlDbType.Int) { Value = request.OlderThanMinutes });

            await using SqlDataReader reader = await selectCmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                staleHandles.Add(reader.GetGuid(0));
            }
        }

        int cleaned = 0;
        var cleanedHandles = new List<Guid>(staleHandles.Count);
        foreach (Guid handle in staleHandles)
        {
            // Explicitly gated administrative recovery ONLY (ADR-003, ADR-012; never called from automated messaging runtime)
            try
            {
                await using var cleanupCmd = new SqlCommand("END CONVERSATION @handle WITH CLEANUP;", connection, transaction);
                cleanupCmd.Parameters.Add(new SqlParameter("@handle", SqlDbType.UniqueIdentifier) { Value = handle });
                await cleanupCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                cleanedHandles.Add(handle);
                cleaned++;
            }
            catch (SqlException ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))
            {
                // Dialog already closed/cleaned concurrently before cleanup executed.
            }
        }

        SqlBrokerTransactionContext txContext = SqlBrokerTransactionContext.Wrap(connection, transaction);
        foreach (Guid handle in cleanedHandles)
        {
            await _dialogPool
                .InvalidateHandleAsync(model.SchemaName, handle, txContext, cancellationToken)
                .ConfigureAwait(false);
        }

        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);

        if (_logger is not null && cleaned > 0)
        {
            LogAdministrativeDialogCleanup(_logger, cleaned, request.OlderThanMinutes);
        }

        return new CleanupDialogsResponse(cleaned, request.OlderThanMinutes);
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.AdministrativeDialogCleanupExecuted,
        EventName = "AdministrativeDialogCleanupExecuted",
        Level = LogLevel.Warning,
        Message = "Administrative END CONVERSATION WITH CLEANUP terminated {CleanedUpCount} orphaned dialog(s) older than {OlderThanMinutes} minute(s).")]
    private static partial void LogAdministrativeDialogCleanup(ILogger logger, int cleanedUpCount, int olderThanMinutes);
}
