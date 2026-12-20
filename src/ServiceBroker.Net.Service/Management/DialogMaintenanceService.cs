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
    private readonly ITopologyStateProvider _topologyStateProvider;
    private readonly IBrokerTransactionFactory _transactionFactory;
    private readonly IDialogMaintenanceStore _maintenanceStore;
    private readonly IDialogPool _dialogPool;
    private readonly ManagementOptions _options;
    private readonly ILogger<DialogMaintenanceService>? _logger;

    /// <summary>
    /// Initializes a new instance of the <see cref="DialogMaintenanceService"/> class.
    /// </summary>
    public DialogMaintenanceService(
        ITopologyStateProvider topologyStateProvider,
        IBrokerTransactionFactory transactionFactory,
        IDialogMaintenanceStore maintenanceStore,
        IDialogPool dialogPool,
        IOptions<ManagementOptions>? options = null,
        ILogger<DialogMaintenanceService>? logger = null)
    {
        ArgumentNullException.ThrowIfNull(topologyStateProvider);
        ArgumentNullException.ThrowIfNull(transactionFactory);
        ArgumentNullException.ThrowIfNull(maintenanceStore);
        ArgumentNullException.ThrowIfNull(dialogPool);

        _topologyStateProvider = topologyStateProvider;
        _transactionFactory = transactionFactory;
        _maintenanceStore = maintenanceStore;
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
        ITopologyModel model = _topologyStateProvider.CurrentModel;
        string servicePrefix = $"{model.ServicePrefix}/";

        await using IBrokerTransactionContext txContext = await _transactionFactory
            .BeginTransactionAsync(cancellationToken)
            .ConfigureAwait(false);

        IReadOnlyList<Guid> cleanedHandles;
        try
        {
            cleanedHandles = await _maintenanceStore
                .CleanupStaleDialogsAsync(
                    txContext,
                    model.SchemaName,
                    servicePrefix,
                    request.OlderThanMinutes,
                    maxDialogs,
                    cancellationToken)
                .ConfigureAwait(false);

            foreach (Guid handle in cleanedHandles)
            {
                await _dialogPool
                    .InvalidateHandleAsync(model.SchemaName, handle, txContext, cancellationToken)
                    .ConfigureAwait(false);
            }

            await txContext.CommitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            await txContext.SafeRollbackAsync().ConfigureAwait(false);
            throw;
        }

        if (_logger is not null && cleanedHandles.Count > 0)
        {
            LogAdministrativeDialogCleanup(_logger, cleanedHandles.Count, request.OlderThanMinutes);
        }

        return new CleanupDialogsResponse(cleanedHandles.Count, request.OlderThanMinutes);
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.AdministrativeDialogCleanupExecuted,
        EventName = "AdministrativeDialogCleanupExecuted",
        Level = LogLevel.Warning,
        Message = "Administrative END CONVERSATION WITH CLEANUP terminated {CleanedUpCount} orphaned dialog(s) older than {OlderThanMinutes} minute(s).")]
    private static partial void LogAdministrativeDialogCleanup(ILogger logger, int cleanedUpCount, int olderThanMinutes);
}
