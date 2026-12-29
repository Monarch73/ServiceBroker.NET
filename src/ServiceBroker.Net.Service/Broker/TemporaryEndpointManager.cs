using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Security;
using ServiceBroker.Net.Service.Topology;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Coordinates registration, capacity enforcement, ownership checks, lease renewal,
/// and 6-step teardown of temporary per-instance fan-out endpoints.
/// </summary>
internal sealed partial class TemporaryEndpointManager : ITemporaryEndpointManager
{
    private readonly ITopologyStateProvider _topologyStateProvider;
    private readonly ITemporaryEndpointStore _store;
    private readonly ISubscriptionRegistry _subscriptionRegistry;
    private readonly IDialogPool _dialogPool;
    private readonly SqlServerTransportOptions _options;
    private readonly EndpointRoutingResolver _routingResolver;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger _logger;
    private readonly ConcurrentDictionary<string, CachedTemporaryEndpoint> _cache = new(StringComparer.OrdinalIgnoreCase);

    public TemporaryEndpointManager(
        ITopologyStateProvider topologyStateProvider,
        ITemporaryEndpointStore store,
        ISubscriptionRegistry subscriptionRegistry,
        IDialogPool dialogPool,
        IOptions<SqlServerTransportOptions> options,
        EndpointRoutingResolver? routingResolver = null,
        ILogger<TemporaryEndpointManager>? logger = null,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(topologyStateProvider);
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(subscriptionRegistry);
        ArgumentNullException.ThrowIfNull(dialogPool);
        ArgumentNullException.ThrowIfNull(options);

        _topologyStateProvider = topologyStateProvider;
        _store = store;
        _subscriptionRegistry = subscriptionRegistry;
        _dialogPool = dialogPool;
        _options = options.Value;
        _routingResolver = routingResolver ?? new EndpointRoutingResolver(options);
        _logger = logger ?? (ILogger)NullLogger<TemporaryEndpointManager>.Instance;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    public async Task<EndpointTopologyModel> RegisterAsync(
        string endpointName,
        string clientInstanceId,
        string applicationName,
        int orphanTtlSeconds,
        bool enableNativePoisonHandling,
        bool enableDeadLetterQueue,
        BrokerPrincipal? principal,
        CancellationToken cancellationToken = default)
    {
        string validEndpoint = SqlIdentifierValidator.ValidateEndpointName(endpointName);
        ValidateClientInstanceId(clientInstanceId);

        await _topologyStateProvider.InitializeAsync(cancellationToken).ConfigureAwait(false);
        ITopologyModel model = _topologyStateProvider.CurrentModel;

        EnsureNoDurableCollision(model, validEndpoint);
        EnsureTemporaryDdlAllowed(validEndpoint);

        string? ownerPrincipalId = ExtractPrincipalId(principal);
        int effectiveTtlSeconds = ClampTtlSeconds(orphanTtlSeconds);
        string safeAppName = string.IsNullOrWhiteSpace(applicationName) ? validEndpoint : applicationName;
        DateTimeOffset nowUtc = _timeProvider.GetUtcNow();
        DateTimeOffset expiresAtUtc = nowUtc.AddSeconds(effectiveTtlSeconds);

        string? deadLetterEndpoint = _routingResolver.Resolve(validEndpoint)?.DeadLetterEndpoint;
        EndpointTopologyModel endpointModel = TopologyModel.BuildTemporaryEndpointModel(
            model.ServicePrefix,
            validEndpoint,
            enableNativePoisonHandling,
            enableDeadLetterQueue,
            deadLetterEndpoint);

        var candidateRecord = new TemporaryEndpointRecord(
            EndpointName: endpointModel.EndpointName,
            QueueName: endpointModel.QueueName,
            ServiceName: endpointModel.ServiceUri,
            DeadLetterQueueName: endpointModel.HasDeadLetterQueue ? endpointModel.DeadLetterQueueName : null,
            DeadLetterServiceName: endpointModel.HasDeadLetterQueue ? endpointModel.DeadLetterServiceUri : null,
            OwnerInstanceId: clientInstanceId,
            OwnerPrincipalId: ownerPrincipalId,
            ApplicationName: safeAppName,
            OrphanTtlSeconds: effectiveTtlSeconds,
            State: (byte)TemporaryEndpointState.Active,
            CreatedAtUtc: nowUtc,
            LastHeartbeatUtc: nowUtc,
            ExpiresAtUtc: expiresAtUtc);

        TemporaryEndpointRegistrationResult registration = await _store
            .RegisterOrRenewAsync(model.SchemaName, candidateRecord, _options.MaxTemporaryEndpoints, cancellationToken)
            .ConfigureAwait(false);

        switch (registration.Outcome)
        {
            case TemporaryEndpointRegistrationOutcome.LimitExceeded:
                LogLimitReached(_logger, validEndpoint, _options.MaxTemporaryEndpoints);
                throw new TemporaryEndpointLimitExceededException(validEndpoint, _options.MaxTemporaryEndpoints);

            case TemporaryEndpointRegistrationOutcome.OwnershipConflict:
                TemporaryEndpointRecord? conflict = registration.Record;
                bool principalMismatch = conflict is not null
                    && !string.Equals(conflict.OwnerPrincipalId, ownerPrincipalId, StringComparison.Ordinal);
                LogOwnershipDenied(_logger, validEndpoint, clientInstanceId, ownerPrincipalId ?? "anonymous", "register");
                if (principalMismatch)
                {
                    throw new BrokerAuthorizationException(BrokerAuthorizer.GenericDeniedMessage);
                }

                throw new ServiceBrokerConfigurationException(
                    registration.ConflictDetail ?? $"Temporary endpoint '{validEndpoint}' is already owned by another active client instance.");

            case TemporaryEndpointRegistrationOutcome.DrainingConflict:
                throw new ServiceBrokerConfigurationException(
                    registration.ConflictDetail ?? $"Temporary endpoint '{validEndpoint}' is currently draining.");

            case TemporaryEndpointRegistrationOutcome.Created:
                try
                {
                    await _store
                        .ExecuteProvisioningStatementsAsync(model, endpointModel, cancellationToken)
                        .ConfigureAwait(false);
                }
                catch
                {
                    await CleanupAfterProvisioningFailureAsync(model.SchemaName, candidateRecord)
                        .ConfigureAwait(false);

                    throw;
                }

                CacheEndpoint(endpointModel, clientInstanceId, ownerPrincipalId, TimeSpan.FromSeconds(effectiveTtlSeconds));
                ServiceBrokerMetrics.RecordTemporaryEndpointCreated();
                ServiceBrokerMetrics.AdjustActiveTemporaryEndpoints(+1);
                LogRegistered(_logger, validEndpoint, clientInstanceId, effectiveTtlSeconds, enableDeadLetterQueue);
                return endpointModel;

            case TemporaryEndpointRegistrationOutcome.Renewed:
                TemporaryEndpointRecord renewedRecord = registration.Record ?? candidateRecord;
                bool effectivePoisonHandling = await _store
                    .TryReconcileQueuePoisonHandlingAsync(
                        model.SchemaName,
                        renewedRecord.QueueName,
                        enableNativePoisonHandling,
                        onDeferredAltered: updated => UpdateCachedPoisonHandling(validEndpoint, updated),
                        cancellationToken)
                    .ConfigureAwait(false);
                if (renewedRecord.HasDeadLetterQueue)
                {
                    await _store
                        .TryReconcileQueuePoisonHandlingAsync(
                            model.SchemaName,
                            renewedRecord.DeadLetterQueueName!,
                            expectedEnabled: true,
                            onDeferredAltered: null,
                            cancellationToken)
                        .ConfigureAwait(false);
                }

                EndpointTopologyModel renewedModel = BuildModelFromRecord(
                    renewedRecord,
                    effectivePoisonHandling);
                CacheEndpoint(
                    renewedModel,
                    renewedRecord.OwnerInstanceId,
                    renewedRecord.OwnerPrincipalId,
                    TimeSpan.FromSeconds(renewedRecord.OrphanTtlSeconds));
                LogRegistered(_logger, validEndpoint, clientInstanceId, renewedRecord.OrphanTtlSeconds, renewedModel.HasDeadLetterQueue);
                return renewedModel;

            default:
                throw new ServiceBrokerConfigurationException($"Unexpected temporary endpoint registration outcome '{registration.Outcome}'.");
        }
    }

    public async Task<(bool Unregistered, bool DeferredDrop)> UnregisterAsync(
        string endpointName,
        string clientInstanceId,
        BrokerPrincipal? principal,
        CancellationToken cancellationToken = default)
    {
        string validEndpoint = SqlIdentifierValidator.ValidateEndpointName(endpointName);
        ValidateClientInstanceId(clientInstanceId);

        await _topologyStateProvider.InitializeAsync(cancellationToken).ConfigureAwait(false);
        string schemaName = _topologyStateProvider.CurrentModel.SchemaName;

        TemporaryEndpointRecord? record = await _store
            .GetByNameAsync(schemaName, validEndpoint, cancellationToken)
            .ConfigureAwait(false);

        if (record is null)
        {
            _cache.TryRemove(validEndpoint, out _);
            return (Unregistered: false, DeferredDrop: false);
        }

        string? callerPrincipalId = ExtractPrincipalId(principal);
        if (!IsOwner(record, clientInstanceId, callerPrincipalId))
        {
            LogOwnershipDenied(_logger, validEndpoint, clientInstanceId, callerPrincipalId ?? "anonymous", "unregister");
            throw new BrokerAuthorizationException(BrokerAuthorizer.GenericDeniedMessage);
        }

        bool dropped = await TeardownAsync(
            schemaName,
            record,
            ServiceBrokerDiagnostics.TemporaryTeardownReasons.Unregistered,
            cancellationToken).ConfigureAwait(false);

        return (Unregistered: true, DeferredDrop: !dropped);
    }

    public async Task<(EndpointTopologyModel Endpoint, TimeSpan OrphanTtl)?> TryResolveActiveEndpointAsync(
        string endpointName,
        string clientInstanceId,
        BrokerPrincipal? principal,
        CancellationToken cancellationToken = default)
    {
        string validEndpoint = SqlIdentifierValidator.ValidateEndpointName(endpointName);
        string? callerPrincipalId = ExtractPrincipalId(principal);

        if (_cache.TryGetValue(validEndpoint, out CachedTemporaryEndpoint? cached))
        {
            if (!IsOwner(cached.OwnerInstanceId, cached.OwnerPrincipalId, clientInstanceId, callerPrincipalId))
            {
                LogOwnershipDenied(_logger, validEndpoint, clientInstanceId, callerPrincipalId ?? "anonymous", "consume");
                throw new BrokerAuthorizationException(BrokerAuthorizer.GenericDeniedMessage);
            }

            return (cached.Endpoint, cached.OrphanTtl);
        }

        await _topologyStateProvider.InitializeAsync(cancellationToken).ConfigureAwait(false);
        ITopologyModel model = _topologyStateProvider.CurrentModel;

        TemporaryEndpointRecord? record = await _store
            .GetByNameAsync(model.SchemaName, validEndpoint, cancellationToken)
            .ConfigureAwait(false);

        if (record is null || record.IsDraining)
        {
            _cache.TryRemove(validEndpoint, out _);
            return null;
        }

        if (!IsOwner(record, clientInstanceId, callerPrincipalId))
        {
            LogOwnershipDenied(_logger, validEndpoint, clientInstanceId, callerPrincipalId ?? "anonymous", "consume");
            throw new BrokerAuthorizationException(BrokerAuthorizer.GenericDeniedMessage);
        }

        bool actualPoisonHandling = await _store
            .TryGetQueuePoisonHandlingAsync(model.SchemaName, record.QueueName, cancellationToken)
            .ConfigureAwait(false) ?? false;
        EndpointTopologyModel endpointModel = BuildModelFromRecord(record, actualPoisonHandling);
        TimeSpan orphanTtl = TimeSpan.FromSeconds(ClampTtlSeconds(record.OrphanTtlSeconds));
        CacheEndpoint(endpointModel, record.OwnerInstanceId, record.OwnerPrincipalId, orphanTtl);
        return (endpointModel, orphanTtl);
    }

    public Task<bool> RenewLeaseAsync(
        string endpointName,
        string clientInstanceId,
        BrokerPrincipal? principal,
        TimeSpan orphanTtl,
        CancellationToken cancellationToken = default)
    {
        string validEndpoint = SqlIdentifierValidator.ValidateEndpointName(endpointName);
        string schemaName = _topologyStateProvider.CurrentModel.SchemaName;
        string? ownerPrincipalId = ExtractPrincipalId(principal);
        TimeSpan clampedTtl = TimeSpan.FromSeconds(ClampTtlSeconds((int)Math.Ceiling(orphanTtl.TotalSeconds)));
        DateTimeOffset nowUtc = _timeProvider.GetUtcNow();
        return _store.TryRenewLeaseAsync(
            schemaName,
            validEndpoint,
            clientInstanceId,
            ownerPrincipalId,
            nowUtc,
            nowUtc.Add(clampedTtl),
            cancellationToken);
    }

    public async Task<int> ReapExpiredAndDrainingAsync(CancellationToken cancellationToken = default)
    {
        await _topologyStateProvider.InitializeAsync(cancellationToken).ConfigureAwait(false);
        string schemaName = _topologyStateProvider.CurrentModel.SchemaName;
        DateTimeOffset nowUtc = _timeProvider.GetUtcNow();

        IReadOnlyList<TemporaryEndpointRecord> candidates = await _store
            .ListExpiredOrDrainingAsync(schemaName, nowUtc, cancellationToken)
            .ConfigureAwait(false);

        int reapedCount = 0;
        foreach (TemporaryEndpointRecord candidate in candidates)
        {
            cancellationToken.ThrowIfCancellationRequested();
            bool dropped = await TeardownAsync(
                schemaName,
                candidate,
                ServiceBrokerDiagnostics.TemporaryTeardownReasons.Reaped,
                cancellationToken).ConfigureAwait(false);

            if (dropped)
            {
                reapedCount++;
            }
        }

        return reapedCount;
    }

    private async Task<bool> TeardownAsync(
        string schemaName,
        TemporaryEndpointRecord record,
        string teardownReason,
        CancellationToken cancellationToken)
    {
        // Step 1: Mark Draining and evict from in-memory temporary cache.
        await _store.MarkDrainingAsync(schemaName, record.EndpointName, cancellationToken).ConfigureAwait(false);
        _cache.TryRemove(record.EndpointName, out _);

        // Step 2: Delete subscriptions for subscriber service and invalidate local cache immediately.
        await _subscriptionRegistry
            .DeleteSubscriptionsForServiceAsync(schemaName, record.ServiceName, cancellationToken)
            .ConfigureAwait(false);

        // Step 3: Retire pooled initiator dialogs targeting primary (and optional DLQ) service.
        await _dialogPool
            .RetireTargetServiceAsync(schemaName, record.ServiceName, cancellationToken)
            .ConfigureAwait(false);

        if (record.HasDeadLetterQueue)
        {
            await _dialogPool
                .RetireTargetServiceAsync(schemaName, record.DeadLetterServiceName!, cancellationToken)
                .ConfigureAwait(false);
        }

        // Step 4: Drain queued messages and end remaining conversations with standard END CONVERSATION.
        await _store
            .DrainAndEndConversationsAsync(schemaName, record, cancellationToken)
            .ConfigureAwait(false);

        // Step 5: Attempt lock-timeout-bounded drop of temporary SQL objects.
        bool dropped = await _store
            .TryDropObjectsAsync(schemaName, record, cancellationToken)
            .ConfigureAwait(false);

        // Step 6: Delete tracking row on success, or leave Draining for reaper retry on lock contention.
        if (dropped)
        {
            bool deleted = await _store
                .DeleteAsync(schemaName, record.EndpointName, cancellationToken)
                .ConfigureAwait(false);

            if (deleted)
            {
                ServiceBrokerMetrics.AdjustActiveTemporaryEndpoints(-1);
            }

            ServiceBrokerMetrics.RecordTemporaryEndpointRemoved(teardownReason);
            if (string.Equals(teardownReason, ServiceBrokerDiagnostics.TemporaryTeardownReasons.Unregistered, StringComparison.Ordinal))
            {
                LogUnregistered(_logger, record.EndpointName, record.OwnerInstanceId);
            }
            else
            {
                LogOrphanReaped(_logger, record.EndpointName, record.OwnerInstanceId, record.ExpiresAtUtc);
            }

            return true;
        }

        ServiceBrokerMetrics.RecordTemporaryEndpointReapDeferred();
        LogDropDeferred(_logger, record.EndpointName, teardownReason);
        return false;
    }

    private void EnsureTemporaryDdlAllowed(string endpointName)
    {
        if (_options.ProvisioningMode is ProvisioningMode.ValidateOnly or ProvisioningMode.None
            && !_options.AllowTemporaryEndpointDdl)
        {
            LogDdlRejected(_logger, endpointName, _options.ProvisioningMode);
            throw new TopologyValidationException(
                $"Temporary endpoint '{endpointName}' cannot be provisioned while ProvisioningMode is '{_options.ProvisioningMode}' and AllowTemporaryEndpointDdl is false. Set SqlServer:AllowTemporaryEndpointDdl = true to permit ephemeral queue DDL.",
                [endpointName]);
        }
    }

    private static void EnsureNoDurableCollision(ITopologyModel model, string endpointName)
    {
        for (int i = 0; i < model.Endpoints.Count; i++)
        {
            if (string.Equals(model.Endpoints[i].EndpointName, endpointName, StringComparison.OrdinalIgnoreCase))
            {
                throw new ServiceBrokerConfigurationException(
                    $"Temporary endpoint '{endpointName}' collides with an existing durable endpoint.");
            }
        }
    }

    private int ClampTtlSeconds(int requestedSeconds)
    {
        int raw = requestedSeconds <= 0
            ? ServiceBrokerServiceDefaults.DefaultTemporaryEndpointTtlSeconds
            : requestedSeconds;
        int maxSeconds = Math.Max(
            ServiceBrokerServiceDefaults.MinTemporaryEndpointTtlSeconds,
            (int)_options.MaxTemporaryEndpointTtl.TotalSeconds);
        return Math.Clamp(raw, ServiceBrokerServiceDefaults.MinTemporaryEndpointTtlSeconds, maxSeconds);
    }

    private EndpointTopologyModel BuildModelFromRecord(
        TemporaryEndpointRecord record,
        bool enableNativePoisonMessageHandling)
    {
        string? deadLetterEndpoint = _routingResolver.Resolve(record.EndpointName)?.DeadLetterEndpoint;
        return new EndpointTopologyModel(
            EndpointName: record.EndpointName,
            QueueName: record.QueueName,
            ServiceUri: record.ServiceName,
            DeadLetterQueueName: record.DeadLetterQueueName ?? string.Empty,
            DeadLetterServiceUri: record.DeadLetterServiceName ?? string.Empty,
            EnableNativePoisonMessageHandling: enableNativePoisonMessageHandling,
            DeadLetterEndpoint: deadLetterEndpoint,
            IsTemporary: true,
            HasDeadLetterQueue: record.HasDeadLetterQueue);
    }

    private void CacheEndpoint(
        EndpointTopologyModel endpoint,
        string ownerInstanceId,
        string? ownerPrincipalId,
        TimeSpan orphanTtl) =>
        _cache[endpoint.EndpointName] = new CachedTemporaryEndpoint(endpoint, ownerInstanceId, ownerPrincipalId, orphanTtl);

    private void UpdateCachedPoisonHandling(string endpointName, bool updatedValue)
    {
        if (_cache.TryGetValue(endpointName, out CachedTemporaryEndpoint? existing)
            && existing.Endpoint.EnableNativePoisonMessageHandling != updatedValue)
        {
            var updated = existing with
            {
                Endpoint = existing.Endpoint with { EnableNativePoisonMessageHandling = updatedValue },
            };
            _cache.TryUpdate(endpointName, updated, existing);
        }
    }

    private async Task CleanupAfterProvisioningFailureAsync(string schemaName, TemporaryEndpointRecord record)
    {
        bool dropped = false;
        try
        {
            dropped = await _store
                .TryDropObjectsAsync(schemaName, record, CancellationToken.None)
                .ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // Fall through to mark Draining so TemporaryEndpointReaperWorker retries cleanup.
        }

        try
        {
            if (dropped)
            {
                await _store.DeleteAsync(schemaName, record.EndpointName, CancellationToken.None).ConfigureAwait(false);
            }
            else
            {
                await _store.MarkDrainingAsync(schemaName, record.EndpointName, CancellationToken.None).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // Best-effort cleanup of tracking row when DDL fails; preserve original provisioning exception.
        }
    }

    private static void ValidateClientInstanceId(string clientInstanceId)
    {
        if (string.IsNullOrWhiteSpace(clientInstanceId))
        {
            throw new ServiceBrokerConfigurationException("ClientInstanceId must not be null, empty, or whitespace.");
        }
    }

    private static string? ExtractPrincipalId(BrokerPrincipal? principal) =>
        principal?.IsAuthenticated == true ? principal.PrincipalId : null;

    private static bool IsOwner(TemporaryEndpointRecord record, string clientInstanceId, string? callerPrincipalId) =>
        IsOwner(record.OwnerInstanceId, record.OwnerPrincipalId, clientInstanceId, callerPrincipalId);

    private static bool IsOwner(
        string ownerInstanceId,
        string? ownerPrincipalId,
        string callerInstanceId,
        string? callerPrincipalId) =>
        string.Equals(ownerInstanceId, callerInstanceId, StringComparison.Ordinal)
        && string.Equals(ownerPrincipalId, callerPrincipalId, StringComparison.Ordinal);

    private sealed record CachedTemporaryEndpoint(
        EndpointTopologyModel Endpoint,
        string OwnerInstanceId,
        string? OwnerPrincipalId,
        TimeSpan OrphanTtl);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.TemporaryEndpointRegistered,
        EventName = "TemporaryEndpointRegistered",
        Level = LogLevel.Information,
        Message = "Temporary endpoint '{EndpointName}' registered for client '{ClientInstanceId}' (TTL={OrphanTtlSeconds}s, DLQ={EnableDeadLetterQueue}).")]
    private static partial void LogRegistered(ILogger logger, string endpointName, string clientInstanceId, int orphanTtlSeconds, bool enableDeadLetterQueue);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.TemporaryEndpointUnregistered,
        EventName = "TemporaryEndpointUnregistered",
        Level = LogLevel.Information,
        Message = "Temporary endpoint '{EndpointName}' unregistered and dropped for client '{ClientInstanceId}'.")]
    private static partial void LogUnregistered(ILogger logger, string endpointName, string clientInstanceId);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.TemporaryEndpointDropDeferred,
        EventName = "TemporaryEndpointDropDeferred",
        Level = LogLevel.Warning,
        Message = "Deferred SQL drop for temporary endpoint '{EndpointName}' (Reason={TeardownReason}); row remains Draining for reaper retry.")]
    private static partial void LogDropDeferred(ILogger logger, string endpointName, string teardownReason);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.TemporaryEndpointOrphanReaped,
        EventName = "TemporaryEndpointOrphanReaped",
        Level = LogLevel.Information,
        Message = "Reaped orphaned temporary endpoint '{EndpointName}' owned by '{OwnerInstanceId}' (ExpiredAtUtc={ExpiresAtUtc:O}).")]
    private static partial void LogOrphanReaped(ILogger logger, string endpointName, string ownerInstanceId, DateTimeOffset expiresAtUtc);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.TemporaryEndpointOwnershipDenied,
        EventName = "TemporaryEndpointOwnershipDenied",
        Level = LogLevel.Warning,
        Message = "Denied '{Operation}' on temporary endpoint '{EndpointName}' for client '{ClientInstanceId}' (principal '{PrincipalId}'): ownership mismatch.")]
    private static partial void LogOwnershipDenied(ILogger logger, string endpointName, string clientInstanceId, string principalId, string operation);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.TemporaryEndpointLimitReached,
        EventName = "TemporaryEndpointLimitReached",
        Level = LogLevel.Warning,
        Message = "Rejected temporary endpoint '{EndpointName}': broker reached MaxTemporaryEndpoints limit ({MaxTemporaryEndpoints}).")]
    private static partial void LogLimitReached(ILogger logger, string endpointName, int maxTemporaryEndpoints);

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.TemporaryEndpointDdlRejected,
        EventName = "TemporaryEndpointDdlRejected",
        Level = LogLevel.Warning,
        Message = "Rejected temporary endpoint '{EndpointName}' provisioning because ProvisioningMode is '{ProvisioningMode}' and AllowTemporaryEndpointDdl is false.")]
    private static partial void LogDdlRejected(ILogger logger, string endpointName, ProvisioningMode provisioningMode);
}
