using ServiceBroker.Net.Management;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Read-only diagnostic counters and live stream snapshots for the Service Broker receive pipeline.
/// </summary>
public interface IReceiveEndpointDiagnostics
{
    /// <summary>Gets the current number of connected bidirectional gRPC <c>ConsumeStream</c> sessions.</summary>
    long ActiveStreamCount { get; }

    /// <summary>Gets the current number of active SQL Server <c>WAITFOR (RECEIVE)</c> workers.</summary>
    long ActiveSqlWorkerCount { get; }

    /// <summary>Gets the cumulative count of delivery lease extensions granted in response to client heartbeats (<c>FR-046</c>).</summary>
    long LeaseExtensionCount { get; }

    /// <summary>Gets the cumulative count of delivery leases that expired without settlement, triggering SQL rollback (<c>FR-046</c>).</summary>
    long LeaseExpirationCount { get; }

    /// <summary>Gets the cumulative count of poison messages quarantined directly to native DLQ (<c>FR-039</c>).</summary>
    long QuarantinedPoisonCount { get; }

    /// <summary>Gets the cumulative count of SQL error <c>9617</c> disabled-queue detections (<c>FR-039</c>).</summary>
    long QueueDisabledDetectionCount { get; }

    /// <summary>Gets the cumulative count of SQL <c>WAITFOR (RECEIVE)</c> round-trips executed across all workers.</summary>
    long TotalSqlReceiveRoundTrips { get; }

    /// <summary>
    /// Returns the cumulative number of non-empty SQL <c>RECEIVE</c> batches executed for <paramref name="endpointName"/>.
    /// </summary>
    /// <param name="endpointName">The logical endpoint name.</param>
    /// <returns>The cumulative non-empty batch count.</returns>
    long GetReceiveBatchCount(string endpointName);

    /// <summary>
    /// Returns <see langword="true"/> if <paramref name="endpointName"/> is currently flagged as disabled (<c>is_receive_enabled = 0</c>).
    /// </summary>
    /// <param name="endpointName">The logical endpoint name.</param>
    /// <returns><see langword="true"/> if the queue is flagged disabled; otherwise <see langword="false"/>.</returns>
    bool IsQueueDisabled(string endpointName);

    /// <summary>Returns a snapshot of endpoint names currently flagged as disabled (<c>is_receive_enabled = 0</c>).</summary>
    /// <returns>A read-only list of disabled endpoint names.</returns>
    IReadOnlyList<string> GetDisabledEndpoints();

    /// <summary>Returns a live snapshot of all currently connected gRPC <c>ConsumeStream</c> sessions (<c>FR-048</c>, <c>FR-049</c>).</summary>
    /// <returns>A read-only list of connected client stream descriptors.</returns>
    IReadOnlyList<ConnectedClientStreamDto> GetConnectedClients();
}
