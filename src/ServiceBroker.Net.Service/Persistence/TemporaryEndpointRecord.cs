namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Persisted tracking record representing a row in <c>[sb].[TemporaryEndpoints]</c>.
/// </summary>
/// <param name="EndpointName">Logical temporary endpoint slug.</param>
/// <param name="QueueName">Primary SQL queue name.</param>
/// <param name="ServiceName">Primary Service Broker service URI.</param>
/// <param name="DeadLetterQueueName">Optional paired DLQ queue name when enabled.</param>
/// <param name="DeadLetterServiceName">Optional paired DLQ service URI when enabled.</param>
/// <param name="OwnerInstanceId">Client instance identifier that owns this temporary endpoint.</param>
/// <param name="OwnerPrincipalId">Authenticated principal identifier that owns this temporary endpoint, or <see langword="null"/> when anonymous.</param>
/// <param name="ApplicationName">Client application name recorded for diagnostics.</param>
/// <param name="OrphanTtlSeconds">Server-clamped orphan TTL in seconds after disconnect.</param>
/// <param name="State">Persisted numeric state (<c>0 = Active</c>, <c>1 = Draining</c>).</param>
/// <param name="CreatedAtUtc">UTC timestamp when the record was created.</param>
/// <param name="LastHeartbeatUtc">UTC timestamp of the most recent registration or lease renewal.</param>
/// <param name="ExpiresAtUtc">UTC timestamp when the lease expires if not renewed.</param>
public sealed record TemporaryEndpointRecord(
    string EndpointName,
    string QueueName,
    string ServiceName,
    string? DeadLetterQueueName,
    string? DeadLetterServiceName,
    string OwnerInstanceId,
    string? OwnerPrincipalId,
    string ApplicationName,
    int OrphanTtlSeconds,
    byte State,
    DateTimeOffset CreatedAtUtc,
    DateTimeOffset LastHeartbeatUtc,
    DateTimeOffset ExpiresAtUtc)
{
    /// <summary>
    /// Gets a value indicating whether a paired native dead-letter queue is provisioned for this endpoint.
    /// </summary>
    public bool HasDeadLetterQueue =>
        !string.IsNullOrWhiteSpace(DeadLetterQueueName)
        && !string.IsNullOrWhiteSpace(DeadLetterServiceName);

    /// <summary>
    /// Gets a value indicating whether the endpoint is currently in the <c>Draining</c> state.
    /// </summary>
    public bool IsDraining => State == (byte)TemporaryEndpointState.Draining;
}
