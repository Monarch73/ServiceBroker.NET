namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Lifecycle state persisted in <c>[sb].[TemporaryEndpoints].[State]</c>.
/// </summary>
internal enum TemporaryEndpointState : byte
{
    /// <summary>Endpoint is active and accepting subscriptions, deliveries, and lease renewals.</summary>
    Active = 0,

    /// <summary>Endpoint is draining and awaiting final SQL service/queue drop.</summary>
    Draining = 1,
}
