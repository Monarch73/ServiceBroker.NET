namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Outcome of an atomic <see cref="ITemporaryEndpointStore.RegisterOrRenewAsync"/> call.
/// </summary>
public enum TemporaryEndpointRegistrationOutcome
{
    /// <summary>A new temporary endpoint row was inserted in <c>Active</c> state.</summary>
    Created,

    /// <summary>An existing active row owned by the same caller was renewed idempotently.</summary>
    Renewed,

    /// <summary>Creating a new row would exceed the configured <c>MaxTemporaryEndpoints</c> cap.</summary>
    LimitExceeded,

    /// <summary>An existing row is owned by a different principal or client instance.</summary>
    OwnershipConflict,

    /// <summary>An existing row is currently in <c>Draining</c> state awaiting drop completion.</summary>
    DrainingConflict,
}
