namespace ServiceBroker.Net.Service.Infrastructure;

/// <summary>
/// Classifies exceptions observed during startup SQL Server connection and topology initialization.
/// </summary>
public enum SqlStartupErrorCategory
{
    /// <summary>Configuration, validation, schema, engine, or permission error; host must fail immediately.</summary>
    Permanent = 0,

    /// <summary>Network, socket, DNS, timeout, failover, or pool-exhaustion failure; retry indefinitely with backoff.</summary>
    TransientConnection = 1,

    /// <summary>Login/database-open failure (<c>4060</c>, <c>4064</c>, <c>18456</c>) that may be transient during SQL Server boot; retry only up to <c>SqlStartupLoginRetryTimeout</c>.</summary>
    AmbiguousLogin = 2,
}
