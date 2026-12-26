namespace ServiceBroker.Net.Sagas;

/// <summary>
/// Specifies the concurrency control strategy used by a durable saga repository when concurrent
/// events target the same saga instance.
/// </summary>
public enum SagaConcurrencyMode
{
    /// <summary>
    /// Uses optimistic concurrency tokens with bounded jittered retries on conflict.
    /// </summary>
    Optimistic = 0,

    /// <summary>
    /// Acquires a database row lock before executing saga behavior (falling back to optimistic
    /// versioning on providers without native row-locking support).
    /// </summary>
    Pessimistic = 1,
}
