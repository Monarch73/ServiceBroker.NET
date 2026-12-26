namespace ServiceBroker.Net.Sagas.Diagnostics;

/// <summary>
/// Structured logging event identifiers reserved for the ServiceBroker.NET saga runtime (<c>9001</c>–<c>9010</c>).
/// </summary>
public static class SagaLogEventIds
{
    /// <summary>A new saga instance was created and started processing its initial event.</summary>
    public const int SagaCreated = 9001;

    /// <summary>A saga instance transitioned from one state to another.</summary>
    public const int SagaTransitioned = 9002;

    /// <summary>A saga instance reached its final state and was finalized (and optionally deleted).</summary>
    public const int SagaFinalized = 9003;

    /// <summary>A saga repository detected a concurrency conflict and scheduled a retry.</summary>
    public const int SagaConcurrencyConflict = 9004;

    /// <summary>An event targeted a saga instance that did not exist.</summary>
    public const int SagaInstanceNotFound = 9005;

    /// <summary>A scheduled message arrived with a stale or mismatched schedule token and was discarded.</summary>
    public const int SagaStaleScheduleIgnored = 9006;

    /// <summary>An event arrived in a state with no handler or ignore rule.</summary>
    public const int SagaUnhandledEvent = 9007;

    /// <summary>A saga scheduled a future timeout or follow-up message.</summary>
    public const int SagaScheduleCreated = 9008;

    /// <summary>A saga cancelled a previously scheduled message.</summary>
    public const int SagaScheduleCancelled = 9009;

    /// <summary>A saga activity pipeline failed with an unhandled exception.</summary>
    public const int SagaActivityFailed = 9010;
}
