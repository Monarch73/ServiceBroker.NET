namespace ServiceBroker.Net.Sagas.Diagnostics;

/// <summary>
/// Canonical message header names emitted and inspected by the ServiceBroker.NET saga runtime.
/// </summary>
public static class SagaHeaders
{
    /// <summary>
    /// Header carrying the pre-allocated UUIDv7 schedule token identifier for stale-timeout verification.
    /// </summary>
    public const string ScheduleTokenId = "x-sb-saga-schedule-token";
}
