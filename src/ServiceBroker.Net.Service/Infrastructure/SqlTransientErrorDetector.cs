using Microsoft.Data.SqlClient;

namespace ServiceBroker.Net.Service.Infrastructure;

/// <summary>
/// Classifies SQL Server error codes for transient outage recovery, deadlocks, and closed/errored dialog handles
/// (<c>SPEC-08</c> Section 7.1, <c>ADR-003</c>, <c>FR-024</c>).
/// </summary>
public static class SqlTransientErrorDetector
{
    /// <summary>SQL Server deadlock victim error number.</summary>
    public const int DeadlockErrorNumber = SqlErrorNumbers.DeadlockVictim;

    /// <summary>SQL Server queue disabled error number (<c>FR-039</c>).</summary>
    public const int QueueDisabledErrorNumber = SqlErrorNumbers.QueueDisabled;

    private const double DeadlockMinBackoffMs = 50.0;
    private const double DeadlockBackoffJitterRangeMs = 450.0;
    private const int MaxBackoffExponent = 20;

    /// <summary>
    /// Returns <see langword="true"/> if <paramref name="sqlErrorNumber"/> indicates a closed, errored, or unknown
    /// Service Broker conversation handle (<c>8426</c>, <c>8429</c>, <c>8462</c>; <c>ADR-003</c>).
    /// </summary>
    public static bool IsDialogStateError(int sqlErrorNumber) =>
        sqlErrorNumber is SqlErrorNumbers.DialogClosed
            or SqlErrorNumbers.DialogErrored
            or SqlErrorNumbers.DialogNotFound;

    /// <summary>
    /// Returns <see langword="true"/> if <paramref name="sqlErrorNumber"/> indicates a SQL Server object or DMV permission denial
    /// (<c>229</c>, <c>297</c>, <c>300</c>).
    /// </summary>
    public static bool IsPermissionDeniedErrorNumber(int sqlErrorNumber) =>
        sqlErrorNumber is SqlErrorNumbers.UserPermissionDenied
            or SqlErrorNumbers.ViewStatePermissionDenied
            or SqlErrorNumbers.ObjectPermissionDenied;

    /// <summary>
    /// Returns <see langword="true"/> if <paramref name="exception"/> indicates a SQL Server object or DMV permission denial
    /// (<c>229</c>, <c>297</c>, <c>300</c>).
    /// </summary>
    public static bool IsPermissionDenied(SqlException exception)
    {
        ArgumentNullException.ThrowIfNull(exception);
        if (IsPermissionDeniedErrorNumber(exception.Number))
        {
            return true;
        }

        foreach (SqlError error in exception.Errors)
        {
            if (IsPermissionDeniedErrorNumber(error.Number))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Returns <see langword="true"/> if <paramref name="exception"/> is a <see cref="SqlException"/> indicating a
    /// closed, errored, or unknown Service Broker conversation handle.
    /// </summary>
    public static bool IsDialogStateError(Exception exception) =>
        exception is SqlException sqlEx && IsDialogStateError(sqlEx);

    /// <summary>
    /// Returns <see langword="true"/> if <paramref name="exception"/> indicates a closed, errored, or unknown
    /// Service Broker conversation handle.
    /// </summary>
    public static bool IsDialogStateError(SqlException exception)
    {
        ArgumentNullException.ThrowIfNull(exception);
        if (IsDialogStateError(exception.Number))
        {
            return true;
        }

        foreach (SqlError error in exception.Errors)
        {
            if (IsDialogStateError(error.Number))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Returns <see langword="true"/> if <paramref name="sqlErrorNumber"/> represents a transient connectivity,
    /// failover, Availability Group, or deadlock condition eligible for backoff recovery (<c>SPEC-08</c> Section 7.1).
    /// </summary>
    public static bool IsTransientErrorNumber(int sqlErrorNumber) =>
        sqlErrorNumber switch
        {
            // Connection / network / failover / throttling / killed session
            -2 or -1 or 0 or 2 or 20 or 53 or 64 or 233 or 596 or 10053 or 10054 or 10060
                or 40197 or 40501 or 40613 or 49918 or 49919 or 49920 => true,
            // Availability Group / database recovery / read-only transition
            921 or 924 or 926 or 952 or 3906 or 40540 or 40544 => true,
            // Deadlock victim
            DeadlockErrorNumber => true,
            _ => false,
        };

    /// <summary>
    /// Returns <see langword="true"/> if <paramref name="exception"/> represents a transient SQL error.
    /// </summary>
    public static bool IsTransient(SqlException exception)
    {
        ArgumentNullException.ThrowIfNull(exception);
        if (IsTransientErrorNumber(exception.Number))
        {
            return true;
        }

        foreach (SqlError error in exception.Errors)
        {
            if (IsTransientErrorNumber(error.Number))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Returns <see langword="true"/> if <paramref name="exception"/> is a SQL deadlock victim (<c>1205</c>).
    /// </summary>
    public static bool IsDeadlock(SqlException exception)
    {
        ArgumentNullException.ThrowIfNull(exception);
        if (exception.Number == DeadlockErrorNumber)
        {
            return true;
        }

        foreach (SqlError error in exception.Errors)
        {
            if (error.Number == DeadlockErrorNumber)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Returns <see langword="true"/> when <paramref name="exception"/> indicates a broken or transient SQL transport failure
    /// (not a deadlock) where clearing the <see cref="SqlConnection"/> pool prevents recycling poisoned connections.
    /// </summary>
    /// <param name="exception">The exception observed during SQL execution.</param>
    /// <returns><see langword="true"/> if the connection pool should be cleared; otherwise <see langword="false"/>.</returns>
    public static bool ShouldClearConnectionPool(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);
        return exception is SqlException sqlEx && IsTransient(sqlEx) && !IsDeadlock(sqlEx);
    }

    /// <summary>
    /// Computes an exponential backoff delay with jitter bounded within <paramref name="minDelay"/> .. <paramref name="maxDelay"/>
    /// (or short <c>50ms..500ms</c> backoff for SQL deadlocks per <c>SPEC-08</c> Section 7.1).
    /// </summary>
    /// <param name="attempt">Zero-based consecutive failure attempt count.</param>
    /// <param name="minDelay">Minimum base delay (default 500 ms).</param>
    /// <param name="maxDelay">Maximum capped delay (default 30 s).</param>
    /// <param name="isDeadlock">Whether the error is a SQL deadlock (<c>1205</c>).</param>
    /// <param name="randomSample">Optional deterministic random sample in <c>[0.0, 1.0)</c> for unit testing.</param>
    /// <returns>The jittered backoff duration.</returns>
    public static TimeSpan ComputeBackoffDelay(
        int attempt,
        TimeSpan minDelay,
        TimeSpan maxDelay,
        bool isDeadlock = false,
        double? randomSample = null)
    {
        double sample = randomSample ?? Random.Shared.NextDouble();
        sample = Math.Clamp(sample, 0.0, 1.0);

        if (isDeadlock)
        {
            double deadlockMs = DeadlockMinBackoffMs + (sample * DeadlockBackoffJitterRangeMs);
            return TimeSpan.FromMilliseconds(deadlockMs);
        }

        double minMs = Math.Max(1.0, minDelay.TotalMilliseconds);
        double maxMs = Math.Max(minMs, maxDelay.TotalMilliseconds);
        int clampedAttempt = Math.Clamp(attempt, 0, MaxBackoffExponent);
        double ceilingMs = Math.Min(maxMs, minMs * Math.Pow(2.0, clampedAttempt));
        double halfFloorMs = Math.Min(minMs, ceilingMs);
        double jitteredMs = halfFloorMs + (sample * Math.Max(0.0, ceilingMs - halfFloorMs));
        return TimeSpan.FromMilliseconds(jitteredMs);
    }
}
