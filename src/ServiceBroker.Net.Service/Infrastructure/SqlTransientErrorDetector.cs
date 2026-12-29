using System.ComponentModel;
using System.Security.Authentication;
using System.Security.Cryptography;
using Microsoft.Data.SqlClient;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;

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

    /// <summary>Neutral client-facing message returned over gRPC when SQL Server is unavailable (never leaks DB, login, or host names).</summary>
    public const string SqlUnavailableClientMessage = "SQL Server backend is temporarily unavailable. Retry shortly.";

    private const byte FatalConnectionErrorClass = 20;
    private const double DeadlockMinBackoffMs = 50.0;
    private const double DeadlockBackoffJitterRangeMs = 450.0;
    private const int MaxBackoffExponent = 20;
    private const int MaxTlsInnerReasonLength = 256;
    private const string TruncationSuffix = "...";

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
    /// Returns <see langword="true"/> if <paramref name="exception"/> is a SQL Server exception
    /// (<see cref="SqlException"/> or <see cref="ISqlErrorCodeProvider"/>).
    /// </summary>
    public static bool IsSqlException(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);
        return exception is SqlException or ISqlErrorCodeProvider;
    }

    /// <summary>
    /// Attempts to extract the primary SQL Server error number from <paramref name="exception"/>.
    /// </summary>
    public static bool TryGetSqlErrorNumber(Exception exception, out int sqlErrorNumber)
    {
        ArgumentNullException.ThrowIfNull(exception);
        switch (exception)
        {
            case SqlException sqlEx:
                sqlErrorNumber = sqlEx.Number;
                return true;
            case ISqlErrorCodeProvider errorProvider:
                sqlErrorNumber = errorProvider.SqlErrorNumber;
                return true;
            default:
                sqlErrorNumber = 0;
                return false;
        }
    }

    /// <summary>
    /// Returns <see langword="true"/> if <paramref name="exception"/> indicates a SQL Server object or DMV permission denial
    /// (<c>229</c>, <c>297</c>, <c>300</c>).
    /// </summary>
    public static bool IsPermissionDenied(Exception exception) =>
        MatchesSqlErrorNumber(exception, IsPermissionDeniedErrorNumber);

    /// <summary>
    /// Returns <see langword="true"/> if <paramref name="exception"/> indicates a SQL Server object or DMV permission denial
    /// (<c>229</c>, <c>297</c>, <c>300</c>).
    /// </summary>
    public static bool IsPermissionDenied(SqlException exception) =>
        MatchesSqlErrorNumber(exception, IsPermissionDeniedErrorNumber);

    /// <summary>
    /// Returns <see langword="true"/> if <paramref name="exception"/> indicates a
    /// closed, errored, or unknown Service Broker conversation handle.
    /// </summary>
    public static bool IsDialogStateError(Exception exception) =>
        MatchesSqlErrorNumber(exception, IsDialogStateError);

    /// <summary>
    /// Returns <see langword="true"/> if <paramref name="exception"/> indicates a closed, errored, or unknown
    /// Service Broker conversation handle.
    /// </summary>
    public static bool IsDialogStateError(SqlException exception) =>
        MatchesSqlErrorNumber(exception, IsDialogStateError);

    /// <summary>
    /// Returns <see langword="true"/> if <paramref name="sqlErrorNumber"/> represents a transient connectivity,
    /// failover, Availability Group, or deadlock condition eligible for backoff recovery (<c>SPEC-08</c> Section 7.1).
    /// </summary>
    public static bool IsTransientErrorNumber(int sqlErrorNumber) =>
        sqlErrorNumber switch
        {
            // Connection / network / DNS / failover / throttling / killed session (Windows & Linux socket codes)
            -2 or -1 or 0 or 2 or 20 or 40 or 53 or 64 or 121 or 233 or 258 or 596
                or 1225 or 1231 or 1232
                or 10051 or 10053 or 10054 or 10060 or 10061 or 10064 or 10065
                or 11001 or 11002 or 11004
                or SqlErrorNumbers.ServerInScriptUpgradeMode
                or 40197 or 40501 or 40613 or 49918 or 49919 or 49920 => true,
            // Availability Group / database recovery / read-only transition
            921 or 924 or 926 or 952 or 3906 or 40540 or 40544 => true,
            // Deadlock victim
            DeadlockErrorNumber => true,
            _ => false,
        };

    /// <summary>
    /// Returns <see langword="true"/> if <paramref name="sqlErrorNumber"/> is an ambiguous login/open-database error
    /// (<c>4060</c>, <c>4064</c>, <c>18456</c>) that may occur briefly while SQL Server is starting up or permanently due to misconfiguration.
    /// </summary>
    public static bool IsAmbiguousLoginErrorNumber(int sqlErrorNumber) =>
        sqlErrorNumber is SqlErrorNumbers.CannotOpenDatabase
            or SqlErrorNumbers.CannotOpenUserDefaultDatabase
            or SqlErrorNumbers.LoginFailed;

    /// <summary>
    /// Returns <see langword="true"/> if <paramref name="exception"/> is an ambiguous login/open-database error.
    /// </summary>
    public static bool IsAmbiguousLoginError(Exception exception) =>
        MatchesSqlErrorNumber(exception, IsAmbiguousLoginErrorNumber);

    /// <summary>
    /// Returns <see langword="true"/> if <paramref name="exception"/> is an ambiguous login/open-database error.
    /// </summary>
    public static bool IsAmbiguousLoginError(SqlException exception) =>
        MatchesSqlErrorNumber(exception, IsAmbiguousLoginErrorNumber);

    /// <summary>
    /// Returns <see langword="true"/> if <paramref name="sqlErrorNumber"/> is an SSPI/Schannel or CryptoAPI
    /// TLS/certificate validation error (for example untrusted root <c>-2146893019</c>, wrong principal <c>-2146893022</c>,
    /// or expired certificate <c>-2146893016</c>).
    /// </summary>
    public static bool IsCertificateOrTlsErrorNumber(int sqlErrorNumber) =>
        sqlErrorNumber is SqlErrorNumbers.SspiUnsupportedFunction
            or SqlErrorNumbers.SspiNoCredentials
            or SqlErrorNumbers.SspiWrongPrincipal
            or SqlErrorNumbers.SspiUntrustedRoot
            or SqlErrorNumbers.SspiIllegalMessage
            or SqlErrorNumbers.SspiCertUnknown
            or SqlErrorNumbers.SspiCertExpired
            or SqlErrorNumbers.SspiAlgorithmMismatch
            or SqlErrorNumbers.CertExpired
            or SqlErrorNumbers.CertUntrustedRoot
            or SqlErrorNumbers.CertChaining
            or SqlErrorNumbers.CertRevoked
            or SqlErrorNumbers.CertCnNoMatch
            or SqlErrorNumbers.CertWrongUsage;

    /// <summary>
    /// Returns <see langword="true"/> if <paramref name="exception"/> indicates a TLS handshake or certificate validation error.
    /// </summary>
    public static bool IsCertificateOrTlsError(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);
        if (MatchesSqlErrorNumber(exception, IsCertificateOrTlsErrorNumber))
        {
            return true;
        }

        for (Exception? current = exception; current is not null; current = current.InnerException)
        {
            if (current is AuthenticationException or CryptographicException)
            {
                return true;
            }

            if (current is Win32Exception win32 && IsCertificateOrTlsErrorNumber(win32.NativeErrorCode))
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Returns <see langword="true"/> if <paramref name="exception"/> indicates a TLS handshake or certificate validation error.
    /// </summary>
    public static bool IsCertificateOrTlsError(SqlException exception) =>
        IsCertificateOrTlsError((Exception)exception);

    /// <summary>
    /// Returns <see langword="true"/> if <paramref name="exception"/> represents a transient SQL error.
    /// </summary>
    public static bool IsTransient(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);
        // TLS/certificate errors also report Class 20; check them BEFORE the fatal-class fallback so they stay bounded.
        if (IsCertificateOrTlsError(exception))
        {
            return false;
        }

        if (exception is SqlException sqlEx && HasFatalConnectionClass(sqlEx))
        {
            return true;
        }

        return MatchesSqlErrorNumber(exception, IsTransientErrorNumber);
    }

    /// <summary>
    /// Returns <see langword="true"/> if <paramref name="exception"/> represents a transient SQL error.
    /// </summary>
    public static bool IsTransient(SqlException exception)
    {
        ArgumentNullException.ThrowIfNull(exception);
        if (IsCertificateOrTlsError(exception))
        {
            return false;
        }

        return HasFatalConnectionClass(exception) || MatchesSqlErrorNumber(exception, IsTransientErrorNumber);
    }

    /// <summary>
    /// Classifies a startup SQL/initialization exception into permanent failure, indefinite transient connection retry,
    /// or bounded ambiguous-login/TLS retry.
    /// </summary>
    public static SqlStartupErrorCategory ClassifyStartupError(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);

        if (exception is ServiceBrokerConfigurationException
            or TopologyValidationException
            or IncompatibleSchemaVersionException
            or ServiceBrokerNotEnabledException
            or ServiceBrokerUnsupportedEngineException)
        {
            return SqlStartupErrorCategory.Permanent;
        }

        // Check ambiguous login and TLS/certificate errors before IsTransient so they are always bounded by SqlStartupLoginRetryTimeout.
        if (IsAmbiguousLoginError(exception) || IsCertificateOrTlsError(exception))
        {
            return SqlStartupErrorCategory.AmbiguousLogin;
        }

        if (exception is (InvalidOperationException and not ObjectDisposedException) || IsTransient(exception))
        {
            return SqlStartupErrorCategory.TransientConnection;
        }

        return SqlStartupErrorCategory.Permanent;
    }

    /// <summary>
    /// Produces a concise, credential-scrubbed single-line summary of <paramref name="exception"/> without stack traces.
    /// For TLS and certificate errors, appends the scrubbed, bounded inner exception reason when available.
    /// </summary>
    public static string FormatSafeSummary(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);
        string scrubbed = SanitizeSummaryText(exception.Message);
        string baseSummary = TryGetSqlErrorNumber(exception, out int sqlErrorNumber)
            ? $"SQL error {sqlErrorNumber}: {scrubbed}"
            : $"{exception.GetType().Name}: {scrubbed}";

        if (IsCertificateOrTlsError(exception)
            && TryExtractCertificateOrTlsInnerDetail(exception, scrubbed) is { } innerSummary)
        {
            return $"{baseSummary} ({innerSummary})";
        }

        return baseSummary;
    }

    private static string SanitizeSummaryText(string message) =>
        SensitiveDataRedactor.ScrubSecrets(message)
            .Replace('\r', ' ')
            .Replace('\n', ' ')
            .Trim();

    private static string? TryExtractCertificateOrTlsInnerDetail(Exception exception, string outerScrubbed)
    {
        Exception? candidate = null;
        for (Exception? current = exception.InnerException; current is not null; current = current.InnerException)
        {
            if (string.IsNullOrWhiteSpace(current.Message))
            {
                continue;
            }

            if (current is AuthenticationException or CryptographicException
                || (current is Win32Exception win32 && IsCertificateOrTlsErrorNumber(win32.NativeErrorCode)))
            {
                candidate = current;
                break;
            }
        }

        if (candidate is null)
        {
            for (Exception? current = exception.InnerException; current is not null; current = current.InnerException)
            {
                if (!string.IsNullOrWhiteSpace(current.Message))
                {
                    candidate = current;
                    break;
                }
            }
        }

        if (candidate is null)
        {
            return null;
        }

        string detail = SanitizeSummaryText(candidate.Message);
        if (detail.Length == 0 || outerScrubbed.Contains(detail, StringComparison.OrdinalIgnoreCase))
        {
            return null;
        }

        if (detail.Length > MaxTlsInnerReasonLength)
        {
            detail = string.Concat(detail.AsSpan(0, MaxTlsInnerReasonLength - TruncationSuffix.Length), TruncationSuffix);
        }

        return $"{candidate.GetType().Name}: {detail}";
    }

    /// <summary>
    /// Returns <see langword="true"/> if <paramref name="exception"/> is a SQL deadlock victim (<c>1205</c>).
    /// </summary>
    public static bool IsDeadlock(Exception exception) =>
        MatchesSqlErrorNumber(exception, static errorNumber => errorNumber == DeadlockErrorNumber);

    /// <summary>
    /// Returns <see langword="true"/> if <paramref name="exception"/> is a SQL deadlock victim (<c>1205</c>).
    /// </summary>
    public static bool IsDeadlock(SqlException exception) =>
        MatchesSqlErrorNumber(exception, static errorNumber => errorNumber == DeadlockErrorNumber);

    /// <summary>
    /// Returns <see langword="true"/> if <paramref name="exception"/> indicates a disabled Service Broker queue (<c>9617</c>).
    /// </summary>
    public static bool IsQueueDisabled(Exception exception) =>
        MatchesSqlErrorNumber(exception, static errorNumber => errorNumber == QueueDisabledErrorNumber);

    /// <summary>
    /// Returns <see langword="true"/> if <paramref name="exception"/> indicates a missing SQL object (<c>208</c>).
    /// </summary>
    public static bool IsInvalidObjectName(Exception exception) =>
        MatchesSqlErrorNumber(exception, static errorNumber => errorNumber == SqlErrorNumbers.InvalidObjectName);

    /// <summary>
    /// Returns <see langword="true"/> when <paramref name="exception"/> indicates a broken or transient SQL transport failure
    /// (not a deadlock) where clearing the <see cref="SqlConnection"/> pool prevents recycling poisoned connections.
    /// </summary>
    /// <param name="exception">The exception observed during SQL execution.</param>
    /// <returns><see langword="true"/> if the connection pool should be cleared; otherwise <see langword="false"/>.</returns>
    public static bool ShouldClearConnectionPool(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);
        return (IsTransient(exception) && !IsDeadlock(exception))
            || IsAmbiguousLoginError(exception)
            || IsCertificateOrTlsError(exception);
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

    private static bool MatchesSqlErrorNumber(Exception exception, Func<int, bool> predicate)
    {
        ArgumentNullException.ThrowIfNull(exception);
        return exception switch
        {
            SqlException sqlEx => MatchesSqlErrorNumber(sqlEx, predicate),
            ISqlErrorCodeProvider errorProvider => predicate(errorProvider.SqlErrorNumber),
            _ => false,
        };
    }

    private static bool MatchesSqlErrorNumber(SqlException exception, Func<int, bool> predicate)
    {
        ArgumentNullException.ThrowIfNull(exception);
        if (predicate(exception.Number))
        {
            return true;
        }

        foreach (SqlError error in exception.Errors)
        {
            if (predicate(error.Number))
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasFatalConnectionClass(SqlException exception)
    {
        if (exception.Class >= FatalConnectionErrorClass)
        {
            return true;
        }

        foreach (SqlError error in exception.Errors)
        {
            if (error.Class >= FatalConnectionErrorClass)
            {
                return true;
            }
        }

        return false;
    }
}
