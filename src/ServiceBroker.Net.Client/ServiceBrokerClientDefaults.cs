namespace ServiceBroker.Net.Client;

/// <summary>
/// Default configuration constants for <c>ServiceBroker.Net.Client</c>.
/// </summary>
public static class ServiceBrokerClientDefaults
{
    /// <summary>
    /// Default gRPC broker service address for local development.
    /// </summary>
    public static readonly Uri DefaultServiceAddress = new("http://localhost:5001");

    /// <summary>
    /// Default aggregate payload size limit in bytes for a single atomic batch RPC (16 MiB).
    /// </summary>
    public const int DefaultMaxBatchPayloadBytes = 16 * 1024 * 1024;

    /// <summary>
    /// Default Request/Response timeout (30 seconds).
    /// </summary>
    public static readonly TimeSpan DefaultRequestTimeout = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Default graceful shutdown drain timeout (30 seconds).
    /// </summary>
    public static readonly TimeSpan DefaultShutdownTimeout = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Default interval at which active consumers send delivery lease heartbeats (10 seconds).
    /// </summary>
    public static readonly TimeSpan DefaultDeliveryLeaseHeartbeatInterval = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Default minimum backoff delay when reconnecting to <c>ServiceBroker.Net.Service</c> (500 milliseconds).
    /// </summary>
    public static readonly TimeSpan DefaultReconnectMinDelay = TimeSpan.FromMilliseconds(500);

    /// <summary>
    /// Default maximum backoff delay when reconnecting to <c>ServiceBroker.Net.Service</c> (30 seconds).
    /// </summary>
    public static readonly TimeSpan DefaultReconnectMaxDelay = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Default logical application name when no entry assembly name is available.
    /// </summary>
    public const string DefaultApplicationName = "servicebroker-client";

    /// <summary>
    /// Default ASP.NET Core / Extensions health check registration name.
    /// </summary>
    public const string DefaultHealthCheckName = "servicebroker-client";

    /// <summary>
    /// Default concurrent consumer execution limit per receive endpoint.
    /// </summary>
    public const int DefaultConcurrencyLimit = 1;

    /// <summary>
    /// Default batch size requested per receive cycle on a receive endpoint.
    /// </summary>
    public const int DefaultReceiveBatchSize = 1;

    /// <summary>
    /// Default server receive wait timeout per receive cycle (5 seconds).
    /// </summary>
    public static readonly TimeSpan DefaultReceiveWaitTimeout = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Default consecutive rollback threshold before client-side poison quarantine (strictly below SQL Server's 5-rollback limit).
    /// </summary>
    public const int DefaultPoisonRollbackThreshold = 3;

    /// <summary>
    /// Maximum supported receive batch size per receive endpoint.
    /// </summary>
    public const int MaxReceiveBatchSize = 1_000;

    /// <summary>
    /// SQL Server native poison-message queue disable threshold (5 consecutive rollbacks).
    /// </summary>
    public const int SqlServerPoisonRollbackLimit = 5;

    /// <summary>
    /// Maximum allowed client-side poison rollback threshold (4, strictly below <see cref="SqlServerPoisonRollbackLimit"/>).
    /// </summary>
    public const int MaxPoisonRollbackThreshold = 4;

    /// <summary>
    /// Minimum delayed redelivery interval (1 second, matching SQL Server <c>BEGIN CONVERSATION TIMER</c> granularity).
    /// </summary>
    public static readonly TimeSpan MinDelayedRedeliveryInterval = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Minimum delayed redelivery delay in integer seconds.
    /// </summary>
    public const int MinDelayedRedeliverySeconds = 1;

    /// <summary>
    /// Additional gRPC framing headroom in bytes added above configured message/batch payload limits (256 KiB).
    /// </summary>
    public const int GrpcFramingHeadroomBytes = 256 * 1024;

    /// <summary>
    /// Default HTTP/2 keep-alive ping delay for idle gRPC connections (60 seconds).
    /// </summary>
    public static readonly TimeSpan DefaultGrpcKeepAlivePingDelay = TimeSpan.FromSeconds(60);

    /// <summary>
    /// Default HTTP/2 keep-alive ping acknowledgement timeout for gRPC connections (30 seconds).
    /// </summary>
    public static readonly TimeSpan DefaultGrpcKeepAlivePingTimeout = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Gets the default maximum serialized message payload size in bytes (4 MiB).
    /// </summary>
    public static int DefaultMaxMessageSizeBytes => 4 * 1024 * 1024;
}
