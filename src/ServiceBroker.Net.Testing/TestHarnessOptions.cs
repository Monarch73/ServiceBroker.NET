using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Testing;

/// <summary>
/// Configuration options controlling <c>ServiceBroker.Net.Testing</c> in-memory broker behavior and probe wait timeouts.
/// </summary>
public sealed class TestHarnessOptions
{
    /// <summary>
    /// Gets or sets the maximum wall-clock duration probe assertions wait for a matching message event (default 5 seconds).
    /// </summary>
    public TimeSpan TestTimeout { get; set; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Gets or sets the wall-clock inactivity window after which negative probe assertions complete (default 500 milliseconds).
    /// </summary>
    public TimeSpan TestInactivityTimeout { get; set; } = TimeSpan.FromMilliseconds(500);

    /// <summary>
    /// Gets or sets whether the in-memory broker enforces <c>MaxMessageSizeBytes</c> and <c>MaxBatchPayloadBytes</c> (default <see langword="true"/>).
    /// </summary>
    public bool EnforceMaxMessageSize { get; set; } = true;

    /// <summary>
    /// Gets or sets whether repeated delivery abandons simulate Tier 3 <c>PoisonMessageGuard</c> quarantine (default <see langword="true"/>).
    /// </summary>
    public bool SimulatePoisonGuard { get; set; } = true;

    /// <summary>
    /// Gets or sets the fallback rollback threshold used before quarantining a delivery as poison when an endpoint does not specify one (default 3).
    /// </summary>
    public int DefaultPoisonRollbackThreshold { get; set; } = 3;

    /// <summary>
    /// Gets or sets the duration of broker-held delivery leases granted and extended by heartbeats (default 30 seconds).
    /// </summary>
    public TimeSpan DeliveryLeaseDuration { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Gets or sets the maximum initial delivery credits allowed per pipelined batch consume stream
    /// (default 256, matching the default server limit).
    /// </summary>
    public int MaxClientCreditsPerStream { get; set; } = 256;

    /// <summary>
    /// Gets or sets the grace period beyond a recurring schedule's expected fire time before
    /// <c>RecurringMisfirePolicy</c> classifies the tick as a misfire (default 60 seconds).
    /// </summary>
    public TimeSpan RecurringMisfireGracePeriod { get; set; } = TimeSpan.FromSeconds(60);

    /// <summary>
    /// Gets or sets an optional durable fallback endpoint that receives published messages matching zero subscribers.
    /// </summary>
    public string? AlternateEndpoint { get; set; }

    /// <summary>
    /// Gets or sets the maximum number of alternate-endpoint routings allowed for a single message chain
    /// (default <see cref="AlternateRoutingHops.DefaultMaxHops"/>, range <c>1..100</c>).
    /// </summary>
    public int MaxAlternateRoutingHops { get; set; } = AlternateRoutingHops.DefaultMaxHops;

    /// <summary>
    /// Gets per-message-type durable alternate endpoint overrides keyed by logical URN (evaluated before <see cref="AlternateEndpoint"/>).
    /// </summary>
    public IDictionary<string, string> AlternateEndpointsByMessageType { get; } =
        new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Gets or sets whether sends, requests, and alternate-endpoint routings require the target endpoint to be
    /// registered in the harness first (throwing <c>EndpointNotFoundException</c> when missing).
    /// Defaults to <see langword="false"/> so unit tests can assert <c>harness.Sent</c> without registering dummy consumers,
    /// whereas the real SQL Server broker enforces local endpoint existence on every send.
    /// </summary>
    public bool RequireRegisteredEndpoints { get; set; }

    /// <summary>
    /// Gets or sets an optional <see cref="System.TimeProvider"/> override used for broker timers, delayed redeliveries,
    /// request timeouts, delivery leases, and envelope timestamps. When non-<see langword="null"/>, setting this replaces
    /// any pre-existing DI <see cref="System.TimeProvider"/> singleton; when <see langword="null"/>, the harness resolves
    /// <see cref="System.TimeProvider"/> from DI or falls back to <see cref="System.TimeProvider.System"/>.
    /// </summary>
    public TimeProvider? TimeProvider { get; set; }
}
