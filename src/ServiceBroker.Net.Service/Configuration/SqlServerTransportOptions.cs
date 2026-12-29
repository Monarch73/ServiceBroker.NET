using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Service.Configuration;

/// <summary>
/// Runtime configuration for <c>ServiceBroker.Net.Service</c>'s SQL Server Service Broker engine (<c>SPEC-06</c> Section 4.1).
/// </summary>
public sealed class SqlServerTransportOptions
{
    /// <summary>Gets or sets the SQL Server connection string.</summary>
    public string ConnectionString { get; set; } = string.Empty;

    /// <summary>Gets or sets the SQL Server schema name (default <c>sb</c>).</summary>
    public string SchemaName { get; set; } = ServiceBrokerServiceDefaults.DefaultSchemaName;

    /// <summary>Gets or sets the Service Broker URI prefix (default <c>//servicebroker.net</c>).</summary>
    public string ServicePrefix { get; set; } = ServiceBrokerServiceDefaults.DefaultServicePrefix;

    /// <summary>Gets or sets the logical broker service name slug (default <c>broker</c>).</summary>
    public string BrokerServiceName { get; set; } = ServiceBrokerServiceDefaults.DefaultBrokerServiceName;

    /// <summary>Gets or sets an optional pre-provisioned static reply endpoint name (<c>OQ-03</c>).</summary>
    public string? ReplyEndpointName { get; set; }

    /// <summary>Gets or sets the startup provisioning mode (default <see cref="ProvisioningMode.AutoCreate"/>).</summary>
    public ProvisioningMode ProvisioningMode { get; set; } = ProvisioningMode.AutoCreate;

    /// <summary>Gets or sets whether to skip broker readiness check when <see cref="ProvisioningMode"/> is <see cref="ProvisioningMode.None"/>.</summary>
    public bool SkipBrokerReadinessCheck { get; set; }

    /// <summary>Gets or sets the default <c>WAITFOR (RECEIVE)</c> timeout (default 5 seconds).</summary>
    public TimeSpan ReceiveWaitTimeout { get; set; } = ServiceBrokerServiceDefaults.DefaultReceiveWaitTimeout;

    /// <summary>Gets or sets the default delivery lease timeout while awaiting client settlement (default 30 seconds).</summary>
    public TimeSpan DeliveryLeaseTimeout { get; set; } = ServiceBrokerServiceDefaults.DefaultDeliveryLeaseTimeout;

    /// <summary>Gets or sets the maximum cumulative lease duration extendable via client heartbeats (default 5 minutes).</summary>
    public TimeSpan MaxDeliveryLeaseDuration { get; set; } = ServiceBrokerServiceDefaults.DefaultMaxDeliveryLeaseDuration;

    /// <summary>Gets or sets the graceful shutdown drain timeout (default 30 seconds, <c>NFR-019</c>).</summary>
    public TimeSpan ShutdownTimeout { get; set; } = ServiceBrokerServiceDefaults.DefaultShutdownTimeout;

    /// <summary>Gets or sets the default timeout for server-side Request/Response operations when a client omits a timeout (default 30 seconds).</summary>
    public TimeSpan DefaultRequestTimeout { get; set; } = ServiceBrokerServiceDefaults.DefaultRequestTimeout;

    /// <summary>Gets or sets the maximum allowed message size in bytes (default 4 MiB, <c>NFR-018</c>).</summary>
    public int MaxMessageSizeBytes { get; set; } = SystemTextJsonMessageSerializer.DefaultMaxMessageSizeBytes;

    /// <summary>Gets or sets the maximum aggregate payload size for a single atomic batch RPC (default 16 MiB, <c>SPEC-05</c> §6.2).</summary>
    public int MaxBatchPayloadBytes { get; set; } = ServiceBrokerServiceDefaults.DefaultMaxBatchPayloadBytes;

    /// <summary>Gets or sets the threshold after which a slow in-flight consumer triggers a structured warning (default 10 seconds, <c>SPEC-09</c> §4).</summary>
    public TimeSpan SlowConsumerWarningThreshold { get; set; } = ServiceBrokerServiceDefaults.DefaultSlowConsumerWarningThreshold;

    /// <summary>Gets or sets the number of independent pooled dialogs per target service (default 16, range 1..256, <c>ADR-003</c>, <c>ADR-004</c>).</summary>
    public int DialogPoolSize { get; set; } = ServiceBrokerServiceDefaults.DefaultDialogPoolSize;

    /// <summary>Gets or sets the maximum lifetime of a pooled dialog before graceful rotation (default 1 hour, <c>FR-013</c>).</summary>
    public TimeSpan MaxDialogAge { get; set; } = ServiceBrokerServiceDefaults.DefaultMaxDialogAge;

    /// <summary>Gets or sets the maximum number of messages sent on a pooled dialog before graceful rotation (default 10,000, <c>FR-013</c>).</summary>
    public long MaxMessagesPerDialog { get; set; } = ServiceBrokerServiceDefaults.DefaultMaxMessagesPerDialog;

    /// <summary>Gets or sets the maximum total concurrent SQL receive workers across all endpoints on this service instance (default 64, <c>NFR-018</c>).</summary>
    public int MaxTotalSqlReceiveWorkers { get; set; } = ServiceBrokerServiceDefaults.DefaultMaxTotalSqlReceiveWorkers;

    /// <summary>Gets or sets the SQL <c>RECEIVE</c> batch size used by internal system background workers (default 10).</summary>
    public int SystemWorkerReceiveBatchSize { get; set; } = ServiceBrokerServiceDefaults.DefaultSystemWorkerReceiveBatchSize;

    /// <summary>Gets or sets the default consecutive outer rollback threshold before <c>PoisonMessageGuard</c> quarantines a message (default 3, range 1..4).</summary>
    public int DefaultPoisonRollbackThreshold { get; set; } = ServiceBrokerServiceDefaults.DefaultPoisonRollbackThreshold;

    /// <summary>Gets or sets the maximum initial credit window granted per bidirectional client <c>ConsumeStream</c> (default 256).</summary>
    public int MaxClientCreditsPerStream { get; set; } = ServiceBrokerServiceDefaults.DefaultMaxClientCreditsPerStream;

    /// <summary>Gets or sets the minimum backoff delay when recovering from transient SQL outages (default 500 ms, <c>FR-024</c>).</summary>
    public TimeSpan SqlReconnectMinDelay { get; set; } = ServiceBrokerServiceDefaults.DefaultSqlReconnectMinDelay;

    /// <summary>Gets or sets the maximum backoff delay when recovering from transient SQL outages (default 30 seconds, <c>FR-024</c>).</summary>
    public TimeSpan SqlReconnectMaxDelay { get; set; } = ServiceBrokerServiceDefaults.DefaultSqlReconnectMaxDelay;

    /// <summary>
    /// Gets or sets how long startup keeps retrying ambiguous SQL login/database-open errors
    /// (<c>4060</c>, <c>4064</c>, <c>18456</c>) before failing the host (default 60 seconds; set to <see cref="TimeSpan.Zero"/> to fail immediately).
    /// </summary>
    public TimeSpan SqlStartupLoginRetryTimeout { get; set; } = ServiceBrokerServiceDefaults.DefaultSqlStartupLoginRetryTimeout;

    /// <summary>Gets or sets the in-memory subscription cache TTL across <c>Service</c> replicas (default 30 seconds, <c>FR-026</c>, <c>ADR-007</c>).</summary>
    public TimeSpan SubscriptionCacheTtl { get; set; } = ServiceBrokerServiceDefaults.DefaultSubscriptionCacheTtl;

    /// <summary>Gets or sets the maximum number of conversation handles per native SQL multicast <c>SEND</c> chunk (default 64, range 1..256, <c>FR-027</c>, <c>ADR-007</c>).</summary>
    public int MaxMulticastBatchSize { get; set; } = ServiceBrokerServiceDefaults.DefaultMaxMulticastBatchSize;

    /// <summary>Gets or sets whether raw message payloads may be emitted to debug diagnostics (default <see langword="false"/>, <c>NFR-011</c>).</summary>
    public bool LogMessagePayloads { get; set; }

    /// <summary>
    /// Gets or sets whether completed (dispatched or cancelled) scheduled message rows are deleted atomically
    /// upon completion (default <see langword="true"/>). Set to <see langword="false"/> to retain completed rows
    /// for audit inspection by updating <c>Status</c> and <c>DispatchedAtUtc</c>. Permanently failed scheduled
    /// messages are always retained with <c>Status = Failed</c> even when this option is <see langword="true"/>.
    /// </summary>
    public bool DeleteCompletedScheduledMessages { get; set; } = true;

    /// <summary>
    /// Gets or sets the grace period after a recurring CRON schedule's due time during which a delayed timer wakeup
    /// is still treated as on-time rather than a misfire (default 60 seconds, range 1s..24h).
    /// </summary>
    public TimeSpan RecurringMisfireGracePeriod { get; set; } = ServiceBrokerServiceDefaults.DefaultRecurringMisfireGracePeriod;

    /// <summary>
    /// Gets or sets whether dynamic DDL for temporary fan-out endpoints is permitted when
    /// <see cref="ProvisioningMode"/> is <see cref="ProvisioningMode.ValidateOnly"/> or <see cref="ProvisioningMode.None"/>
    /// (default <see langword="false"/>).
    /// </summary>
    public bool AllowTemporaryEndpointDdl { get; set; }

    /// <summary>
    /// Gets or sets the maximum number of temporary endpoints (counting both <c>Active</c> and <c>Draining</c> rows)
    /// allowed concurrently on this broker (default 256, range 1..4096).
    /// </summary>
    public int MaxTemporaryEndpoints { get; set; } = ServiceBrokerServiceDefaults.DefaultMaxTemporaryEndpoints;

    /// <summary>
    /// Gets or sets the interval at which expired or deferred-drop temporary endpoints are reaped (default 30 seconds).
    /// </summary>
    public TimeSpan TemporaryEndpointReaperInterval { get; set; } = ServiceBrokerServiceDefaults.DefaultTemporaryEndpointReaperInterval;

    /// <summary>
    /// Gets or sets the maximum server-enforced disconnect TTL allowed for temporary endpoints (default 1 hour, range 1s..24h).
    /// Client-requested values exceeding this limit are clamped.
    /// </summary>
    public TimeSpan MaxTemporaryEndpointTtl { get; set; } = ServiceBrokerServiceDefaults.DefaultMaxTemporaryEndpointTtl;

    /// <summary>Gets the pre-configured receive endpoints.</summary>
    public IList<EndpointTopologyDefinition> Endpoints { get; } = [];

    /// <summary>
    /// Gets optional per-destination routing and dialog security overrides keyed by logical endpoint name
    /// (or target Service Broker URI) (<c>FR-044</c>, <c>SPEC-06</c> Section 4.1).
    /// </summary>
    public IDictionary<string, EndpointRoutingOptions> EndpointRoutes { get; } =
        new Dictionary<string, EndpointRoutingOptions>(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Gets or sets the optional durable endpoint that receives publishes without a matching subscriber.
    /// </summary>
    public string? AlternateEndpoint { get; set; }

    /// <summary>
    /// Gets or sets the maximum number of alternate-endpoint routings allowed for a single message chain
    /// (default <see cref="AlternateRoutingHops.DefaultMaxHops"/>, range <c>1..100</c>).
    /// </summary>
    public int MaxAlternateRoutingHops { get; set; } = AlternateRoutingHops.DefaultMaxHops;

    /// <summary>
    /// Gets alternate endpoints per message type URN, which take precedence over <see cref="AlternateEndpoint"/>.
    /// </summary>
    /// <remarks>
    /// URNs contain <c>:</c>, the configuration path separator, so <c>IConfiguration.Bind</c> silently skips these entries.
    /// Call <see cref="BindFrom(IConfiguration)"/> to bind standard properties and URN-keyed entries together.
    /// </remarks>
    public IDictionary<string, string> AlternateEndpointsByMessageType { get; } =
        new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Binds standard transport settings and URN-keyed <see cref="AlternateEndpointsByMessageType"/> entries from
    /// <paramref name="section"/>.
    /// </summary>
    /// <param name="section">The configuration section containing transport settings.</param>
    public void BindFrom(IConfiguration section)
    {
        ArgumentNullException.ThrowIfNull(section);

        section.Bind(this);

        IConfigurationSection alternateSection = section.GetSection(nameof(AlternateEndpointsByMessageType));
        foreach ((string messageTypeUrn, string? endpointName) in alternateSection.AsEnumerable(makePathsRelative: true))
        {
            if (endpointName is not null && messageTypeUrn.Length > 0)
            {
                AlternateEndpointsByMessageType[messageTypeUrn] = endpointName;
            }
        }
    }

    /// <summary>
    /// Converts these transport options into a <see cref="TopologyOptions"/> instance.
    /// </summary>
    /// <param name="additionalEndpoints">Optional dynamically registered endpoint definitions to include.</param>
    /// <returns>A populated <see cref="TopologyOptions"/>.</returns>
    public TopologyOptions ToTopologyOptions(IEnumerable<EndpointTopologyDefinition>? additionalEndpoints = null)
    {
        var topology = new TopologyOptions
        {
            SchemaName = SchemaName,
            ServicePrefix = ServicePrefix,
            BrokerServiceName = BrokerServiceName,
            ReplyEndpointName = ReplyEndpointName,
            ProvisioningMode = ProvisioningMode,
            SkipBrokerReadinessCheck = SkipBrokerReadinessCheck,
            MaxMessageSizeBytes = MaxMessageSizeBytes,
        };

        var routeDeadLetterBySlug = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (KeyValuePair<string, EndpointRoutingOptions> route in EndpointRoutes)
        {
            if (route.Value is null || string.IsNullOrWhiteSpace(route.Value.DeadLetterEndpoint))
            {
                continue;
            }

            string slug = DeadLetterRoutingValidator.ExtractRouteEndpointSlug(route.Key);
            if (!string.IsNullOrWhiteSpace(slug))
            {
                routeDeadLetterBySlug.TryAdd(slug, route.Value.DeadLetterEndpoint);
            }
        }

        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (EndpointTopologyDefinition endpoint in Endpoints)
        {
            if (seen.Add(endpoint.EndpointName))
            {
                topology.Endpoints.Add(MergeDeadLetterEndpoint(endpoint, routeDeadLetterBySlug));
            }
        }

        if (additionalEndpoints is not null)
        {
            foreach (EndpointTopologyDefinition endpoint in additionalEndpoints)
            {
                if (seen.Add(endpoint.EndpointName))
                {
                    topology.Endpoints.Add(MergeDeadLetterEndpoint(endpoint, routeDeadLetterBySlug));
                }
            }
        }

        // Alternate endpoints are ordinary durable endpoints, so every provisioning mode must know them.
        foreach (string? alternate in AlternateEndpointsByMessageType.Values.Order(StringComparer.Ordinal).Prepend(AlternateEndpoint))
        {
            if (!string.IsNullOrWhiteSpace(alternate) && seen.Add(alternate))
            {
                topology.Endpoints.Add(MergeDeadLetterEndpoint(new EndpointTopologyDefinition(alternate), routeDeadLetterBySlug));
            }
        }

        return topology;
    }

    private static EndpointTopologyDefinition MergeDeadLetterEndpoint(
        EndpointTopologyDefinition endpoint,
        Dictionary<string, string> routeDeadLetterBySlug)
    {
        if (string.IsNullOrWhiteSpace(endpoint.DeadLetterEndpoint)
            && routeDeadLetterBySlug.TryGetValue(endpoint.EndpointName, out string? routeDeadLetterEndpoint))
        {
            return endpoint with { DeadLetterEndpoint = routeDeadLetterEndpoint };
        }

        return endpoint;
    }
}
