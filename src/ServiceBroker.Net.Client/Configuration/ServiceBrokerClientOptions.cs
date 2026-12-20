using Grpc.Net.Client;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Configuration;

/// <summary>
/// Configuration options for <c>ServiceBroker.Net.Client</c> (<c>SPEC-06</c> Section 3.2).
/// Contains zero SQL Server configuration (<c>ADR-011</c>).
/// </summary>
public sealed class ServiceBrokerClientOptions
{
    private const int MaxClientInstanceIdLength = 48;

    /// <summary>Gets or sets the gRPC address of <c>ServiceBroker.Net.Service</c> (default <c>http://localhost:5001</c>).</summary>
    public Uri ServiceAddress { get; set; } = ServiceBrokerClientDefaults.DefaultServiceAddress;

    /// <summary>Gets or sets the logical application name recorded in <see cref="MessageEnvelope.SourceService"/>.</summary>
    public string ApplicationName { get; set; } = string.Empty;

    /// <summary>Gets or sets the unique instance identifier for this client process.</summary>
    public string ClientInstanceId { get; set; } = CreateDefaultClientInstanceId();

    /// <summary>Gets or sets the default Request/Response timeout (default 30 seconds).</summary>
    public TimeSpan DefaultRequestTimeout { get; set; } = ServiceBrokerClientDefaults.DefaultRequestTimeout;

    /// <summary>Gets or sets the graceful shutdown drain timeout (default 30 seconds, <c>NFR-019</c>).</summary>
    public TimeSpan ShutdownTimeout { get; set; } = ServiceBrokerClientDefaults.DefaultShutdownTimeout;

    /// <summary>Gets or sets the interval at which active consumers send lease heartbeats (default 10 seconds).</summary>
    public TimeSpan DeliveryLeaseHeartbeatInterval { get; set; } = ServiceBrokerClientDefaults.DefaultDeliveryLeaseHeartbeatInterval;

    /// <summary>Gets or sets the minimum backoff delay when reconnecting to <c>ServiceBroker.Net.Service</c>.</summary>
    public TimeSpan ReconnectMinDelay { get; set; } = ServiceBrokerClientDefaults.DefaultReconnectMinDelay;

    /// <summary>Gets or sets the maximum backoff delay when reconnecting to <c>ServiceBroker.Net.Service</c>.</summary>
    public TimeSpan ReconnectMaxDelay { get; set; } = ServiceBrokerClientDefaults.DefaultReconnectMaxDelay;

    /// <summary>Gets or sets the maximum serialized message payload size in bytes (default 4 MiB, <c>NFR-018</c>).</summary>
    public int MaxMessageSizeBytes { get; set; } = ServiceBrokerClientDefaults.DefaultMaxMessageSizeBytes;

    /// <summary>Gets or sets the maximum aggregate payload size in bytes for a single atomic batch RPC (default 16 MiB, <c>SPEC-05</c> §6.2).</summary>
    public int MaxBatchPayloadBytes { get; set; } = ServiceBrokerClientDefaults.DefaultMaxBatchPayloadBytes;

    /// <summary>
    /// Gets or sets the HTTP/2 keep-alive ping delay for idle gRPC connections (default 60 seconds).
    /// Applied only when <see cref="ConfigureGrpcChannel"/> leaves both <see cref="GrpcChannelOptions.HttpHandler"/>
    /// and <see cref="GrpcChannelOptions.HttpClient"/> <see langword="null"/>; custom handlers or clients take precedence.
    /// </summary>
    public TimeSpan GrpcKeepAlivePingDelay { get; set; } = ServiceBrokerClientDefaults.DefaultGrpcKeepAlivePingDelay;

    /// <summary>
    /// Gets or sets the HTTP/2 keep-alive ping acknowledgement timeout for gRPC connections (default 30 seconds).
    /// Applied only when <see cref="ConfigureGrpcChannel"/> leaves both <see cref="GrpcChannelOptions.HttpHandler"/>
    /// and <see cref="GrpcChannelOptions.HttpClient"/> <see langword="null"/>; custom handlers or clients take precedence.
    /// </summary>
    public TimeSpan GrpcKeepAlivePingTimeout { get; set; } = ServiceBrokerClientDefaults.DefaultGrpcKeepAlivePingTimeout;

    /// <summary>Gets or sets whether stack traces are attached to dead-letter fault metadata (default <see langword="false"/>).</summary>
    public bool IncludeStackTraceInDeadLetters { get; set; }

    /// <summary>Gets or sets whether exception details are included in Request/Response fault replies (default <see langword="false"/>).</summary>
    public bool IncludeExceptionDetailsInFaults { get; set; }

    /// <summary>Gets or sets whether message payloads are logged (default <see langword="false"/>, <c>NFR-011</c>).</summary>
    public bool LogMessagePayloads { get; set; }

    /// <summary>
    /// Gets or sets an optional callback to customize the underlying <see cref="GrpcChannelOptions"/> (e.g., TLS/mTLS or test handler).
    /// If the callback sets <see cref="GrpcChannelOptions.HttpHandler"/> or <see cref="GrpcChannelOptions.HttpClient"/>,
    /// the custom handler or client takes precedence and <see cref="GrpcKeepAlivePingDelay"/> /
    /// <see cref="GrpcKeepAlivePingTimeout"/> are not applied automatically.
    /// </summary>
    public Action<GrpcChannelOptions>? ConfigureGrpcChannel { get; set; }

    private static string CreateDefaultClientInstanceId()
    {
        string raw = $"{Environment.MachineName}-{Guid.NewGuid():N}";
        return raw.Length <= MaxClientInstanceIdLength ? raw : raw[..MaxClientInstanceIdLength];
    }
}
