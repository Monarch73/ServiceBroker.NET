using System.Security.Cryptography.X509Certificates;
using Grpc.Net.Client;
using ServiceBroker.Net.Client.Security;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Security;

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

    /// <summary>
    /// Gets or sets whether <c>Fault&lt;TMessage&gt;</c> events are published atomically when non-RPC consumers
    /// fail terminally and route to the dead-letter queue (default <see langword="false"/>).
    /// Can be overridden per consumer definition or receive endpoint.
    /// </summary>
    public bool PublishFaults { get; set; }

    /// <summary>Gets or sets whether exception details are included in Request/Response fault replies (default <see langword="false"/>).</summary>
    public bool IncludeExceptionDetailsInFaults { get; set; }

    /// <summary>Gets or sets whether message payloads are logged (default <see langword="false"/>, <c>NFR-011</c>).</summary>
    public bool LogMessagePayloads { get; set; }

    /// <summary>
    /// Gets or sets the optional per-call credentials provider invoked to attach authentication metadata
    /// (for example <c>x-sb-api-key</c> or <c>authorization</c>) to outgoing gRPC calls.
    /// When a provider is also registered in DI via <see cref="IServiceBrokerClientConfigurator.UseCredentialsProvider{TProvider}"/>,
    /// the DI-registered provider takes precedence.
    /// </summary>
    public IClientCredentialsProvider? CredentialsProvider { get; set; }

    /// <summary>
    /// Gets or sets an optional TLS client certificate for mutual TLS (mTLS) connections over <c>https://</c>.
    /// The caller retains ownership of the certificate instance; <c>GrpcBrokerTransport</c> does <b>not</b> dispose it.
    /// </summary>
    public X509Certificate2? ClientCertificate { get; set; }

    /// <summary>
    /// Gets or sets whether credentials may be transmitted over an insecure <c>http://</c> <see cref="ServiceAddress"/>
    /// (default <see langword="false"/>). Leave <see langword="false"/> in production to prevent credential exposure in transit.
    /// </summary>
    public bool AllowInsecureCredentials { get; set; }

    /// <summary>
    /// Gets or sets an optional callback to customize the underlying <see cref="GrpcChannelOptions"/> (e.g., TLS/mTLS or test handler).
    /// If the callback sets <see cref="GrpcChannelOptions.HttpHandler"/> or <see cref="GrpcChannelOptions.HttpClient"/>,
    /// the custom handler or client takes precedence and <see cref="GrpcKeepAlivePingDelay"/> /
    /// <see cref="GrpcKeepAlivePingTimeout"/> are not applied automatically.
    /// </summary>
    public Action<GrpcChannelOptions>? ConfigureGrpcChannel { get; set; }

    /// <summary>
    /// Configures a static API key sent via the <c>x-sb-api-key</c> metadata header on every outgoing gRPC call.
    /// </summary>
    /// <param name="apiKey">The non-whitespace API key value.</param>
    /// <returns>The updated <see cref="ServiceBrokerClientOptions"/> instance.</returns>
    public ServiceBrokerClientOptions UseApiKey(string apiKey)
    {
        CredentialsProvider = new StaticApiKeyCredentialsProvider(apiKey);
        return this;
    }

    /// <summary>
    /// Configures a delegate invoked on every outgoing gRPC call to attach a Bearer token in the <c>authorization</c> header,
    /// enabling live token rotation without recreating the underlying gRPC channel.
    /// </summary>
    /// <param name="tokenProvider">Delegate returning a raw or <c>Bearer</c>-prefixed access token.</param>
    /// <returns>The updated <see cref="ServiceBrokerClientOptions"/> instance.</returns>
    public ServiceBrokerClientOptions UseBearerTokenProvider(Func<CancellationToken, ValueTask<string>> tokenProvider)
    {
        CredentialsProvider = new DelegateBearerTokenCredentialsProvider(tokenProvider);
        return this;
    }

    /// <summary>
    /// Configures a custom <see cref="IClientCredentialsProvider"/> instance for outgoing gRPC calls.
    /// </summary>
    /// <param name="provider">The credentials provider instance.</param>
    /// <returns>The updated <see cref="ServiceBrokerClientOptions"/> instance.</returns>
    public ServiceBrokerClientOptions UseCredentialsProvider(IClientCredentialsProvider provider)
    {
        ArgumentNullException.ThrowIfNull(provider);
        CredentialsProvider = provider;
        return this;
    }

    /// <summary>
    /// Configures a TLS client certificate for mutual TLS (mTLS) authentication over <c>https://</c>.
    /// The caller retains ownership of <paramref name="certificate"/>; it is not disposed by the transport.
    /// </summary>
    /// <param name="certificate">An <see cref="X509Certificate2"/> containing a private key.</param>
    /// <returns>The updated <see cref="ServiceBrokerClientOptions"/> instance.</returns>
    public ServiceBrokerClientOptions UseClientCertificate(X509Certificate2 certificate)
    {
        ArgumentNullException.ThrowIfNull(certificate);
        ClientCertificate = certificate;
        return this;
    }

    private static string CreateDefaultClientInstanceId()
    {
        string raw = $"{Environment.MachineName}-{Guid.NewGuid():N}";
        return raw.Length <= MaxClientInstanceIdLength ? raw : raw[..MaxClientInstanceIdLength];
    }
}
