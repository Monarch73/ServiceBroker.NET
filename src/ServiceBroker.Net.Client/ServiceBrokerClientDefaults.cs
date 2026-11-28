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
    /// Gets the default maximum serialized message payload size in bytes (4 MiB).
    /// </summary>
    public static int DefaultMaxMessageSizeBytes => 4 * 1024 * 1024;
}
