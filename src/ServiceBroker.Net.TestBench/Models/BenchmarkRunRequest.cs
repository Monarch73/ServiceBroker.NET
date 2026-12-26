using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.TestBench.Services;

namespace ServiceBroker.Net.TestBench.Models;

/// <summary>
/// Request payload for executing a throughput and end-to-end latency benchmark run via TestBench.
/// </summary>
/// <param name="EndpointName">Target logical receive endpoint slug (default <c>bench-orders</c>).</param>
/// <param name="MessageCount">Number of measured messages to send and consume (valid range <c>100..100000</c>).</param>
/// <param name="WarmupCount">Number of unmeasured warmup messages sent before timing starts (valid range <c>0..10000</c>).</param>
/// <param name="PayloadBytes">ASCII payload length in bytes (valid range <c>64..65536</c>).</param>
/// <param name="ProducerConcurrency">Number of concurrent producer tasks (valid range <c>1..32</c>).</param>
/// <param name="ConsumerConcurrency">Total consumer concurrency across target replicas (valid range <c>1..32</c>).</param>
/// <param name="SendBatchSize">Number of messages dispatched per send/publish batch call (valid range <c>1..100</c>).</param>
/// <param name="ReceiveBatchSize">SQL <c>RECEIVE</c> batch size configured on each consumer host (valid range <c>1..100</c>).</param>
/// <param name="Mode">Dispatch mode: <c>send</c> or <c>publish</c> (case-insensitive).</param>
/// <param name="PartitionKeyCount">Number of deterministic partition keys to cycle across messages (<c>0</c> disables partitioning; valid range <c>0..10000</c>).</param>
/// <param name="TimeoutSeconds">Maximum wall-clock duration allowed for the benchmark run (valid range <c>10..600</c>).</param>
/// <param name="ServiceGrpcUrls">Optional broker gRPC HTTP/2 URLs for multi-replica runs (1..8 absolute <c>http</c>/<c>https</c> URIs). Defaults to <c>TestBenchOptions.ServiceGrpcUrl</c> when null or empty.</param>
public sealed record BenchmarkRunRequest(
    string EndpointName = "bench-orders",
    int MessageCount = 5_000,
    int WarmupCount = 500,
    int PayloadBytes = 1_024,
    int ProducerConcurrency = 8,
    int ConsumerConcurrency = 8,
    int SendBatchSize = 1,
    int ReceiveBatchSize = 1,
    string Mode = "send",
    int PartitionKeyCount = 0,
    int TimeoutSeconds = 180,
    IReadOnlyList<string>? ServiceGrpcUrls = null)
{
    /// <summary>Minimum allowed measured message count.</summary>
    public const int MinMessageCount = 100;

    /// <summary>Maximum allowed measured message count.</summary>
    public const int MaxMessageCount = 100_000;

    /// <summary>Maximum allowed warmup message count.</summary>
    public const int MaxWarmupCount = 10_000;

    /// <summary>Minimum allowed payload size in bytes.</summary>
    public const int MinPayloadBytes = 64;

    /// <summary>Maximum allowed payload size in bytes.</summary>
    public const int MaxPayloadBytes = 65_536;

    /// <summary>Maximum allowed producer or consumer concurrency.</summary>
    public const int MaxConcurrency = 32;

    /// <summary>Maximum allowed send or receive batch size.</summary>
    public const int MaxBatchSize = 100;

    /// <summary>Maximum allowed partition key count.</summary>
    public const int MaxPartitionKeyCount = 10_000;

    /// <summary>Minimum allowed benchmark timeout in seconds.</summary>
    public const int MinTimeoutSeconds = 10;

    /// <summary>Maximum allowed benchmark timeout in seconds.</summary>
    public const int MaxTimeoutSeconds = 600;

    /// <summary>Maximum allowed broker replica gRPC URLs per run.</summary>
    public const int MaxServiceGrpcUrls = 8;

    /// <summary>
    /// Validates all benchmark parameters and throws <see cref="ServiceBrokerConfigurationException"/> when any value is out of bounds or invalid.
    /// </summary>
    public void Validate()
    {
        _ = ValidateAndNormalize(fallbackServiceGrpcUrl: null);
    }

    /// <summary>
    /// Validates all parameters and returns normalized endpoint name, mode, and optional parsed gRPC target URIs.
    /// </summary>
    /// <param name="fallbackServiceGrpcUrl">Default broker gRPC URL used when <see cref="ServiceGrpcUrls"/> is null or empty.</param>
    /// <returns>The validated, normalized endpoint name, mode, and resolved gRPC target URIs.</returns>
    internal (string EndpointName, string Mode, IReadOnlyList<Uri> ServiceGrpcUrls) ValidateAndNormalize(string? fallbackServiceGrpcUrl)
    {
        if (string.IsNullOrWhiteSpace(EndpointName))
        {
            throw new ServiceBrokerConfigurationException("EndpointName is required for benchmark runs.");
        }

        string normalizedEndpoint = EndpointName.Trim().ToLowerInvariant();
        _ = TestBenchSafetyGuard.EndpointToQueueName(normalizedEndpoint);

        ValidateRange(MessageCount, MinMessageCount, MaxMessageCount, nameof(MessageCount));
        ValidateRange(WarmupCount, 0, MaxWarmupCount, nameof(WarmupCount));
        ValidateRange(PayloadBytes, MinPayloadBytes, MaxPayloadBytes, nameof(PayloadBytes));
        ValidateRange(ProducerConcurrency, 1, MaxConcurrency, nameof(ProducerConcurrency));
        ValidateRange(ConsumerConcurrency, 1, MaxConcurrency, nameof(ConsumerConcurrency));
        ValidateRange(SendBatchSize, 1, MaxBatchSize, nameof(SendBatchSize));
        ValidateRange(ReceiveBatchSize, 1, MaxBatchSize, nameof(ReceiveBatchSize));
        ValidateRange(PartitionKeyCount, 0, MaxPartitionKeyCount, nameof(PartitionKeyCount));
        ValidateRange(TimeoutSeconds, MinTimeoutSeconds, MaxTimeoutSeconds, nameof(TimeoutSeconds));

        string normalizedMode = string.IsNullOrWhiteSpace(Mode)
            ? string.Empty
            : Mode.Trim().ToLowerInvariant();

        if (normalizedMode is not ("send" or "publish"))
        {
            throw new ServiceBrokerConfigurationException(
                $"Invalid Mode '{Mode}'. Supported benchmark modes are 'send' and 'publish'.");
        }

        List<Uri> resolvedUrls = [];
        if (ServiceGrpcUrls is { Count: > 0 })
        {
            if (ServiceGrpcUrls.Count > MaxServiceGrpcUrls)
            {
                throw new ServiceBrokerConfigurationException(
                    $"ServiceGrpcUrls must contain between 1 and {MaxServiceGrpcUrls} entries.");
            }

            for (int i = 0; i < ServiceGrpcUrls.Count; i++)
            {
                resolvedUrls.Add(ParseHttpUri(ServiceGrpcUrls[i], $"{nameof(ServiceGrpcUrls)}[{i}]"));
            }
        }
        else if (!string.IsNullOrWhiteSpace(fallbackServiceGrpcUrl))
        {
            resolvedUrls.Add(ParseHttpUri(fallbackServiceGrpcUrl, nameof(fallbackServiceGrpcUrl)));
        }

        return (normalizedEndpoint, normalizedMode, resolvedUrls);
    }

    private static void ValidateRange(int value, int min, int max, string name)
    {
        if (value < min || value > max)
        {
            throw new ServiceBrokerConfigurationException(
                $"{name} ({value}) must be between {min} and {max}.");
        }
    }

    private static Uri ParseHttpUri(string? raw, string paramName)
    {
        if (string.IsNullOrWhiteSpace(raw)
            || !Uri.TryCreate(raw.Trim(), UriKind.Absolute, out Uri? uri)
            || uri.Scheme is not ("http" or "https"))
        {
            throw new ServiceBrokerConfigurationException(
                $"{paramName} must be a valid absolute http or https URI.");
        }

        return uri;
    }
}
