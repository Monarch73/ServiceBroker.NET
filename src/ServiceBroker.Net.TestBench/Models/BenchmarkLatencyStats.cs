namespace ServiceBroker.Net.TestBench.Models;

/// <summary>
/// Summary end-to-end latency statistics (in milliseconds) computed from a benchmark run.
/// </summary>
/// <param name="P50Ms">50th percentile (median) latency in milliseconds.</param>
/// <param name="P95Ms">95th percentile latency in milliseconds.</param>
/// <param name="P99Ms">99th percentile latency in milliseconds.</param>
/// <param name="MeanMs">Arithmetic mean latency in milliseconds.</param>
/// <param name="MaxMs">Maximum observed latency in milliseconds.</param>
/// <param name="MinMs">Minimum observed latency in milliseconds.</param>
public sealed record BenchmarkLatencyStats(
    double P50Ms,
    double P95Ms,
    double P99Ms,
    double MeanMs,
    double MaxMs,
    double MinMs);
