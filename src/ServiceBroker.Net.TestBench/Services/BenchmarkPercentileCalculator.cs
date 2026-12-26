using ServiceBroker.Net.TestBench.Models;

namespace ServiceBroker.Net.TestBench.Services;

/// <summary>
/// Computes deterministic summary latency statistics without mutating caller buffers.
/// Percentiles use the nearest-rank formula:
/// <c>index = clamp(ceil(p * N) - 1, 0, N - 1)</c> on the ascending sorted sample array of length <c>N</c>.
/// </summary>
public static class BenchmarkPercentileCalculator
{
    /// <summary>
    /// Calculates min, max, mean, p50, p95, and p99 latency statistics rounded to 3 decimal places.
    /// </summary>
    /// <param name="latenciesMs">Non-empty span of observed end-to-end latency samples in milliseconds.</param>
    /// <returns>Computed <see cref="BenchmarkLatencyStats"/>.</returns>
    /// <exception cref="ArgumentException">Thrown when <paramref name="latenciesMs"/> is empty.</exception>
    public static BenchmarkLatencyStats Calculate(ReadOnlySpan<double> latenciesMs)
    {
        if (latenciesMs.IsEmpty)
        {
            throw new ArgumentException("At least one latency sample is required.", nameof(latenciesMs));
        }

        double[] sorted = latenciesMs.ToArray();
        Array.Sort(sorted);

        double sum = 0.0;
        for (int i = 0; i < sorted.Length; i++)
        {
            sum += sorted[i];
        }

        return new BenchmarkLatencyStats(
            P50Ms: Round3(NearestRank(sorted, 0.50)),
            P95Ms: Round3(NearestRank(sorted, 0.95)),
            P99Ms: Round3(NearestRank(sorted, 0.99)),
            MeanMs: Round3(sum / sorted.Length),
            MaxMs: Round3(sorted[^1]),
            MinMs: Round3(sorted[0]));
    }

    private static double NearestRank(double[] sorted, double percentile)
    {
        int index = Math.Clamp((int)Math.Ceiling(percentile * sorted.Length) - 1, 0, sorted.Length - 1);
        return sorted[index];
    }

    private static double Round3(double value) => Math.Round(value, 3);
}
