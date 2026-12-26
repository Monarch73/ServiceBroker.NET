using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.TestBench.Models;

/// <summary>
/// Wire message contract used by <c>ServiceBroker.Net.TestBench</c> throughput and latency benchmarks.
/// Warmup messages use negative <paramref name="Sequence"/> values (<c>-1 .. -WarmupCount</c>);
/// measured messages use non-negative values (<c>0 .. MessageCount - 1</c>).
/// </summary>
/// <param name="Sequence">Message sequence number identifying warmup versus measured samples.</param>
/// <param name="SentTimestampTicks">High-resolution <see cref="System.Diagnostics.Stopwatch"/> timestamp recorded immediately before dispatch.</param>
/// <param name="Payload">Fixed-size ASCII payload body matching the configured benchmark payload length.</param>
[MessageType("urn:message:testbench:benchmark:v1")]
public sealed record BenchmarkMessage(int Sequence, long SentTimestampTicks, string Payload);
