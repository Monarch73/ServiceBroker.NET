namespace ServiceBroker.Net.TestBench.Models;

/// <summary>
/// Completed benchmark run metrics returned by <c>POST /api/testbench/benchmark/run</c>.
/// </summary>
/// <param name="EndpointName">Normalized logical receive endpoint name tested.</param>
/// <param name="Mode">Normalized dispatch mode (<c>send</c> or <c>publish</c>).</param>
/// <param name="ReplicaCount">Number of target broker gRPC replicas used in the run.</param>
/// <param name="MessageCount">Total measured messages sent and consumed.</param>
/// <param name="WarmupCount">Total unmeasured warmup messages completed prior to timing.</param>
/// <param name="PayloadBytes">ASCII payload length in bytes per message.</param>
/// <param name="ProducerConcurrency">Number of concurrent producer tasks used.</param>
/// <param name="ConsumerConcurrency">Requested total consumer concurrency across replicas.</param>
/// <param name="SendBatchSize">Configured messages per send/publish batch call.</param>
/// <param name="ReceiveBatchSize">Configured SQL <c>RECEIVE</c> batch size per consumer host.</param>
/// <param name="PartitionKeyCount">Number of partition keys cycled (<c>0</c> if unpartitioned).</param>
/// <param name="ElapsedSeconds">Measured phase wall-clock duration in seconds, rounded to 3 decimal places.</param>
/// <param name="MessagesPerSecond">Sustained end-to-end throughput in messages per second, rounded to 2 decimal places.</param>
/// <param name="Latency">End-to-end latency percentile summary in milliseconds.</param>
/// <param name="TestBenchWorkingSetMb">TestBench process working set in MiB at run completion, rounded to 2 decimal places.</param>
/// <param name="CompletedAtUtc">UTC timestamp when the benchmark run finished.</param>
public sealed record BenchmarkRunResponse(
    string EndpointName,
    string Mode,
    int ReplicaCount,
    int MessageCount,
    int WarmupCount,
    int PayloadBytes,
    int ProducerConcurrency,
    int ConsumerConcurrency,
    int SendBatchSize,
    int ReceiveBatchSize,
    int PartitionKeyCount,
    double ElapsedSeconds,
    double MessagesPerSecond,
    BenchmarkLatencyStats Latency,
    double TestBenchWorkingSetMb,
    DateTimeOffset CompletedAtUtc);
