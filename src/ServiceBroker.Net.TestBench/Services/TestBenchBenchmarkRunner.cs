using System.Diagnostics;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.TestBench.Configuration;
using ServiceBroker.Net.TestBench.Models;

namespace ServiceBroker.Net.TestBench.Services;

/// <summary>
/// Executes isolated, reproducible throughput and end-to-end latency benchmarks using ephemeral
/// <c>ServiceBroker.Net.Client</c> producer and consumer hosts targeting one or more broker replicas.
/// Concurrent benchmark runs are serialized to prevent resource contention.
/// </summary>
public sealed class TestBenchBenchmarkRunner : IDisposable
{
    private static readonly TimeSpan HostStopTimeout = TimeSpan.FromSeconds(5);

    private readonly TestBenchOptions _options;
    private readonly TimeProvider _timeProvider;
    private readonly SemaphoreSlim _runGate = new(1, 1);

    private int _disposed;

    /// <summary>Initializes a new instance of the <see cref="TestBenchBenchmarkRunner"/> class.</summary>
    public TestBenchBenchmarkRunner(
        IOptions<TestBenchOptions> options,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        _options = options.Value;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// Runs a warmup phase followed by a timed measurement phase and returns aggregate throughput and latency statistics.
    /// </summary>
    /// <param name="request">Benchmark configuration parameters.</param>
    /// <param name="cancellationToken">Caller cancellation token.</param>
    /// <returns>Summary throughput, latency, and working-set metrics for the completed run.</returns>
    public async Task<BenchmarkRunResponse> RunAsync(
        BenchmarkRunRequest request,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(request);

        (string endpointName, string mode, IReadOnlyList<Uri> targetUrls) =
            request.ValidateAndNormalize(_options.ServiceGrpcUrl);

        await _runGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeoutCts.CancelAfter(TimeSpan.FromSeconds(request.TimeoutSeconds));
            CancellationToken timeoutCt = timeoutCts.Token;

            var state = new BenchmarkRunState(request.MessageCount, request.WarmupCount);
            var consumerHosts = new List<IHost>(targetUrls.Count);
            var producerHosts = new List<IHost>(targetUrls.Count);

            try
            {
                int baseConcurrency = request.ConsumerConcurrency / targetUrls.Count;
                int remainder = request.ConsumerConcurrency % targetUrls.Count;

                for (int i = 0; i < targetUrls.Count; i++)
                {
                    int perReplicaConcurrency = Math.Max(1, baseConcurrency + (i < remainder ? 1 : 0));
                    IHost consumerHost = await BuildAndStartConsumerHostAsync(
                        targetUrls[i],
                        endpointName,
                        replicaIndex: i,
                        perReplicaConcurrency,
                        request.ReceiveBatchSize,
                        state,
                        timeoutCt).ConfigureAwait(false);
                    consumerHosts.Add(consumerHost);
                }

                for (int i = 0; i < targetUrls.Count; i++)
                {
                    IHost producerHost = await BuildAndStartProducerHostAsync(
                        targetUrls[i],
                        replicaIndex: i,
                        timeoutCt).ConfigureAwait(false);
                    producerHosts.Add(producerHost);
                }

                IBus[] producerBuses = producerHosts
                    .Select(static host => host.Services.GetRequiredService<IBus>())
                    .ToArray();

                string payload = new('x', request.PayloadBytes);
                bool isSend = string.Equals(mode, "send", StringComparison.Ordinal);

                if (request.WarmupCount > 0)
                {
                    await DispatchPhaseAsync(
                        producerBuses,
                        endpointName,
                        isSend,
                        request.WarmupCount,
                        request.ProducerConcurrency,
                        request.SendBatchSize,
                        request.PartitionKeyCount,
                        payload,
                        isWarmup: true,
                        timeoutCt).ConfigureAwait(false);

                    await state.WaitForWarmupAsync(timeoutCt).ConfigureAwait(false);
                }

                long runStart = Stopwatch.GetTimestamp();
                Task producersTask = DispatchPhaseAsync(
                    producerBuses,
                    endpointName,
                    isSend,
                    request.MessageCount,
                    request.ProducerConcurrency,
                    request.SendBatchSize,
                    request.PartitionKeyCount,
                    payload,
                    isWarmup: false,
                    timeoutCt);

                await Task.WhenAll(producersTask, state.WaitForMeasuredAsync(timeoutCt)).ConfigureAwait(false);
                TimeSpan elapsed = Stopwatch.GetElapsedTime(runStart);

                BenchmarkLatencyStats latency = BenchmarkPercentileCalculator.Calculate(state.GetRecordedLatencies());
                double elapsedSeconds = Math.Round(elapsed.TotalSeconds, 3);
                double messagesPerSecond = Math.Round(request.MessageCount / Math.Max(elapsed.TotalSeconds, 0.0001), 2);
                double workingSetMb = Math.Round(Environment.WorkingSet / (1024.0 * 1024.0), 2);

                return new BenchmarkRunResponse(
                    EndpointName: endpointName,
                    Mode: mode,
                    ReplicaCount: targetUrls.Count,
                    MessageCount: request.MessageCount,
                    WarmupCount: request.WarmupCount,
                    PayloadBytes: request.PayloadBytes,
                    ProducerConcurrency: request.ProducerConcurrency,
                    ConsumerConcurrency: request.ConsumerConcurrency,
                    SendBatchSize: request.SendBatchSize,
                    ReceiveBatchSize: request.ReceiveBatchSize,
                    PartitionKeyCount: request.PartitionKeyCount,
                    ElapsedSeconds: elapsedSeconds,
                    MessagesPerSecond: messagesPerSecond,
                    Latency: latency,
                    TestBenchWorkingSetMb: workingSetMb,
                    CompletedAtUtc: _timeProvider.GetUtcNow());
            }
            catch (OperationCanceledException) when (timeoutCts.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
            {
                throw new RequestTimeoutException(Guid.Empty, TimeSpan.FromSeconds(request.TimeoutSeconds));
            }
            finally
            {
                await StopAndDisposeHostsAsync(producerHosts).ConfigureAwait(false);
                await StopAndDisposeHostsAsync(consumerHosts).ConfigureAwait(false);
            }
        }
        finally
        {
            _runGate.Release();
        }
    }

    /// <inheritdoc />
    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        _runGate.Dispose();
    }

    private static async Task<IHost> BuildAndStartConsumerHostAsync(
        Uri serviceAddress,
        string endpointName,
        int replicaIndex,
        int concurrencyLimit,
        int receiveBatchSize,
        BenchmarkRunState state,
        CancellationToken cancellationToken)
    {
        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.Services.AddSingleton(state);
        builder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = serviceAddress;
                opt.ApplicationName = $"testbench-bench-consumer-{replicaIndex}-{endpointName}";
                opt.ShutdownTimeout = TimeSpan.FromSeconds(3);
                opt.ReconnectMinDelay = TimeSpan.FromMilliseconds(200);
                opt.ReconnectMaxDelay = TimeSpan.FromSeconds(2);
            });
            cfg.ReceiveEndpoint(endpointName, endpointCfg =>
            {
                endpointCfg.ConcurrencyLimit = concurrencyLimit;
                endpointCfg.ReceiveBatchSize = receiveBatchSize;
                endpointCfg.ConfigureConsumer<BenchmarkMessageConsumer>();
            });
        });

        IHost host = builder.Build();
        try
        {
            await host.StartAsync(cancellationToken).ConfigureAwait(false);
            return host;
        }
        catch
        {
            host.Dispose();
            throw;
        }
    }

    private static async Task<IHost> BuildAndStartProducerHostAsync(
        Uri serviceAddress,
        int replicaIndex,
        CancellationToken cancellationToken)
    {
        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = serviceAddress;
                opt.ApplicationName = $"testbench-bench-producer-{replicaIndex}";
                opt.ShutdownTimeout = TimeSpan.FromSeconds(3);
            });
        });

        IHost host = builder.Build();
        try
        {
            await host.StartAsync(cancellationToken).ConfigureAwait(false);
            return host;
        }
        catch
        {
            host.Dispose();
            throw;
        }
    }

    private static Task DispatchPhaseAsync(
        IBus[] producerBuses,
        string endpointName,
        bool isSend,
        int totalCount,
        int producerConcurrency,
        int sendBatchSize,
        int partitionKeyCount,
        string payload,
        bool isWarmup,
        CancellationToken cancellationToken)
    {
        int workerCount = Math.Min(producerConcurrency, totalCount);
        int nextIndex = 0;
        var tasks = new Task[workerCount];

        for (int w = 0; w < workerCount; w++)
        {
            IBus bus = producerBuses[w % producerBuses.Length];
            tasks[w] = isSend
                ? RunSendWorkerAsync(bus, endpointName, totalCount, sendBatchSize, partitionKeyCount, payload, isWarmup, () => Interlocked.Add(ref nextIndex, sendBatchSize) - sendBatchSize, cancellationToken)
                : RunPublishWorkerAsync(bus, totalCount, sendBatchSize, partitionKeyCount, payload, isWarmup, () => Interlocked.Add(ref nextIndex, sendBatchSize) - sendBatchSize, cancellationToken);
        }

        return Task.WhenAll(tasks);
    }

    private static async Task RunSendWorkerAsync(
        IBus bus,
        string endpointName,
        int totalCount,
        int batchSize,
        int partitionKeyCount,
        string payload,
        bool isWarmup,
        Func<int> claimBatchStart,
        CancellationToken cancellationToken)
    {
        ISendEndpoint sendEndpoint = await bus.GetSendEndpointAsync(endpointName, cancellationToken).ConfigureAwait(false);

        while (true)
        {
            int start = claimBatchStart();
            if (start >= totalCount)
            {
                break;
            }

            int take = Math.Min(batchSize, totalCount - start);
            if (take == 1)
            {
                int seq = ComputeSequence(start, isWarmup);
                var msg = new BenchmarkMessage(seq, Stopwatch.GetTimestamp(), payload);
                if (partitionKeyCount > 0)
                {
                    string partitionKey = FormatPartitionKey(seq, partitionKeyCount);
                    await sendEndpoint.SendAsync(msg, ctx => ctx.PartitionKey = partitionKey, cancellationToken).ConfigureAwait(false);
                }
                else
                {
                    await sendEndpoint.SendAsync(msg, cancellationToken).ConfigureAwait(false);
                }
            }
            else
            {
                BenchmarkMessage[] batch = BuildBatch(start, take, isWarmup, payload);
                if (partitionKeyCount > 0)
                {
                    await sendEndpoint.SendBatchAsync(
                        batch,
                        ctx => ctx.PartitionKey = FormatPartitionKey(ctx.Message.Sequence, partitionKeyCount),
                        cancellationToken).ConfigureAwait(false);
                }
                else
                {
                    await sendEndpoint.SendBatchAsync(batch, configureEach: null, cancellationToken).ConfigureAwait(false);
                }
            }
        }
    }

    private static async Task RunPublishWorkerAsync(
        IBus bus,
        int totalCount,
        int batchSize,
        int partitionKeyCount,
        string payload,
        bool isWarmup,
        Func<int> claimBatchStart,
        CancellationToken cancellationToken)
    {
        while (true)
        {
            int start = claimBatchStart();
            if (start >= totalCount)
            {
                break;
            }

            int take = Math.Min(batchSize, totalCount - start);
            if (take == 1)
            {
                int seq = ComputeSequence(start, isWarmup);
                var msg = new BenchmarkMessage(seq, Stopwatch.GetTimestamp(), payload);
                if (partitionKeyCount > 0)
                {
                    string partitionKey = FormatPartitionKey(seq, partitionKeyCount);
                    await bus.PublishAsync(msg, ctx => ctx.PartitionKey = partitionKey, cancellationToken).ConfigureAwait(false);
                }
                else
                {
                    await bus.PublishAsync(msg, cancellationToken).ConfigureAwait(false);
                }
            }
            else
            {
                BenchmarkMessage[] batch = BuildBatch(start, take, isWarmup, payload);
                if (partitionKeyCount > 0)
                {
                    await bus.PublishBatchAsync(
                        batch,
                        ctx => ctx.PartitionKey = FormatPartitionKey(ctx.Message.Sequence, partitionKeyCount),
                        cancellationToken).ConfigureAwait(false);
                }
                else
                {
                    await bus.PublishBatchAsync(batch, configureEach: null, cancellationToken).ConfigureAwait(false);
                }
            }
        }
    }

    private static int ComputeSequence(int index, bool isWarmup) =>
        isWarmup ? -(index + 1) : index;

    private static BenchmarkMessage[] BuildBatch(int start, int take, bool isWarmup, string payload)
    {
        var batch = new BenchmarkMessage[take];
        long timestampTicks = Stopwatch.GetTimestamp();
        for (int i = 0; i < take; i++)
        {
            batch[i] = new BenchmarkMessage(ComputeSequence(start + i, isWarmup), timestampTicks, payload);
        }

        return batch;
    }

    private static string FormatPartitionKey(int sequence, int partitionKeyCount)
    {
        int bucket = ((sequence % partitionKeyCount) + partitionKeyCount) % partitionKeyCount;
        return $"pk-{bucket}";
    }

    private static async Task StopAndDisposeHostsAsync(List<IHost> hosts)
    {
        for (int i = 0; i < hosts.Count; i++)
        {
            IHost host = hosts[i];
            try
            {
                using var stopCts = new CancellationTokenSource(HostStopTimeout);
                await host.StopAsync(stopCts.Token).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // Best-effort teardown so remaining hosts are still stopped and disposed.
            }
            finally
            {
                host.Dispose();
            }
        }

        hosts.Clear();
    }
}
