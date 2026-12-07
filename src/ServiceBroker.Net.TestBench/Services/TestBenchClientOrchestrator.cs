using System.Collections.Concurrent;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.TestBench.Configuration;
using ServiceBroker.Net.TestBench.Models;

namespace ServiceBroker.Net.TestBench.Services;

/// <summary>
/// Manages dynamic <c>ServiceBroker.Net.Client</c> producer and controllable test consumer hosts,
/// plus HTTP proxy calls to <c>ServiceBroker.Net.Service</c>'s Management REST API (<c>FR-050</c>, <c>FR-051</c>, <c>ADR-013</c>).
/// Shared identically by both REST endpoints and Streamable HTTP MCP tools.
/// </summary>
public sealed class TestBenchClientOrchestrator : IAsyncDisposable
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private readonly TestBenchOptions _options;
    private readonly TestBenchSqlInspector _sqlInspector;
    private readonly IHttpClientFactory _httpClientFactory;
    private readonly TimeProvider _timeProvider;
    private readonly SemaphoreSlim _producerGate = new(1, 1);
    private readonly SemaphoreSlim _consumerGate = new(1, 1);
    private readonly ConcurrentDictionary<string, DynamicConsumerSlot> _consumers = new(StringComparer.OrdinalIgnoreCase);

    private volatile IHost? _producerHost;
    private int _disposed;

    /// <summary>Initializes a new instance of the <see cref="TestBenchClientOrchestrator"/> class.</summary>
    public TestBenchClientOrchestrator(
        IOptions<TestBenchOptions> options,
        TestBenchSqlInspector sqlInspector,
        IHttpClientFactory httpClientFactory,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(sqlInspector);
        ArgumentNullException.ThrowIfNull(httpClientFactory);

        _options = options.Value;
        _sqlInspector = sqlInspector;
        _httpClientFactory = httpClientFactory;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <summary>Fetches live pipeline overview from <c>ServiceBroker.Net.Service</c>'s Management API.</summary>
    public async Task<PipelineOverviewDto> GetPipelineOverviewAsync(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        using HttpClient managementHttp = CreateManagementClient();
        PipelineOverviewDto? overview = await managementHttp
            .GetFromJsonAsync<PipelineOverviewDto>("/api/v1/diagnostics/overview", JsonOptions, cancellationToken)
            .ConfigureAwait(false);

        return overview ?? throw new InvalidOperationException("Service Management API returned null PipelineOverviewDto.");
    }

    /// <summary>Peeks dead-letter entries for <paramref name="endpointName"/> via <c>ServiceBroker.Net.Service</c>'s Management API.</summary>
    public async Task<DeadLetterPeekResponse> PeekDeadLettersAsync(
        string endpointName,
        int maxCount = 50,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        string ep = RequireEndpointName(endpointName, "peek-dlq");
        _ = TestBenchSafetyGuard.EndpointToQueueName(ep);
        using HttpClient managementHttp = CreateManagementClient();
        DeadLetterPeekResponse? peek = await managementHttp
            .GetFromJsonAsync<DeadLetterPeekResponse>(
                $"/api/v1/endpoints/{Uri.EscapeDataString(ep)}/dlq?maxCount={Math.Clamp(maxCount, 1, 500)}",
                JsonOptions,
                cancellationToken)
            .ConfigureAwait(false);

        return peek ?? throw new InvalidOperationException("Service Management API returned null DeadLetterPeekResponse.");
    }

    /// <summary>Replays dead-letter entries for <paramref name="endpointName"/> via <c>ServiceBroker.Net.Service</c>'s Management API.</summary>
    public async Task<DeadLetterReplayResponse> ReplayDeadLettersAsync(
        string endpointName,
        int maxCount = 50,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        string ep = RequireEndpointName(endpointName, "replay-dlq");
        _ = TestBenchSafetyGuard.EndpointToQueueName(ep);
        using HttpClient managementHttp = CreateManagementClient();
        using HttpResponseMessage response = await managementHttp
            .PostAsJsonAsync(
                $"/api/v1/endpoints/{Uri.EscapeDataString(ep)}/dlq/replay",
                new DeadLetterReplayRequest(Math.Clamp(maxCount, 1, 500)),
                JsonOptions,
                cancellationToken)
            .ConfigureAwait(false);
        response.EnsureSuccessStatusCode();

        DeadLetterReplayResponse? result = await response.Content
            .ReadFromJsonAsync<DeadLetterReplayResponse>(JsonOptions, cancellationToken)
            .ConfigureAwait(false);
        return result ?? new DeadLetterReplayResponse(ep, 0, 0, []);
    }

    /// <summary>
    /// Seeds messages via <c>ServiceBroker.Net.Client</c> (<c>send</c>, <c>send-batch</c>, <c>publish</c>,
    /// <c>publish-batch</c>, <c>request</c>) or direct SQL corrupt bytes (<c>raw-corrupt</c>).
    /// </summary>
    public async Task<SeedMessagesResponse> SeedMessagesAsync(
        SeedMessagesRequest request,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(request);
        if (request.TimeToLiveMs is <= 0)
        {
            throw new ServiceBrokerConfigurationException("timeToLiveMs must be greater than zero.");
        }

        string mode = string.IsNullOrWhiteSpace(request.Mode) ? "send" : request.Mode.Trim().ToLowerInvariant();
        int count = Math.Clamp(request.Count, 1, 500);
        string keyPrefix = string.IsNullOrEmpty(request.KeyPrefix) ? "tb" : request.KeyPrefix;
        string payload = request.Payload ?? string.Empty;

        if (string.Equals(mode, "raw-corrupt", StringComparison.Ordinal))
        {
            string ep = RequireEndpointName(request.EndpointName, mode);
            _ = TestBenchSafetyGuard.EndpointToQueueName(ep);

            for (int i = 0; i < count; i++)
            {
                await _sqlInspector
                    .SeedCorruptRawBytesAsync(ep, payload, cancellationToken)
                    .ConfigureAwait(false);
            }

            return new SeedMessagesResponse(mode, count, ep, null, null);
        }

        IBus bus = await GetOrCreateProducerBusAsync(cancellationToken).ConfigureAwait(false);

        switch (mode)
        {
            case "send":
                {
                    string ep = RequireEndpointName(request.EndpointName, mode);
                    ISendEndpoint sendEndpoint = await bus.GetSendEndpointAsync(ep, cancellationToken).ConfigureAwait(false);
                    for (int i = 1; i <= count; i++)
                    {
                        var msg = new TestBenchCommand($"{keyPrefix}-{i}", payload, i);
                        await sendEndpoint.SendAsync(
                            msg,
                            ctx => ApplySendOptions(ctx, request),
                            cancellationToken).ConfigureAwait(false);
                    }

                    return new SeedMessagesResponse(mode, count, ep, null, null);
                }

            case "send-batch":
                {
                    string ep = RequireEndpointName(request.EndpointName, mode);
                    ISendEndpoint sendEndpoint = await bus.GetSendEndpointAsync(ep, cancellationToken).ConfigureAwait(false);
                    TestBenchCommand[] batch = Enumerable.Range(1, count)
                        .Select(i => new TestBenchCommand($"{keyPrefix}-{i}", payload, i))
                        .ToArray();

                    await sendEndpoint.SendBatchAsync(
                        batch,
                        ctx => ApplySendOptions(ctx, request),
                        cancellationToken).ConfigureAwait(false);
                    return new SeedMessagesResponse(mode, count, ep, null, null);
                }

            case "publish":
                {
                    for (int i = 1; i <= count; i++)
                    {
                        var evt = new TestBenchEvent($"{keyPrefix}-{i}", payload, i);
                        await bus.PublishAsync(
                            evt,
                            ctx => ApplySendOptions(ctx, request),
                            cancellationToken).ConfigureAwait(false);
                    }

                    return new SeedMessagesResponse(mode, count, null, null, null);
                }

            case "publish-batch":
                {
                    TestBenchEvent[] batch = Enumerable.Range(1, count)
                        .Select(i => new TestBenchEvent($"{keyPrefix}-{i}", payload, i))
                        .ToArray();
                    await bus.PublishBatchAsync(
                        batch,
                        ctx => ApplySendOptions(ctx, request),
                        cancellationToken).ConfigureAwait(false);
                    return new SeedMessagesResponse(mode, count, null, null, null);
                }

            case "request":
                {
                    string ep = RequireEndpointName(request.EndpointName, mode);
                    TimeSpan timeout = TimeSpan.FromSeconds(Math.Clamp(request.TimeoutSeconds, 1, 120));
                    IRequestClient<TestBenchRequest> client = bus.CreateRequestClient<TestBenchRequest>(ep, timeout);
                    try
                    {
                        Response<TestBenchResponse> response = await client
                            .GetResponseAsync<TestBenchResponse>(new TestBenchRequest($"{keyPrefix}-1", payload), cancellationToken, timeout)
                            .ConfigureAwait(false);
                        return new SeedMessagesResponse(mode, 1, ep, response.Message, null);
                    }
                    catch (RequestFaultException faultEx)
                    {
                        return new SeedMessagesResponse(
                            mode,
                            1,
                            ep,
                            null,
                            $"{faultEx.RemoteExceptionType}: {SensitiveDataRedactor.ScrubSecrets(faultEx.RemoteMessage)}");
                    }
                    catch (RequestTimeoutException timeoutEx)
                    {
                        return new SeedMessagesResponse(
                            mode,
                            1,
                            ep,
                            null,
                            $"RequestTimeout: {SensitiveDataRedactor.ScrubSecrets(timeoutEx.Message)}");
                    }
                }

            default:
                throw new ServiceBrokerConfigurationException(
                    $"Unknown seed mode '{mode}'. Supported modes: send, send-batch, publish, publish-batch, request, raw-corrupt.");
        }
    }

    /// <summary>
    /// Attaches or updates a controllable dynamic <c>ServiceBroker.Net.Client</c> consumer host on <paramref name="request"/>'s endpoint.
    /// </summary>
    public async Task<ConfigureConsumerResponse> ConfigureConsumerAsync(
        ConfigureConsumerRequest request,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        ArgumentNullException.ThrowIfNull(request);
        string ep = RequireEndpointName(request.EndpointName, "configure-consumer");
        _ = TestBenchSafetyGuard.EndpointToQueueName(ep);

        var structural = new StructuralConsumerConfig(
            Math.Clamp(request.ConcurrencyLimit, 1, 16),
            Math.Max(0, request.ImmediateRetryLimit),
            Math.Max(0, request.DelayedRetrySeconds),
            request.SubscribeToEvents);

        await _consumerGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_consumers.TryGetValue(ep, out DynamicConsumerSlot? existing))
            {
                if (existing.Structural == structural)
                {
                    existing.Behavior.Update(request);
                    if (request.ClearCaptured)
                    {
                        existing.Behavior.ClearCaptured();
                    }

                    return new ConfigureConsumerResponse(ep, existing.Behavior.Mode, true);
                }

                var updatedBehavior = new DynamicConsumerBehavior(ep, request, _timeProvider);
                if (!request.ClearCaptured)
                {
                    updatedBehavior.RestoreCaptured(existing.Behavior.SnapshotCaptured());
                }

                _consumers.TryRemove(ep, out _);
                try
                {
                    await existing.Host.StopAsync(cancellationToken).ConfigureAwait(false);
                }
                finally
                {
                    existing.Host.Dispose();
                }

                IHost rebuiltHost = await BuildAndStartConsumerHostAsync(ep, updatedBehavior, structural, cancellationToken).ConfigureAwait(false);
                _consumers[ep] = new DynamicConsumerSlot(rebuiltHost, updatedBehavior, structural);
                return new ConfigureConsumerResponse(ep, updatedBehavior.Mode, true);
            }

            var behavior = new DynamicConsumerBehavior(ep, request, _timeProvider);
            IHost host = await BuildAndStartConsumerHostAsync(ep, behavior, structural, cancellationToken).ConfigureAwait(false);
            _consumers[ep] = new DynamicConsumerSlot(host, behavior, structural);
            return new ConfigureConsumerResponse(ep, behavior.Mode, true);
        }
        finally
        {
            _consumerGate.Release();
        }
    }

    /// <summary>Returns all deliveries captured by the dynamic TestBench consumer on <paramref name="endpointName"/>.</summary>
    public CapturedDeliveriesResponse GetCapturedDeliveries(string endpointName)
    {
        string ep = RequireEndpointName(endpointName, "get-captured");
        _ = TestBenchSafetyGuard.EndpointToQueueName(ep);
        if (!_consumers.TryGetValue(ep, out DynamicConsumerSlot? slot))
        {
            return new CapturedDeliveriesResponse(ep, 0, []);
        }

        IReadOnlyList<CapturedDeliveryDto> items = slot.Behavior.SnapshotCaptured();
        return new CapturedDeliveriesResponse(ep, items.Count, items);
    }

    /// <summary>Stops and removes a dynamic TestBench consumer host for <paramref name="endpointName"/>.</summary>
    public async Task<bool> RemoveConsumerAsync(string endpointName, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        string ep = RequireEndpointName(endpointName, "remove-consumer");
        _ = TestBenchSafetyGuard.EndpointToQueueName(ep);

        await _consumerGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (!_consumers.TryRemove(ep, out DynamicConsumerSlot? slot))
            {
                return false;
            }

            try
            {
                await slot.Host.StopAsync(cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                slot.Host.Dispose();
            }

            return true;
        }
        finally
        {
            _consumerGate.Release();
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
        {
            return;
        }

        try
        {
            await _consumerGate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
            try
            {
                foreach (KeyValuePair<string, DynamicConsumerSlot> kvp in _consumers)
                {
                    try
                    {
                        await kvp.Value.Host.StopAsync(CancellationToken.None).ConfigureAwait(false);
                    }
                    catch (Exception ex) when (ex is not OutOfMemoryException)
                    {
                        // Best-effort cleanup on shutdown.
                    }
                    finally
                    {
                        kvp.Value.Host.Dispose();
                    }
                }

                _consumers.Clear();
            }
            finally
            {
                _consumerGate.Release();
            }

            await _producerGate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
            try
            {
                IHost? producer = _producerHost;
                _producerHost = null;
                if (producer is not null)
                {
                    try
                    {
                        await producer.StopAsync(CancellationToken.None).ConfigureAwait(false);
                    }
                    catch (Exception ex) when (ex is not OutOfMemoryException)
                    {
                        // Best-effort cleanup on shutdown.
                    }
                    finally
                    {
                        producer.Dispose();
                    }
                }
            }
            finally
            {
                _producerGate.Release();
            }
        }
        finally
        {
            _producerGate.Dispose();
            _consumerGate.Dispose();
        }
    }

    private HttpClient CreateManagementClient()
    {
        HttpClient client = _httpClientFactory.CreateClient("ServiceManagement");
        if (client.BaseAddress is null)
        {
            client.BaseAddress = new Uri(_options.ServiceHttpUrl.TrimEnd('/') + "/");
        }

        return client;
    }

    private async Task<IBus> GetOrCreateProducerBusAsync(CancellationToken ct)
    {
        IHost? producerHost = _producerHost;
        if (producerHost is not null)
        {
            return producerHost.Services.GetRequiredService<IBus>();
        }

        await _producerGate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            producerHost = _producerHost;
            if (producerHost is not null)
            {
                return producerHost.Services.GetRequiredService<IBus>();
            }

            HostApplicationBuilder builder = Host.CreateApplicationBuilder();
            builder.Logging.SetMinimumLevel(LogLevel.Warning);
            builder.Services.AddServiceBrokerClient(cfg =>
            {
                cfg.UseBrokerService(opt =>
                {
                    opt.ServiceAddress = new Uri(_options.ServiceGrpcUrl);
                    opt.ApplicationName = "testbench-producer";
                    opt.ShutdownTimeout = TimeSpan.FromSeconds(3);
                });
            });

            IHost host = builder.Build();
            try
            {
                await host.StartAsync(ct).ConfigureAwait(false);
            }
            catch
            {
                host.Dispose();
                throw;
            }

            _producerHost = host;
            return host.Services.GetRequiredService<IBus>();
        }
        finally
        {
            _producerGate.Release();
        }
    }

    private async Task<IHost> BuildAndStartConsumerHostAsync(
        string ep,
        DynamicConsumerBehavior behavior,
        StructuralConsumerConfig structural,
        CancellationToken cancellationToken)
    {
        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.Services.AddSingleton(behavior);
        builder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = new Uri(_options.ServiceGrpcUrl);
                opt.ApplicationName = $"testbench-consumer-{ep}";
                opt.ShutdownTimeout = TimeSpan.FromSeconds(3);
                opt.ReconnectMinDelay = TimeSpan.FromMilliseconds(200);
                opt.ReconnectMaxDelay = TimeSpan.FromSeconds(2);
            });
            cfg.ReceiveEndpoint(ep, endpointCfg =>
            {
                endpointCfg.ConcurrencyLimit = structural.ConcurrencyLimit;
                endpointCfg.ConfigureConsumer<DynamicTestCommandConsumer>();
                endpointCfg.ConfigureConsumer<DynamicTestRequestConsumer>();
                if (structural.SubscribeToEvents)
                {
                    endpointCfg.ConfigureConsumer<DynamicTestEventConsumer>();
                }

                if (structural.ImmediateRetryLimit > 0)
                {
                    endpointCfg.UseImmediateRetry(r => r.Interval(structural.ImmediateRetryLimit, TimeSpan.FromMilliseconds(25)));
                }

                if (structural.DelayedRetrySeconds > 0)
                {
                    endpointCfg.UseDelayedRedelivery(r => r.Intervals(TimeSpan.FromSeconds(structural.DelayedRetrySeconds)));
                }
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

    private static void ApplySendOptions(SendContext ctx, SeedMessagesRequest request)
    {
        if (!string.IsNullOrWhiteSpace(request.PartitionKey))
        {
            ctx.PartitionKey = request.PartitionKey;
        }

        if (request.TimeToLiveMs is > 0)
        {
            ctx.TimeToLive = TimeSpan.FromMilliseconds(request.TimeToLiveMs.Value);
        }
    }

    private static string RequireEndpointName(string? endpointName, string operation)
    {
        if (string.IsNullOrWhiteSpace(endpointName))
        {
            throw new ServiceBrokerConfigurationException($"endpointName is required for operation '{operation}'.");
        }

        return endpointName.Trim().ToLowerInvariant();
    }

    private sealed record StructuralConsumerConfig(
        int ConcurrencyLimit,
        int ImmediateRetryLimit,
        int DelayedRetrySeconds,
        bool SubscribeToEvents);

    private sealed record DynamicConsumerSlot(
        IHost Host,
        DynamicConsumerBehavior Behavior,
        StructuralConsumerConfig Structural);

    internal sealed class DynamicConsumerBehavior
    {
        private readonly ConcurrentQueue<CapturedDeliveryDto> _captured = new();
        private readonly ConcurrentDictionary<Guid, int> _perMessageFailureCount = new();
        private readonly TimeProvider _timeProvider;
        private BehaviorConfig _config = new("succeed", 0, 0, "ok:");

        public DynamicConsumerBehavior(
            string endpointName,
            ConfigureConsumerRequest initial,
            TimeProvider? timeProvider = null)
        {
            EndpointName = endpointName;
            _timeProvider = timeProvider ?? TimeProvider.System;
            Update(initial);
        }

        public string EndpointName { get; }
        public string Mode => Volatile.Read(ref _config).Mode;
        public int FailCount => Volatile.Read(ref _config).FailCount;
        public int DelayMs => Volatile.Read(ref _config).DelayMs;
        public string ResponsePrefix => Volatile.Read(ref _config).ResponsePrefix;

        public void Update(ConfigureConsumerRequest request)
        {
            string mode = string.IsNullOrWhiteSpace(request.Behavior) ? "succeed" : request.Behavior.Trim().ToLowerInvariant();
            if (mode is not ("succeed" or "fail-always" or "fail-n-times" or "delay" or "fault"))
            {
                throw new ServiceBrokerConfigurationException(
                    $"Unknown consumer behavior '{request.Behavior}'. Supported behaviors: succeed, fail-always, fail-n-times, delay, fault.");
            }

            int failCount = Math.Max(0, request.FailCount);
            int delayMs = Math.Max(0, request.DelayMs);
            string responsePrefix = request.ResponsePrefix ?? "ok:";
            Volatile.Write(ref _config, new BehaviorConfig(mode, failCount, delayMs, responsePrefix));
        }

        public void RestoreCaptured(IReadOnlyList<CapturedDeliveryDto> previous)
        {
            foreach (CapturedDeliveryDto item in previous)
            {
                _captured.Enqueue(item);
            }
        }

        public void ClearCaptured()
        {
            while (_captured.TryDequeue(out _))
            {
            }

            _perMessageFailureCount.Clear();
        }

        public IReadOnlyList<CapturedDeliveryDto> SnapshotCaptured() => [.. _captured];

        public async Task ExecuteAsync(
            ConsumeContext context,
            string key,
            string payload,
            int sequence,
            Func<CancellationToken, Task>? onRespond,
            CancellationToken ct)
        {
            BehaviorConfig config = Volatile.Read(ref _config);
            if (config.DelayMs > 0)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(config.DelayMs), _timeProvider, ct).ConfigureAwait(false);
            }

            context.Headers.TryGetValue(ServiceBrokerHeaders.PartitionKey, out string? partitionKey);

            bool shouldFail = config.Mode switch
            {
                "fail-always" or "fault" => true,
                "fail-n-times" => _perMessageFailureCount.AddOrUpdate(context.MessageId, 1, static (_, c) => c + 1) <= config.FailCount,
                _ => false,
            };

            if (shouldFail)
            {
                _captured.Enqueue(new CapturedDeliveryDto(
                    EndpointName,
                    context.MessageId,
                    context.MessageType,
                    key,
                    payload,
                    sequence,
                    partitionKey,
                    context.BrokerInfo.RetryAttempt,
                    context.BrokerInfo.RedeliveryAttempt,
                    context.CorrelationId,
                    _timeProvider.GetUtcNow(),
                    "failed"));
                throw new InvalidOperationException($"TestBench simulated failure ({config.Mode}) on endpoint '{EndpointName}'.");
            }

            if (onRespond is not null)
            {
                await onRespond(ct).ConfigureAwait(false);
            }

            _captured.Enqueue(new CapturedDeliveryDto(
                EndpointName,
                context.MessageId,
                context.MessageType,
                key,
                payload,
                sequence,
                partitionKey,
                context.BrokerInfo.RetryAttempt,
                context.BrokerInfo.RedeliveryAttempt,
                context.CorrelationId,
                _timeProvider.GetUtcNow(),
                "succeeded"));
        }
    }

    private sealed record BehaviorConfig(string Mode, int FailCount, int DelayMs, string ResponsePrefix);

    private sealed class DynamicTestCommandConsumer(DynamicConsumerBehavior behavior) : IConsumer<TestBenchCommand>
    {
        public Task ConsumeAsync(ConsumeContext<TestBenchCommand> context, CancellationToken cancellationToken = default) =>
            behavior.ExecuteAsync(context, context.Message.Key, context.Message.Payload, context.Message.Sequence, null, cancellationToken);
    }

    private sealed class DynamicTestEventConsumer(DynamicConsumerBehavior behavior) : IConsumer<TestBenchEvent>
    {
        public Task ConsumeAsync(ConsumeContext<TestBenchEvent> context, CancellationToken cancellationToken = default) =>
            behavior.ExecuteAsync(context, context.Message.Key, context.Message.Payload, context.Message.Sequence, null, cancellationToken);
    }

    private sealed class DynamicTestRequestConsumer(DynamicConsumerBehavior behavior) : IConsumer<TestBenchRequest>
    {
        public Task ConsumeAsync(ConsumeContext<TestBenchRequest> context, CancellationToken cancellationToken = default) =>
            behavior.ExecuteAsync(
                context,
                context.Message.Key,
                context.Message.Payload,
                0,
                ct => context.RespondAsync(
                    new TestBenchResponse(context.Message.Key, $"{behavior.ResponsePrefix}{context.Message.Payload}", behavior.EndpointName),
                    ct),
                cancellationToken);
    }
}
