using System.Collections.Concurrent;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Management;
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
        _ = TestBenchSafetyGuard.EndpointToQueueName(endpointName);
        using HttpClient managementHttp = CreateManagementClient();
        DeadLetterPeekResponse? peek = await managementHttp
            .GetFromJsonAsync<DeadLetterPeekResponse>(
                $"/api/v1/endpoints/{Uri.EscapeDataString(endpointName)}/dlq?maxCount={Math.Clamp(maxCount, 1, 500)}",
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
        _ = TestBenchSafetyGuard.EndpointToQueueName(endpointName);
        using HttpClient managementHttp = CreateManagementClient();
        using HttpResponseMessage response = await managementHttp
            .PostAsJsonAsync(
                $"/api/v1/endpoints/{Uri.EscapeDataString(endpointName)}/dlq/replay",
                new DeadLetterReplayRequest(Math.Clamp(maxCount, 1, 500)),
                JsonOptions,
                cancellationToken)
            .ConfigureAwait(false);
        response.EnsureSuccessStatusCode();

        DeadLetterReplayResponse? result = await response.Content
            .ReadFromJsonAsync<DeadLetterReplayResponse>(JsonOptions, cancellationToken)
            .ConfigureAwait(false);
        return result ?? new DeadLetterReplayResponse(endpointName, 0, 0, []);
    }

    /// <summary>
    /// Seeds messages via <c>ServiceBroker.Net.Client</c> (<c>send</c>, <c>send-batch</c>, <c>publish</c>,
    /// <c>publish-batch</c>, <c>request</c>) or direct SQL corrupt bytes (<c>raw-corrupt</c>).
    /// </summary>
    public async Task<SeedMessagesResponse> SeedMessagesAsync(
        SeedMessagesRequest request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        string mode = string.IsNullOrWhiteSpace(request.Mode) ? "send" : request.Mode.Trim().ToLowerInvariant();
        int count = Math.Clamp(request.Count, 1, 500);

        if (string.Equals(mode, "raw-corrupt", StringComparison.Ordinal))
        {
            if (string.IsNullOrWhiteSpace(request.EndpointName))
            {
                throw new ServiceBrokerConfigurationException("endpointName is required for raw-corrupt seeding.");
            }

            await _sqlInspector
                .SeedCorruptRawBytesAsync(request.EndpointName, request.Payload, cancellationToken)
                .ConfigureAwait(false);
            return new SeedMessagesResponse(mode, 1, request.EndpointName, null, null);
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
                        var msg = new TestBenchCommand($"{request.KeyPrefix}-{i}", request.Payload, i);
                        await sendEndpoint.SendAsync(
                            msg,
                            ctx =>
                            {
                                if (!string.IsNullOrWhiteSpace(request.PartitionKey))
                                {
                                    ctx.PartitionKey = request.PartitionKey;
                                }
                            },
                            cancellationToken).ConfigureAwait(false);
                    }

                    return new SeedMessagesResponse(mode, count, ep, null, null);
                }

            case "send-batch":
                {
                    string ep = RequireEndpointName(request.EndpointName, mode);
                    ISendEndpoint sendEndpoint = await bus.GetSendEndpointAsync(ep, cancellationToken).ConfigureAwait(false);
                    TestBenchCommand[] batch = Enumerable.Range(1, count)
                        .Select(i => new TestBenchCommand($"{request.KeyPrefix}-{i}", request.Payload, i))
                        .ToArray();

                    await sendEndpoint.SendBatchAsync(
                        batch,
                        ctx =>
                        {
                            if (!string.IsNullOrWhiteSpace(request.PartitionKey))
                            {
                                ctx.PartitionKey = request.PartitionKey;
                            }
                        },
                        cancellationToken).ConfigureAwait(false);
                    return new SeedMessagesResponse(mode, count, ep, null, null);
                }

            case "publish":
                {
                    for (int i = 1; i <= count; i++)
                    {
                        var evt = new TestBenchEvent($"{request.KeyPrefix}-{i}", request.Payload, i);
                        await bus.PublishAsync(
                            evt,
                            ctx =>
                            {
                                if (!string.IsNullOrWhiteSpace(request.PartitionKey))
                                {
                                    ctx.PartitionKey = request.PartitionKey;
                                }
                            },
                            cancellationToken).ConfigureAwait(false);
                    }

                    return new SeedMessagesResponse(mode, count, null, null, null);
                }

            case "publish-batch":
                {
                    TestBenchEvent[] batch = Enumerable.Range(1, count)
                        .Select(i => new TestBenchEvent($"{request.KeyPrefix}-{i}", request.Payload, i))
                        .ToArray();
                    await bus.PublishBatchAsync(
                        batch,
                        ctx =>
                        {
                            if (!string.IsNullOrWhiteSpace(request.PartitionKey))
                            {
                                ctx.PartitionKey = request.PartitionKey;
                            }
                        },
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
                            .GetResponseAsync<TestBenchResponse>(new TestBenchRequest($"{request.KeyPrefix}-1", request.Payload), cancellationToken, timeout)
                            .ConfigureAwait(false);
                        return new SeedMessagesResponse(mode, 1, ep, response.Message, null);
                    }
                    catch (RequestFaultException faultEx)
                    {
                        return new SeedMessagesResponse(mode, 1, ep, null, $"{faultEx.RemoteExceptionType}: {faultEx.RemoteMessage}");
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
        ArgumentNullException.ThrowIfNull(request);
        string ep = RequireEndpointName(request.EndpointName, "configure-consumer");
        _ = TestBenchSafetyGuard.EndpointToQueueName(ep);

        await _consumerGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_consumers.TryGetValue(ep, out DynamicConsumerSlot? existing))
            {
                existing.Behavior.Update(request);
                if (request.ClearCaptured)
                {
                    existing.Behavior.ClearCaptured();
                }

                return new ConfigureConsumerResponse(ep, existing.Behavior.Mode, true);
            }

            var behavior = new DynamicConsumerBehavior(ep, request, _timeProvider);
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
                    endpointCfg.ConcurrencyLimit = Math.Clamp(request.ConcurrencyLimit, 1, 16);
                    endpointCfg.ConfigureConsumer<DynamicTestCommandConsumer>();
                    endpointCfg.ConfigureConsumer<DynamicTestRequestConsumer>();
                    if (request.SubscribeToEvents)
                    {
                        endpointCfg.ConfigureConsumer<DynamicTestEventConsumer>();
                    }

                    if (request.ImmediateRetryLimit > 0)
                    {
                        endpointCfg.UseImmediateRetry(r => r.Interval(request.ImmediateRetryLimit, TimeSpan.FromMilliseconds(25)));
                    }

                    if (request.DelayedRetrySeconds > 0)
                    {
                        endpointCfg.UseDelayedRedelivery(r => r.Intervals(TimeSpan.FromSeconds(request.DelayedRetrySeconds)));
                    }
                });
            });

            IHost host = builder.Build();
            try
            {
                await host.StartAsync(cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                host.Dispose();
                throw;
            }

            var slot = new DynamicConsumerSlot(host, behavior);
            _consumers[ep] = slot;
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
        if (!_consumers.TryGetValue(endpointName, out DynamicConsumerSlot? slot))
        {
            return new CapturedDeliveriesResponse(endpointName, 0, []);
        }

        IReadOnlyList<CapturedDeliveryDto> items = slot.Behavior.SnapshotCaptured();
        return new CapturedDeliveriesResponse(endpointName, items.Count, items);
    }

    /// <summary>Stops and removes a dynamic TestBench consumer host for <paramref name="endpointName"/>.</summary>
    public async Task<bool> RemoveConsumerAsync(string endpointName, CancellationToken cancellationToken = default)
    {
        await _consumerGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (!_consumers.TryRemove(endpointName, out DynamicConsumerSlot? slot))
            {
                return false;
            }

            await slot.Host.StopAsync(cancellationToken).ConfigureAwait(false);
            slot.Host.Dispose();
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
        foreach (KeyValuePair<string, DynamicConsumerSlot> kvp in _consumers)
        {
            try
            {
                await kvp.Value.Host.StopAsync(CancellationToken.None).ConfigureAwait(false);
                kvp.Value.Host.Dispose();
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                // Best-effort cleanup on shutdown.
            }
        }

        _consumers.Clear();

        if (_producerHost is not null)
        {
            await _producerHost.StopAsync(CancellationToken.None).ConfigureAwait(false);
            _producerHost.Dispose();
            _producerHost = null;
        }

        _producerGate.Dispose();
        _consumerGate.Dispose();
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

    private static string RequireEndpointName(string? endpointName, string operation)
    {
        if (string.IsNullOrWhiteSpace(endpointName))
        {
            throw new ServiceBrokerConfigurationException($"endpointName is required for operation '{operation}'.");
        }

        return endpointName.Trim().ToLowerInvariant();
    }

    private sealed record DynamicConsumerSlot(IHost Host, DynamicConsumerBehavior Behavior);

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
            int failCount = Math.Max(0, request.FailCount);
            int delayMs = Math.Max(0, request.DelayMs);
            string responsePrefix = request.ResponsePrefix ?? "ok:";
            Volatile.Write(ref _config, new BehaviorConfig(mode, failCount, delayMs, responsePrefix));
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
