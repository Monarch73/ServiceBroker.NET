using System.ComponentModel;
using System.Text.Json;
using ModelContextProtocol.Server;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.TestBench.Models;
using ServiceBroker.Net.TestBench.Services;

namespace ServiceBroker.Net.TestBench.Mcp;

/// <summary>
/// Streamable HTTP Model Context Protocol (MCP) tools exposed at <c>/mcp</c> by <c>ServiceBroker.Net.TestBench</c>
/// for AI coding &amp; operations agents (<c>FR-051</c>, <c>NFR-022</c>, <c>ADR-013</c>).
/// Delegates directly to <see cref="TestBenchClientOrchestrator"/> and <see cref="TestBenchSqlInspector"/> with zero duplicated logic.
/// </summary>
[McpServerToolType]
public sealed class TestBenchMcpTools
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web)
    {
        WriteIndented = false,
    };

    private readonly TestBenchClientOrchestrator _orchestrator;
    private readonly TestBenchSqlInspector _sqlInspector;

    /// <summary>Initializes a new instance of the <see cref="TestBenchMcpTools"/> class.</summary>
    public TestBenchMcpTools(
        TestBenchClientOrchestrator orchestrator,
        TestBenchSqlInspector sqlInspector)
    {
        ArgumentNullException.ThrowIfNull(orchestrator);
        ArgumentNullException.ThrowIfNull(sqlInspector);

        _orchestrator = orchestrator;
        _sqlInspector = sqlInspector;
    }

    /// <summary>Returns the live pipeline overview from ServiceBroker.Net.Service's Management API.</summary>
    [McpServerTool(Name = "get_pipeline_overview")]
    [Description("Inspect live ServiceBroker.NET pipeline overview including endpoints, queue/DLQ depths, subscriptions, connected gRPC clients, conversation states, and health status.")]
    public Task<string> GetPipelineOverviewAsync(CancellationToken cancellationToken = default) =>
        ExecuteSafeAsync(async () =>
        {
            PipelineOverviewDto overview = await _orchestrator.GetPipelineOverviewAsync(cancellationToken).ConfigureAwait(false);
            return JsonSerializer.Serialize(overview, JsonOptions);
        });

    /// <summary>Queries SQL Server Service Broker DMVs and metadata tables directly (inside-view).</summary>
    [McpServerTool(Name = "query_sql_broker_dmvs")]
    [Description("Query direct SQL Server Service Broker DMVs (sys.service_queues, sys.conversation_endpoints, sys.transmission_queue) and [sb] metadata tables.")]
    public Task<string> QuerySqlBrokerDmvsAsync(CancellationToken cancellationToken = default) =>
        ExecuteSafeAsync(async () =>
        {
            SqlBrokerDiagnosticsDto diag = await _sqlInspector.QueryDiagnosticsAsync(cancellationToken).ConfigureAwait(false);
            return JsonSerializer.Serialize(diag, JsonOptions);
        });

    /// <summary>Peeks dead-letter entries for an endpoint via ServiceBroker.Net.Service's Management API.</summary>
    [McpServerTool(Name = "peek_dlq")]
    [Description("Non-destructively peek messages in an endpoint's native SQL Server Service Broker dead-letter queue.")]
    public Task<string> PeekDlqAsync(
        [Description("Logical receive endpoint name (e.g. 'orders').")] string endpointName,
        [Description("Maximum number of dead-letter messages to return (1..500).")] int maxCount = 50,
        CancellationToken cancellationToken = default) =>
        ExecuteSafeAsync(async () =>
        {
            DeadLetterPeekResponse result = await _orchestrator.PeekDeadLettersAsync(endpointName, maxCount, cancellationToken).ConfigureAwait(false);
            return JsonSerializer.Serialize(result, JsonOptions);
        });

    /// <summary>Seeds test messages via ServiceBroker.Net.Client (or raw corrupt bytes via SQL).</summary>
    [McpServerTool(Name = "seed_test_messages")]
    [Description("Seed test messages into ServiceBroker.NET using mode: send, send-batch, publish, publish-batch, request, or raw-corrupt.")]
    public Task<string> SeedTestMessagesAsync(
        [Description("Seeding mode: send, send-batch, publish, publish-batch, request, or raw-corrupt.")] string mode = "send",
        [Description("Target endpoint name (required for send, send-batch, request, raw-corrupt).")] string? endpointName = null,
        [Description("Number of messages to seed (1..500).")] int count = 1,
        [Description("Key prefix for generated messages.")] string keyPrefix = "mcp",
        [Description("Payload text for generated messages.")] string payload = "mcp-test-payload",
        [Description("Optional PartitionKey for ordered conversation-group delivery.")] string? partitionKey = null,
        [Description("Optional time-to-live in milliseconds for sent/published messages (FR-050 expired-message seeding).")] int? timeToLiveMs = null,
        CancellationToken cancellationToken = default) =>
        ExecuteSafeAsync(async () =>
        {
            SeedMessagesResponse result = await _orchestrator.SeedMessagesAsync(
                new SeedMessagesRequest(mode, endpointName, count, keyPrefix, payload, partitionKey, TimeToLiveMs: timeToLiveMs),
                cancellationToken).ConfigureAwait(false);
            return JsonSerializer.Serialize(result, JsonOptions);
        });

    /// <summary>Configures or updates a controllable dynamic test consumer attached to ServiceBroker.Net.Service.</summary>
    [McpServerTool(Name = "configure_test_consumer")]
    [Description("Attach or update a dynamic test consumer on an endpoint with controllable behavior (succeed, fail-always, fail-n-times, delay, fault).")]
    public Task<string> ConfigureTestConsumerAsync(
        [Description("Logical endpoint name to consume from.")] string endpointName,
        [Description("Consumer behavior: succeed, fail-always, fail-n-times, delay, or fault.")] string behavior = "succeed",
        [Description("Number of initial failures when behavior is fail-n-times.")] int failCount = 0,
        [Description("Artificial consumer delay in milliseconds.")] int delayMs = 0,
        [Description("Concurrent gRPC credit limit (1..16).")] int concurrencyLimit = 2,
        CancellationToken cancellationToken = default) =>
        ExecuteSafeAsync(async () =>
        {
            ConfigureConsumerResponse result = await _orchestrator.ConfigureConsumerAsync(
                new ConfigureConsumerRequest(endpointName, behavior, failCount, delayMs, concurrencyLimit),
                cancellationToken).ConfigureAwait(false);
            return JsonSerializer.Serialize(result, JsonOptions);
        });

    /// <summary>Retrieves deliveries captured by a dynamic test consumer on the specified endpoint.</summary>
    [McpServerTool(Name = "get_captured_deliveries")]
    [Description("Retrieve all messages captured by the TestBench dynamic consumer for a given endpoint.")]
    public string GetCapturedDeliveries(
        [Description("Logical endpoint name.")] string endpointName) =>
        ExecuteSafe(() =>
        {
            CapturedDeliveriesResponse result = _orchestrator.GetCapturedDeliveries(endpointName);
            return JsonSerializer.Serialize(result, JsonOptions);
        });

    /// <summary>Transactionally replays dead-letter messages back to the source endpoint via Management API.</summary>
    [McpServerTool(Name = "replay_dlq")]
    [Description("Transactionally replay dead-letter messages back to their original Service Broker endpoint queue.")]
    public Task<string> ReplayDlqAsync(
        [Description("Logical endpoint name whose DLQ should be replayed.")] string endpointName,
        [Description("Maximum number of messages to replay (1..500).")] int maxCount = 50,
        CancellationToken cancellationToken = default) =>
        ExecuteSafeAsync(async () =>
        {
            DeadLetterReplayResponse result = await _orchestrator.ReplayDeadLettersAsync(endpointName, maxCount, cancellationToken).ConfigureAwait(false);
            return JsonSerializer.Serialize(result, JsonOptions);
        });

    /// <summary>Executes a strictly guarded SQL fault-injection action against an allowed test database.</summary>
    [McpServerTool(Name = "inject_guarded_fault")]
    [Description("Execute a guarded SQL fault injection (disable-queue, enable-queue, kill-worker-spids, new-broker, break-dialog, reset-test-db) strictly protected by NFR-022 test-database prefix guards.")]
    public Task<string> InjectGuardedFaultAsync(
        [Description("Fault action: disable-queue, enable-queue, kill-worker-spids, new-broker, break-dialog, or reset-test-db.")] string action,
        [Description("Optional endpoint name for queue fault actions.")] string? endpointName = null,
        [Description("Optional explicit SQL queue name for queue fault actions.")] string? queueName = null,
        CancellationToken cancellationToken = default) =>
        ExecuteSafeAsync(async () =>
        {
            FaultInjectionResponse result = await _sqlInspector.InjectGuardedFaultAsync(
                action,
                new FaultInjectionRequest(endpointName, queueName),
                cancellationToken).ConfigureAwait(false);
            return JsonSerializer.Serialize(result, JsonOptions);
        });

    private static async Task<T> ExecuteSafeAsync<T>(Func<Task<T>> action)
    {
        try
        {
            return await action().ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OutOfMemoryException and not OperationCanceledException)
        {
            throw ScrubException(ex);
        }
    }

    private static T ExecuteSafe<T>(Func<T> action)
    {
        try
        {
            return action();
        }
        catch (Exception ex) when (ex is not OutOfMemoryException and not OperationCanceledException)
        {
            throw ScrubException(ex);
        }
    }

    private static Exception ScrubException(Exception ex)
    {
        string scrubbed = SensitiveDataRedactor.ScrubSecrets(ex.Message);
        return ex switch
        {
            TestBenchSafetyException => new TestBenchSafetyException(scrubbed),
            ServiceBrokerConfigurationException => new ServiceBrokerConfigurationException(scrubbed),
            _ => new InvalidOperationException(scrubbed),
        };
    }
}
