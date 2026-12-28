using System.Reflection;
using System.Text;
using Grpc.Core;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Health;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Grpc;
using ServiceBroker.Net.Service.Management;
using ServiceBroker.Net.Service.Topology;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Regression unit tests for Minor items (#1–#11) from the initial code review.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class MinorItemsRegressionUnitTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public void BrokerGrpcServiceMapsAllDomainAndTransientSqlExceptionsConsistently()
    {
        RpcException? precondition1 = BrokerGrpcService.MapToRpcException(new ServiceBrokerNotEnabledException("OrdersDb"));
        RpcException? precondition2 = BrokerGrpcService.MapToRpcException(new TopologyValidationException("missing", ["[sb].[q_orders]"]));
        RpcException? precondition3 = BrokerGrpcService.MapToRpcException(new ServiceBrokerUnsupportedEngineException(5, "Azure SQL DB"));
        RpcException? deadline = BrokerGrpcService.MapToRpcException(new RequestTimeoutException(Guid.NewGuid(), TimeSpan.FromSeconds(5)));
        RpcException? invalidArg = BrokerGrpcService.MapToRpcException(new ServiceBrokerConfigurationException("bad endpoint"));
        RpcException? transientSql = BrokerGrpcService.MapToRpcException(
            CreateSqlException(-2, "Timeout expired Password=UltraSecretValue123"));
        RpcException? nonTransientSql = BrokerGrpcService.MapToRpcException(
            CreateSqlException(547, "FK constraint conflict"));

        Assert.IsNotNull(precondition1);
        Assert.AreEqual(StatusCode.FailedPrecondition, precondition1.StatusCode);
        Assert.IsNotNull(precondition2);
        Assert.AreEqual(StatusCode.FailedPrecondition, precondition2.StatusCode);
        Assert.IsNotNull(precondition3);
        Assert.AreEqual(StatusCode.FailedPrecondition, precondition3.StatusCode);

        Assert.IsNotNull(deadline);
        Assert.AreEqual(StatusCode.DeadlineExceeded, deadline.StatusCode);
        Assert.IsNotNull(invalidArg);
        Assert.AreEqual(StatusCode.InvalidArgument, invalidArg.StatusCode);

        Assert.IsNotNull(transientSql);
        Assert.AreEqual(StatusCode.Unavailable, transientSql.StatusCode);
        Assert.DoesNotContain("UltraSecretValue123", transientSql.Status.Detail, StringComparison.Ordinal);

        Assert.IsNull(nonTransientSql);
    }

    [TestMethod]
    public void EndpointReceiveCoordinatorValidatesDeadLetterReasonEnumValues()
    {
        Assert.AreEqual(
            DeadLetterReason.PoisonMessageQuarantined,
            MessageSettlementProcessor.ResolveDeadLetterReason((int)DeadLetterReason.PoisonMessageQuarantined, hasParsedEnvelope: true));

        Assert.AreEqual(
            DeadLetterReason.NonRetryableException,
            MessageSettlementProcessor.ResolveDeadLetterReason(9999, hasParsedEnvelope: true));

        Assert.AreEqual(
            DeadLetterReason.DeserializationFailed,
            MessageSettlementProcessor.ResolveDeadLetterReason(-1, hasParsedEnvelope: false));

        Assert.AreEqual(
            DeadLetterReason.NonRetryableException,
            MessageSettlementProcessor.ResolveDeadLetterReason(0, hasParsedEnvelope: true));
    }

    [TestMethod]
    public void TopologyScriptGeneratorEnforcesSqlAllowlistsAndUsesPerQueueSchema()
    {
        TopologyModel baseModel = TopologyModel.Build(new TopologyOptions { SchemaName = "sb" });

        // Reject invalid MessageType.Validation
        var badValidation = new CustomTopologyModel(baseModel)
        {
            MessageTypes = [new ServiceBrokerMessageTypeDefinition("//servicebroker.net/v1/messages/envelope", "DROP TABLE x")],
        };
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => TopologyScriptGenerator.GenerateProvisioningStatements(badValidation));

        // Reject invalid SENT BY clause
        var badSentBy = new CustomTopologyModel(baseModel)
        {
            Contracts =
            [
                new ServiceBrokerContractDefinition(
                    "//servicebroker.net/v1/contracts/messaging",
                    [new ServiceBrokerContractMessageBinding("//servicebroker.net/v1/messages/envelope", "EVERYONE")]),
            ],
        };
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => TopologyScriptGenerator.GenerateProvisioningStatements(badSentBy));

        // Use per-queue QueueName's own SchemaName in CREATE QUEUE sys.schemas check
        var customQueueSchemaModel = new CustomTopologyModel(baseModel)
        {
            Queues = [new ServiceBrokerQueueDefinition("alt_schema", "q_custom", EnableNativePoisonMessageHandling: true)],
        };
        IReadOnlyList<string> statements = TopologyScriptGenerator.GenerateProvisioningStatements(customQueueSchemaModel);
        string queueStmt = statements.Single(s => s.Contains("q_custom", StringComparison.Ordinal));
        Assert.Contains("s.name = N'alt_schema'", queueStmt, StringComparison.Ordinal);
        Assert.DoesNotContain("s.name = N'sb' AND q.name = N'q_custom'", queueStmt, StringComparison.Ordinal);
    }

    [TestMethod]
    public void ManagementServicePreservesUnderscoresInDynamicQueueServiceExtraction()
    {
        string extracted = TopologyModel.ExtractEndpointNameFromServiceOrQueue(
            queueName: "q_billing_v2",
            serviceUri: "//servicebroker.net/services/billing_v2",
            servicePrefix: "//servicebroker.net");
        Assert.AreEqual("billing_v2", extracted);

        string extractedDlq = TopologyModel.ExtractEndpointNameFromServiceOrQueue(
            queueName: "q_billing_v2_dlq",
            serviceUri: "//servicebroker.net/services/billing_v2/dlq",
            servicePrefix: "//servicebroker.net");
        Assert.AreEqual("billing_v2", extractedDlq);

        string fallback = TopologyModel.ExtractEndpointNameFromServiceOrQueue(
            queueName: "q_billing_v2",
            serviceUri: null,
            servicePrefix: "//servicebroker.net");
        Assert.AreEqual("billing_v2", fallback);
    }

    [TestMethod]
    public void SerializerValidateEnvelopeRejectsUnsupportedEnvelopeVersionAndInvalidMessageTypeUrn()
    {
        var serializer = new SystemTextJsonMessageSerializer();

        const string unsupportedVersionJson = """
            {
              "envelopeVersion": "2.0",
              "messageId": "0195c8f2-7d3a-7b41-a210-9c4f1d2e3a11",
              "messageType": "urn:message:orders:order-submitted:v1",
              "sentAt": "2026-11-28T01:15:00.123Z",
              "sourceService": "checkout-api",
              "payload": { "ok": true }
            }
            """;

        Assert.ThrowsExactly<MessageSerializationException>(
            () => serializer.DeserializeEnvelope(Encoding.UTF8.GetBytes(unsupportedVersionJson)));

        const string invalidUrnJson = """
            {
              "envelopeVersion": "1.0",
              "messageId": "0195c8f2-7d3a-7b41-a210-9c4f1d2e3a11",
              "messageType": "Orders.OrderSubmitted, Orders.Contracts, Version=1.0.0.0",
              "sentAt": "2026-11-28T01:15:00.123Z",
              "sourceService": "checkout-api",
              "payload": { "ok": true }
            }
            """;

        Assert.ThrowsExactly<MessageSerializationException>(
            () => serializer.DeserializeEnvelope(Encoding.UTF8.GetBytes(invalidUrnJson)));
    }

    [TestMethod]
    public async Task AddServiceBrokerClientRegistersIOptionsAndHealthCheckHandlesMixedStates()
    {
        var transport = new MixedStateTransport();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IBrokerGrpcTransport>(transport);
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o =>
            {
                o.ServiceAddress = new Uri("http://localhost:5099");
                o.ApplicationName = "minor8-client";
                o.ReconnectMinDelay = TimeSpan.FromMilliseconds(50);
                o.ReconnectMaxDelay = TimeSpan.FromMilliseconds(50);
            });
            cfg.ReceiveEndpoint("ep-1", ep => ep.ConfigureConsumer<NoOpMinorConsumer>());
            cfg.ReceiveEndpoint("ep-2", ep => ep.ConfigureConsumer<NoOpMinorConsumer>());
        });

        await using ServiceProvider sp = services.BuildServiceProvider(
            new ServiceProviderOptions { ValidateScopes = true, ValidateOnBuild = true });

        IOptions<ServiceBrokerClientOptions> resolvedOptions = sp.GetRequiredService<IOptions<ServiceBrokerClientOptions>>();
        Assert.AreEqual("minor8-client", resolvedOptions.Value.ApplicationName);

        ClientConfigurationSnapshot config = sp.GetRequiredService<ClientConfigurationSnapshot>();
        ServiceBrokerClientHostedService hosted = sp.GetServices<IHostedService>().OfType<ServiceBrokerClientHostedService>().Single();
        var check = new ServiceBrokerClientHealthCheck(config, sp.GetRequiredService<IEndpointStreamStateProvider>());

        // Before StartAsync -> all stopped (Unhealthy with stopped count)
        HealthCheckResult allStopped = await check.CheckHealthAsync(new HealthCheckContext(), TestContext.CancellationToken);
        Assert.AreEqual(HealthStatus.Unhealthy, allStopped.Status);
        Assert.Contains("stopped (2/2)", allStopped.Description!, StringComparison.Ordinal);

        // One connected + one reconnecting -> Degraded
        transport.FailSecondEndpoint = true;
        await hosted.StartAsync(TestContext.CancellationToken);
        try
        {
            // Give second supervisor loop a moment to transition to Reconnecting
            DateTimeOffset deadline = DateTimeOffset.UtcNow.AddSeconds(5);
            HealthCheckResult degraded;
            do
            {
                degraded = await check.CheckHealthAsync(new HealthCheckContext(), TestContext.CancellationToken);
                if (degraded.Status == HealthStatus.Degraded)
                {
                    break;
                }

                await Task.Delay(TimeSpan.FromMilliseconds(15), TestContext.CancellationToken);
            }
            while (DateTimeOffset.UtcNow < deadline);

            Assert.AreEqual(HealthStatus.Degraded, degraded.Status);
            Assert.Contains("1/2 connected", degraded.Description!, StringComparison.Ordinal);
        }
        finally
        {
            await hosted.StopAsync(TestContext.CancellationToken);
        }
    }

    private static SqlException CreateSqlException(int errorNumber, string message)
    {
        ConstructorInfo? errorCtor = typeof(SqlError)
            .GetConstructors(BindingFlags.Instance | BindingFlags.NonPublic)
            .FirstOrDefault(c => c.GetParameters().Length >= 7 && c.GetParameters()[0].ParameterType == typeof(int));
        Assert.IsNotNull(errorCtor);

        ParameterInfo[] parameters = errorCtor.GetParameters();
        var args = new object?[parameters.Length];
        args[0] = errorNumber;
        args[1] = (byte)0;
        args[2] = (byte)16;
        args[3] = "localhost";
        args[4] = message;
        args[5] = "proc";
        args[6] = 1;
        for (int i = 7; i < parameters.Length; i++)
        {
            args[i] = parameters[i].ParameterType.IsValueType
                ? Activator.CreateInstance(parameters[i].ParameterType)
                : null;
        }

        var sqlError = (SqlError)errorCtor.Invoke(args);
        ConstructorInfo collectionCtor = typeof(SqlErrorCollection)
            .GetConstructor(BindingFlags.Instance | BindingFlags.NonPublic, null, Type.EmptyTypes, null)!;
        var collection = (SqlErrorCollection)collectionCtor.Invoke(null);
        MethodInfo addMethod = typeof(SqlErrorCollection).GetMethod("Add", BindingFlags.Instance | BindingFlags.NonPublic)!;
        addMethod.Invoke(collection, [sqlError]);

        MethodInfo createException = typeof(SqlException).GetMethod(
            "CreateException",
            BindingFlags.Static | BindingFlags.NonPublic,
            null,
            [typeof(SqlErrorCollection), typeof(string)],
            null)!;
        return (SqlException)createException.Invoke(null, [collection, "16.0.0"])!;
    }

    private sealed record MinorCommand(string Id);

    private sealed class NoOpMinorConsumer : IConsumer<MinorCommand>
    {
        public Task ConsumeAsync(ConsumeContext<MinorCommand> context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed class CustomTopologyModel(TopologyModel inner) : ITopologyModel
    {
        public string SchemaName => inner.SchemaName;
        public string ServicePrefix => inner.ServicePrefix;
        public string BrokerServiceName => inner.BrokerServiceName;
        public string EnvelopeMessageTypeUri => inner.EnvelopeMessageTypeUri;
        public string DlqMessageTypeUri => inner.DlqMessageTypeUri;
        public string ControlMessageTypeUri => inner.ControlMessageTypeUri;
        public string MessagingContractUri => inner.MessagingContractUri;
        public string DlqContractUri => inner.DlqContractUri;
        public string RetryContractUri => inner.RetryContractUri;
        public string SchedulerContractUri => inner.SchedulerContractUri;
        public string BusInitiatorQueueName => inner.BusInitiatorQueueName;
        public string BusInitiatorServiceUri => inner.BusInitiatorServiceUri;
        public string RetryQueueName => inner.RetryQueueName;
        public string RetryServiceUri => inner.RetryServiceUri;
        public string SchedulerQueueName => inner.SchedulerQueueName;
        public string SchedulerServiceUri => inner.SchedulerServiceUri;
        public string TSqlInitiatorQueueName => inner.TSqlInitiatorQueueName;
        public string TSqlInitiatorServiceUri => inner.TSqlInitiatorServiceUri;
        public int MaxMessageSizeBytes => inner.MaxMessageSizeBytes;
        public string? StaticReplyQueueName => inner.StaticReplyQueueName;
        public string? StaticReplyServiceUri => inner.StaticReplyServiceUri;
        public IReadOnlyList<ServiceBrokerMessageTypeDefinition> MessageTypes { get; init; } = inner.MessageTypes;
        public IReadOnlyList<ServiceBrokerContractDefinition> Contracts { get; init; } = inner.Contracts;
        public IReadOnlyList<string> MetadataTables => inner.MetadataTables;
        public IReadOnlyList<string> StoredProcedures => inner.StoredProcedures;
        public IReadOnlyList<string> ScalarFunctions => inner.ScalarFunctions;
        public IReadOnlyList<EndpointTopologyModel> Endpoints => inner.Endpoints;
        public IReadOnlyList<ServiceBrokerQueueDefinition> Queues { get; init; } = inner.Queues;
        public IReadOnlyList<ServiceBrokerServiceDefinition> Services => inner.Services;
    }

    private sealed class MixedStateTransport : IBrokerGrpcTransport
    {
        public bool FailSecondEndpoint { get; set; }

        public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.FromResult(false);
        public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken)
        {
            if (FailSecondEndpoint && endpoint.EndpointName == "ep-2")
            {
                throw new BrokerUnavailableException("ep-2 unavailable");
            }

            return Task.CompletedTask;
        }

        public Task SendAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task<int> PublishAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) => Task.FromResult(0);
        public Task PublishBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task<ScheduledTransportResult> ScheduleMessageAsync(ScheduledTransportMessage message, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<bool> CancelScheduledMessageAsync(Guid tokenId, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportHandle> UpsertRecurringScheduleAsync(RecurringScheduleTransportRequest request, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportActionResult> PauseRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportActionResult> ResumeRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportTriggerResult> TriggerRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<bool> DeleteRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException(); public Task<BrokerRequestTransportResponse> RequestAsync(string? destinationEndpoint, Guid requestMessageId, ReadOnlyMemory<byte> requestEnvelopeJsonUtf8, TimeSpan timeout, CancellationToken cancellationToken) =>
            throw new NotSupportedException();

        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default) =>
            Task.FromResult<IBrokerConsumeStream>(new IdleConsumeStream());

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class IdleConsumeStream : IBrokerConsumeStream
    {
        private readonly TaskCompletionSource _closed = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async IAsyncEnumerable<ConsumeServerEvent> ReadEventsAsync(
            [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken)
        {
            try
            {
                await _closed.Task.WaitAsync(cancellationToken);
            }
            catch (OperationCanceledException)
            {
                yield break;
            }
        }

        public Task SendSettlementAsync(DeliverySettlementRequest settlement, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task GrantCreditsAsync(int additionalCredits, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendHeartbeatAsync(string deliveryId, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendDrainAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task CompleteRequestsAsync(CancellationToken cancellationToken)
        {
            _closed.TrySetResult();
            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync()
        {
            _closed.TrySetResult();
            return ValueTask.CompletedTask;
        }
    }
}
