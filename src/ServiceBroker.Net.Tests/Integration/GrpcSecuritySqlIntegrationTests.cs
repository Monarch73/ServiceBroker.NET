extern alias ClientAsm;

using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Grpc.Core;
using Grpc.Net.Client;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Security;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Health;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Tests.Fixtures;
using ClientProto = ClientAsm::ServiceBroker.Net.Protocol.V1;

namespace ServiceBroker.Net.Tests.Integration;

/// <summary>
/// Real SQL Server Service Broker (Schema v2) integration tests verifying atomic <c>DeliveryAck</c>
/// downstream ACL denial rollback across <c>downstream_sends</c>, <c>downstream_publishes</c>
/// (with empty proto <c>MessageTypes</c> envelope fallback), and <c>downstream_schedules</c> (Feature #03)
/// with zero <see cref="PoisonMessageGuard"/> failure count corruption.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed class GrpcSecuritySqlIntegrationTests
{
    private const string OrdersEndpoint = "sec-orders";
    private const string TargetEndpoint = "sec-target";
    private const string SubscriberEndpoint = "sec-subscriber";
    private const string CommandUrn = "urn:message:sec:order-command:v1";
    private const string ForbiddenEventUrn = "urn:message:sec:forbidden-event:v1";
    private const string SchedulerServiceUri = "//servicebroker.net/services/system/scheduler";
    private const string ProducerApiKey = "sb-it-producer-key-1111111111";
    private const string RestrictedConsumerApiKey = "sb-it-restricted-key-2222222222";
    private const string AuthorizedWorkerApiKey = "sb-it-authorized-key-3333333333";

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task DeliveryAckDownstreamAclDenials_RollbackSqlReceive_LeaveZeroSideEffectsAndZeroPoisonCount()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        await using SecuritySqlTestServerHost server = await SecuritySqlTestServerHost.StartAsync(
            testDb.ConnectionString,
            ct);

        var serializer = new SystemTextJsonMessageSerializer();
        ITopologyModel model = server.TopologyModel;
        string ordersQueue = FindEndpoint(model, OrdersEndpoint).QueueName;
        string targetQueue = FindEndpoint(model, TargetEndpoint).QueueName;
        string subscriberQueue = FindEndpoint(model, SubscriberEndpoint).QueueName;

        // Register subscriber endpoint for ForbiddenEventUrn so publish denial proves zero multicast delivery.
        await RegisterSubscriberAsync(server.GrpcAddress, AuthorizedWorkerApiKey, SubscriberEndpoint, [ForbiddenEventUrn], ct);

        await using GrpcBrokerTransport producer = CreateClientTransport(server.GrpcAddress, ProducerApiKey);
        await using GrpcBrokerTransport restrictedConsumer = CreateClientTransport(server.GrpcAddress, RestrictedConsumerApiKey);
        await using GrpcBrokerTransport authorizedWorker = CreateClientTransport(server.GrpcAddress, AuthorizedWorkerApiKey);

        // Enqueue a single real message into [sb].[q_sec_orders].
        Guid originalMessageId = Guid.CreateVersion7();
        ReadOnlyMemory<byte> orderPayload = CreateEnvelopeBytes(serializer, originalMessageId, [CommandUrn], OrdersEndpoint);
        await producer.SendAsync(new OutgoingTransportMessage(OrdersEndpoint, null, [CommandUrn], orderPayload), ct);
        Assert.AreEqual(1L, await CountQueueRowsAsync(testDb.ConnectionString, model.SchemaName, ordersQueue, ct));

        // 1. Unauthorized downstream_sends -> rollback, zero target rows, zero poison count, BrokerAuthorizationException.
        ReadOnlyMemory<byte> targetPayload = CreateEnvelopeBytes(serializer, Guid.CreateVersion7(), [CommandUrn], TargetEndpoint);
        await AssertDownstreamAckDeniedAndRolledBackAsync(
            restrictedConsumer,
            testDb.ConnectionString,
            model.SchemaName,
            ordersQueue,
            targetQueue,
            subscriberQueue,
            server.PoisonGuard,
            originalMessageId,
            deliveryId => DeliverySettlementRequest.Ack(
                deliveryId,
                downstreamSends: [new OutgoingTransportMessage(TargetEndpoint, null, [CommandUrn], targetPayload)]),
            ct);

        // 2. Unauthorized downstream_publishes (empty proto MessageTypes -> envelope fallback) -> rollback, zero subscriber rows, zero poison count.
        ReadOnlyMemory<byte> publishEnvelope = CreateEnvelopeBytes(serializer, Guid.CreateVersion7(), [ForbiddenEventUrn], endpointName: null);
        await AssertDownstreamAckDeniedAndRolledBackAsync(
            restrictedConsumer,
            testDb.ConnectionString,
            model.SchemaName,
            ordersQueue,
            targetQueue,
            subscriberQueue,
            server.PoisonGuard,
            originalMessageId,
            deliveryId => DeliverySettlementRequest.Ack(
                deliveryId,
                downstreamPublishes: [new OutgoingTransportMessage(string.Empty, null, [], publishEnvelope)]),
            ct);

        // 3. Unauthorized downstream_schedules (Feature #03) -> rollback, zero ScheduledMessages rows, zero timer dialogs, zero poison count.
        ReadOnlyMemory<byte> scheduledPayload = CreateEnvelopeBytes(serializer, Guid.CreateVersion7(), [CommandUrn], TargetEndpoint);
        await AssertDownstreamAckDeniedAndRolledBackAsync(
            restrictedConsumer,
            testDb.ConnectionString,
            model.SchemaName,
            ordersQueue,
            targetQueue,
            subscriberQueue,
            server.PoisonGuard,
            originalMessageId,
            deliveryId => DeliverySettlementRequest.Ack(
                deliveryId,
                downstreamSchedules:
                [
                    new ScheduledTransportMessage(
                        Guid.CreateVersion7(),
                        ScheduledTransportOperationKind.Send,
                        new OutgoingTransportMessage(TargetEndpoint, null, [CommandUrn], scheduledPayload),
                        DateTimeOffset.UtcNow.AddMinutes(5)),
                ]),
            ct);

        // 4. Follow-up authorized consumer connects with valid ACLs and processes the rolled-back message cleanly on first attempt.
        using (var authCts = CancellationTokenSource.CreateLinkedTokenSource(ct))
        {
            authCts.CancelAfter(TimeSpan.FromSeconds(15));
            await using IBrokerConsumeStream authStream = await authorizedWorker.OpenConsumeStreamAsync(
                CreateEndpointRegistration(OrdersEndpoint),
                authCts.Token,
                authCts.Token);

            ReceivedClientDelivery? delivered = await WaitForDeliveryAsync(authStream, authCts.Token);
            Assert.IsNotNull(delivered);
            MessageEnvelope deliveredEnvelope = serializer.DeserializeEnvelope(delivered.EnvelopeJsonUtf8);
            Assert.AreEqual(originalMessageId, deliveredEnvelope.MessageId);

            await authStream.SendSettlementAsync(
                DeliverySettlementRequest.Ack(
                    delivered.DeliveryId,
                    downstreamSends: [new OutgoingTransportMessage(TargetEndpoint, null, [CommandUrn], targetPayload)],
                    downstreamPublishes: [new OutgoingTransportMessage(string.Empty, null, [], publishEnvelope)],
                    downstreamSchedules:
                    [
                        new ScheduledTransportMessage(
                            Guid.CreateVersion7(),
                            ScheduledTransportOperationKind.Send,
                            new OutgoingTransportMessage(TargetEndpoint, null, [CommandUrn], scheduledPayload),
                            DateTimeOffset.UtcNow.AddMinutes(5)),
                    ]),
                authCts.Token);

            await authStream.SendDrainAsync(authCts.Token);
            await authStream.CompleteRequestsAsync(authCts.Token);
            await foreach (ConsumeServerEvent _ in authStream.ReadEventsAsync(authCts.Token))
            {
                // Wait for server to commit the ACK transaction and close the drained stream cleanly.
            }
        }

        Assert.AreEqual(0L, await CountQueueRowsAsync(testDb.ConnectionString, model.SchemaName, ordersQueue, ct));
        Assert.AreEqual(1L, await CountQueueRowsAsync(testDb.ConnectionString, model.SchemaName, targetQueue, ct));
        Assert.AreEqual(1L, await CountQueueRowsAsync(testDb.ConnectionString, model.SchemaName, subscriberQueue, ct));
        Assert.AreEqual(1L, await CountScheduledRowsAsync(testDb.ConnectionString, ct));
        Assert.AreEqual(0, server.PoisonGuard.Count);
    }

    private static async Task AssertDownstreamAckDeniedAndRolledBackAsync(
        GrpcBrokerTransport restrictedConsumer,
        string connectionString,
        string schemaName,
        string ordersQueue,
        string targetQueue,
        string subscriberQueue,
        PoisonMessageGuard poisonGuard,
        Guid expectedMessageId,
        Func<string, DeliverySettlementRequest> buildDeniedAck,
        CancellationToken ct)
    {
        using var streamCts = CancellationTokenSource.CreateLinkedTokenSource(ct);
        streamCts.CancelAfter(TimeSpan.FromSeconds(15));

        await using IBrokerConsumeStream stream = await restrictedConsumer.OpenConsumeStreamAsync(
            CreateEndpointRegistration(OrdersEndpoint),
            streamCts.Token,
            streamCts.Token);

        ReceivedClientDelivery? delivery = await WaitForDeliveryAsync(stream, streamCts.Token);
        Assert.IsNotNull(delivery, "Expected restricted consumer to receive the queued message before ACK denial.");

        var serializer = new SystemTextJsonMessageSerializer();
        MessageEnvelope envelope = serializer.DeserializeEnvelope(delivery.EnvelopeJsonUtf8);
        Assert.AreEqual(expectedMessageId, envelope.MessageId);

        DeliverySettlementRequest deniedAck = buildDeniedAck(delivery.DeliveryId);
        await stream.SendSettlementAsync(deniedAck, streamCts.Token);

        BrokerAuthorizationException authzEx = await Assert.ThrowsExactlyAsync<BrokerAuthorizationException>(async () =>
        {
            await foreach (ConsumeServerEvent _ in stream.ReadEventsAsync(streamCts.Token))
            {
                // Drain until server closes stream with PermissionDenied.
            }
        });

        string serverDetail = authzEx.InnerException is RpcException rpcEx ? rpcEx.Status.Detail : authzEx.Message;
        Assert.IsFalse(serverDetail.Contains(TargetEndpoint, StringComparison.OrdinalIgnoreCase), $"Server detail leaked target endpoint: {serverDetail}");
        Assert.IsFalse(serverDetail.Contains(ForbiddenEventUrn, StringComparison.OrdinalIgnoreCase), $"Server detail leaked target URN: {serverDetail}");
        Assert.IsFalse(authzEx.Message.Contains("AllowSend", StringComparison.OrdinalIgnoreCase), $"Error leaked ACL rule name: {authzEx.Message}");
        Assert.IsFalse(authzEx.Message.Contains("AllowPublish", StringComparison.OrdinalIgnoreCase), $"Error leaked ACL rule name: {authzEx.Message}");
        Assert.IsFalse(authzEx.Message.Contains("AllowScheduleSend", StringComparison.OrdinalIgnoreCase), $"Error leaked ACL rule name: {authzEx.Message}");

        // Verify SQL rollback, zero downstream side effects, zero scheduler dialogs, and zero poison count.
        await WaitUntilAsync(
            async () => await CountQueueRowsAsync(connectionString, schemaName, ordersQueue, ct) == 1,
            TimeSpan.FromSeconds(5),
            "Original message remained in orders queue after ACL rollback",
            ct);

        Assert.AreEqual(0L, await CountQueueRowsAsync(connectionString, schemaName, targetQueue, ct));
        Assert.AreEqual(0L, await CountQueueRowsAsync(connectionString, schemaName, subscriberQueue, ct));
        Assert.AreEqual(0L, await CountScheduledRowsAsync(connectionString, ct));
        Assert.AreEqual(0L, await CountOpenSchedulerDialogsAsync(connectionString, ct));
        Assert.AreEqual(0, poisonGuard.Count, "ACL denial rollback must never increment PoisonMessageGuard.");
    }

    private static async Task<ReceivedClientDelivery?> WaitForDeliveryAsync(
        IBrokerConsumeStream stream,
        CancellationToken ct)
    {
        await foreach (ConsumeServerEvent serverEvent in stream.ReadEventsAsync(ct))
        {
            if (serverEvent.Kind == ConsumeServerEventKind.Delivery && serverEvent.Delivery is not null)
            {
                return serverEvent.Delivery;
            }
        }

        return null;
    }

    private static async Task RegisterSubscriberAsync(
        Uri grpcAddress,
        string apiKey,
        string endpointName,
        IReadOnlyList<string> messageTypes,
        CancellationToken ct)
    {
        using var channel = GrpcChannel.ForAddress(grpcAddress);
        var client = new ClientProto.BrokerService.BrokerServiceClient(channel);
        var headers = new Metadata
        {
            { BrokerSecurityHeaders.ApiKeyHeaderName, apiKey },
        };

        var request = new ClientProto.RegisterEndpointRequest
        {
            EndpointName = endpointName,
            ClientInstanceId = "it-sec-sub-reg",
            ApplicationName = "it-sec-sub",
            EnableNativePoisonHandling = true,
            PoisonRollbackThreshold = 3,
        };
        request.SubscribedMessageTypes.AddRange(messageTypes);

        _ = await client.RegisterEndpointAsync(request, headers: headers, cancellationToken: ct);
    }

    private static GrpcBrokerTransport CreateClientTransport(Uri grpcAddress, string apiKey)
    {
        var options = new ServiceBrokerClientOptions
        {
            ServiceAddress = grpcAddress,
            AllowInsecureCredentials = true,
            ApplicationName = "it-sec-client",
            DefaultRequestTimeout = TimeSpan.FromSeconds(10),
        };
        options.UseApiKey(apiKey);
        return new GrpcBrokerTransport(options);
    }

    private static ClientEndpointRegistration CreateEndpointRegistration(string endpointName) =>
        new(
            endpointName,
            ConcurrencyLimit: 1,
            ReceiveBatchSize: 1,
            ReceiveWaitTimeout: TimeSpan.FromSeconds(5),
            EnableNativePoisonMessageHandling: true,
            PoisonRollbackThreshold: 3,
            UnhandledMessagePolicy: UnhandledMessagePolicy.MoveToDeadLetter,
            ExpiredMessagePolicy: ExpiredMessagePolicy.Discard,
            ConsumerBindings: [],
            EndpointConsumeFilterTypes: [],
            ImmediateRetryPolicy: RetryPolicyDefinition.Disabled,
            DelayedRedeliveryPolicy: RetryPolicyDefinition.Disabled);

    private static ReadOnlyMemory<byte> CreateEnvelopeBytes(
        SystemTextJsonMessageSerializer serializer,
        Guid messageId,
        IReadOnlyList<string> messageTypes,
        string? endpointName) =>
        serializer.SerializeEnvelope(new MessageEnvelope
        {
            MessageId = messageId,
            MessageType = messageTypes[0],
            MessageTypes = messageTypes,
            SourceService = "sb://it-sec-client",
            DestinationService = string.IsNullOrEmpty(endpointName) ? null : $"sb://{endpointName}",
            SentAt = DateTimeOffset.UtcNow,
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
            Payload = JsonSerializer.SerializeToElement(new { OrderId = messageId.ToString("D") }),
        });

    private static EndpointTopologyModel FindEndpoint(ITopologyModel model, string endpointName) =>
        model.Endpoints.First(e => string.Equals(e.EndpointName, endpointName, StringComparison.OrdinalIgnoreCase));

    private static string ComputeSha256Hex(string rawKey) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(rawKey)));

    private static async Task<long> CountQueueRowsAsync(
        string connectionString,
        string schemaName,
        string queueName,
        CancellationToken ct)
    {
        string escapedSchema = SqlIdentifierValidator.EscapeBracketIdentifier(schemaName);
        string escapedQueue = SqlIdentifierValidator.EscapeBracketIdentifier(queueName);

        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand(
            $"SELECT COUNT_BIG(*) FROM {escapedSchema}.{escapedQueue} WITH (NOLOCK);",
            conn);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task<long> CountScheduledRowsAsync(string connectionString, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand("SELECT COUNT_BIG(*) FROM [sb].[ScheduledMessages];", conn);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task<long> CountOpenSchedulerDialogsAsync(string connectionString, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct);
        await using var cmd = new SqlCommand(
            """
            SELECT COUNT_BIG(*)
            FROM sys.conversation_endpoints
            WHERE far_service = @serviceUri AND state NOT IN ('CD');
            """,
            conn);
        cmd.Parameters.AddWithValue("@serviceUri", SchedulerServiceUri);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct), CultureInfo.InvariantCulture);
    }

    private static async Task WaitUntilAsync(
        Func<Task<bool>> condition,
        TimeSpan timeout,
        string description,
        CancellationToken ct)
    {
        DateTimeOffset deadline = DateTimeOffset.UtcNow + timeout;
        while (DateTimeOffset.UtcNow < deadline)
        {
            if (await condition().ConfigureAwait(false))
            {
                return;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(50), ct).ConfigureAwait(false);
        }

        Assert.Fail($"Timed out waiting for: {description}.");
    }

    private sealed class SecuritySqlTestServerHost : IAsyncDisposable
    {
        private readonly WebApplication _app;

        private SecuritySqlTestServerHost(
            WebApplication app,
            Uri grpcAddress,
            ITopologyModel topologyModel,
            PoisonMessageGuard poisonGuard)
        {
            _app = app;
            GrpcAddress = grpcAddress;
            TopologyModel = topologyModel;
            PoisonGuard = poisonGuard;
        }

        public Uri GrpcAddress { get; }
        public ITopologyModel TopologyModel { get; }
        public PoisonMessageGuard PoisonGuard { get; }

        public static async Task<SecuritySqlTestServerHost> StartAsync(
            string sqlConnectionString,
            CancellationToken ct)
        {
            WebApplicationBuilder builder = WebApplication.CreateBuilder();
            builder.Logging.SetMinimumLevel(LogLevel.Warning);

            builder.WebHost.ConfigureKestrel(kestrel =>
            {
                kestrel.Listen(IPAddress.Loopback, 0, static listen => listen.Protocols = HttpProtocols.Http1);
                kestrel.Listen(IPAddress.Loopback, 0, static listen => listen.Protocols = HttpProtocols.Http2);
            });

            builder.Services.AddServiceBrokerService(
                opt =>
                {
                    opt.ConnectionString = sqlConnectionString;
                    opt.ProvisioningMode = ProvisioningMode.AutoCreate;
                    opt.Endpoints.Add(new EndpointTopologyDefinition(OrdersEndpoint));
                    opt.Endpoints.Add(new EndpointTopologyDefinition(TargetEndpoint));
                    opt.Endpoints.Add(new EndpointTopologyDefinition(SubscriberEndpoint));
                },
                static _ => { },
                security =>
                {
                    security.Grpc.Mode = GrpcAuthMode.ApiKey;
                    security.Grpc.RequireTls = false;
                    security.Grpc.ApiKeys =
                    [
                        new ApiKeyCredentialOptions
                        {
                            Principal = "producer",
                            KeySha256 = ComputeSha256Hex(ProducerApiKey),
                            Enabled = true,
                        },
                        new ApiKeyCredentialOptions
                        {
                            Principal = "restricted-consumer",
                            KeySha256 = ComputeSha256Hex(RestrictedConsumerApiKey),
                            Enabled = true,
                        },
                        new ApiKeyCredentialOptions
                        {
                            Principal = "authorized-worker",
                            KeySha256 = ComputeSha256Hex(AuthorizedWorkerApiKey),
                            Enabled = true,
                        },
                    ];
                    security.Grpc.Policies =
                    [
                        new EndpointAclRule
                        {
                            Principal = "producer",
                            AllowSend = [OrdersEndpoint],
                            AllowRegisterEndpoint = [OrdersEndpoint, TargetEndpoint, SubscriberEndpoint],
                        },
                        new EndpointAclRule
                        {
                            Principal = "restricted-consumer",
                            AllowConsume = [OrdersEndpoint],
                            AllowRegisterEndpoint = [OrdersEndpoint],
                        },
                        new EndpointAclRule
                        {
                            Principal = "authorized-worker",
                            AllowConsume = [OrdersEndpoint],
                            AllowRegisterEndpoint = [OrdersEndpoint, TargetEndpoint, SubscriberEndpoint],
                            AllowSend = [TargetEndpoint],
                            AllowPublish = [ForbiddenEventUrn],
                            AllowScheduleSend = [TargetEndpoint],
                        },
                    ];
                });
            builder.Services.AddHealthChecks().AddServiceBrokerHealthCheck();

            WebApplication app = builder.Build();
            app.MapServiceBrokerHealthChecks();
            app.MapServiceBrokerGrpc();

            await app.StartAsync(ct).ConfigureAwait(false);

            IServer server = app.Services.GetRequiredService<IServer>();
            string[] addresses = server.Features.Get<IServerAddressesFeature>()!.Addresses.ToArray();
            var grpcUri = new Uri(addresses[1]);

            ITopologyStateProvider topologyProvider = app.Services.GetRequiredService<ITopologyStateProvider>();
            await topologyProvider.InitializeAsync(ct).ConfigureAwait(false);

            PoisonMessageGuard poisonGuard = app.Services.GetRequiredService<PoisonMessageGuard>();
            return new SecuritySqlTestServerHost(app, grpcUri, topologyProvider.CurrentModel, poisonGuard);
        }

        public async ValueTask DisposeAsync()
        {
            await _app.StopAsync(CancellationToken.None).ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
        }
    }
}
