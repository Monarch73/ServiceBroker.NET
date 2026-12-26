extern alias ClientAsm;

using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using System.Security.Cryptography;
using System.Text;
using Grpc.Core;
using Grpc.Net.Client;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Security;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Health;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Tests.Fixtures;
using ClientProto = ClientAsm::ServiceBroker.Net.Protocol.V1;

namespace ServiceBroker.Net.Tests.Integration;

/// <summary>
/// Feature #10 Wave 5 real SQL Server Testcontainers integration tests verifying multi-replica fan-out,
/// graceful teardown (standard dialog ending), crash-orphan reaping, <c>ValidateOnly</c> guardrails,
/// <c>MaxTemporaryEndpoints</c> capacity enforcement, gRPC ACL + ownership security, server-driven lease
/// renewal &amp; reconnect recovery, and <c>EnableDeadLetterQueue</c> semantics with Feature #09 <c>Fault&lt;T&gt;</c>.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed class TemporaryEndpointsSqlIntegrationTests
{
    private const string CacheSyncPrefix = "cache-sync";
    private const string CacheInvalidatedUrn = "urn:message:f10:cache-invalidated:v1";
    private const string ProcessItemUrn = "urn:message:f10:process-item:v1";
    private const string TypedFaultsEndpoint = "f10-typed-faults";
    private const string OwnerApiKey = "sb-f10-owner-key-111111111111";
    private const string OtherApiKey = "sb-f10-other-key-222222222222";
    private const string OwnerPrincipal = "cache-owner";
    private const string OtherPrincipal = "cache-other";

    private static readonly string[] ExpectedOwnerAuthKey = ["auth-owner-ok"];
    private static readonly string[] ExpectedAfterDoubleTtlKey = ["after-double-ttl"];
    private static readonly string[] ExpectedAfterReprovisionKey = ["after-reprovision"];

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task ThreeReplicaFanOut_CreatesDistinctQueuesAndDeliversAllPublishedEvents()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using TempEndpointTestServerHost server = await TempEndpointTestServerHost.StartAsync(
            testDb.ConnectionString,
            static _ => { },
            configureSecurity: null,
            initializeTopology: true,
            ct);

        const int replicaCount = 3;
        const int eventCount = 5;
        var hosts = new IHost[replicaCount];
        var states = new ReplicaCaptureState[replicaCount];
        string[] expectedSlugs = new string[replicaCount];

        try
        {
            for (int i = 0; i < replicaCount; i++)
            {
                string instanceId = $"f10-fanout-replica-{i + 1}";
                expectedSlugs[i] = TemporaryEndpointSlugGenerator.Generate(CacheSyncPrefix, instanceId);
                states[i] = new ReplicaCaptureState(eventCount);

                HostApplicationBuilder builder = CreateClientBuilder(
                    server.GrpcAddress,
                    "f10-cache-app",
                    instanceId,
                    cfg => cfg.TemporaryEndpoint(CacheSyncPrefix, ep =>
                    {
                        ep.TtlAfterDisconnect = TimeSpan.FromMinutes(2);
                        ep.ConfigureConsumer<CacheInvalidatedCaptureConsumer>();
                    }));
                builder.Services.AddSingleton(states[i]);
                hosts[i] = builder.Build();
                await hosts[i].StartAsync(ct);
            }

            string schemaName = server.TopologyModel.SchemaName;
            string servicePrefix = server.TopologyModel.ServicePrefix;

            List<TemporaryEndpointRow> rows = await ListTemporaryEndpointRowsAsync(testDb.ConnectionString, schemaName, ct);
            Assert.HasCount(replicaCount, rows);
            CollectionAssert.AreEquivalent(expectedSlugs, rows.Select(static r => r.EndpointName).ToArray());
            Assert.AreEqual(replicaCount, rows.Select(static r => r.QueueName).Distinct(StringComparer.OrdinalIgnoreCase).Count());

            foreach (TemporaryEndpointRow row in rows)
            {
                Assert.IsTrue(row.EndpointName.StartsWith("tmp-cache-sync-", StringComparison.Ordinal));
                Assert.IsNull(row.DeadLetterQueueName);
                Assert.IsNull(row.DeadLetterServiceName);
                Assert.AreEqual((byte)TemporaryEndpointState.Active, row.State);
                Assert.AreEqual(1L, await CountSqlServicesAsync(testDb.ConnectionString, row.ServiceName, ct));
                Assert.AreEqual(1L, await CountSqlQueuesAsync(testDb.ConnectionString, schemaName, row.QueueName, ct));
            }

            Assert.AreEqual(replicaCount, await CountTemporarySqlServicesAsync(testDb.ConnectionString, servicePrefix, ct));
            Assert.AreEqual(replicaCount, await CountTemporarySqlQueuesAsync(testDb.ConnectionString, schemaName, ct));

            IBus publisher = hosts[0].Services.GetRequiredService<IBus>();
            var publishedKeys = new string[eventCount];
            for (int i = 0; i < eventCount; i++)
            {
                publishedKeys[i] = $"catalog:item:{i + 1}";
                await publisher.PublishAsync(new CacheInvalidated(publishedKeys[i]), ct);
            }

            for (int i = 0; i < replicaCount; i++)
            {
                await states[i].AllReceived.Task.WaitAsync(TimeSpan.FromSeconds(20), ct);
                CollectionAssert.AreEquivalent(publishedKeys, states[i].Keys.ToArray());
            }
        }
        finally
        {
            foreach (IHost? host in hosts)
            {
                if (host is not null)
                {
                    await host.StopAsync(CancellationToken.None);
                    host.Dispose();
                }
            }
        }
    }

    [TestMethod]
    public async Task GracefulTeardown_RemovesSubscriptionsSqlObjectsAndTrackingRowWithZeroTransmissionErrors()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using TempEndpointTestServerHost server = await TempEndpointTestServerHost.StartAsync(
            testDb.ConnectionString,
            static _ => { },
            configureSecurity: null,
            initializeTopology: true,
            ct);

        const string instanceId = "f10-graceful-stop-1";
        string slug = TemporaryEndpointSlugGenerator.Generate(CacheSyncPrefix, instanceId);
        var state = new ReplicaCaptureState(1);

        HostApplicationBuilder builder = CreateClientBuilder(
            server.GrpcAddress,
            "f10-graceful-app",
            instanceId,
            cfg => cfg.TemporaryEndpoint(CacheSyncPrefix, ep =>
            {
                ep.TtlAfterDisconnect = TimeSpan.FromMinutes(2);
                ep.ConfigureConsumer<CacheInvalidatedCaptureConsumer>();
            }));
        builder.Services.AddSingleton(state);

        using IHost clientHost = builder.Build();
        await clientHost.StartAsync(ct);

        string schemaName = server.TopologyModel.SchemaName;
        List<TemporaryEndpointRow> activeRows = await ListTemporaryEndpointRowsAsync(testDb.ConnectionString, schemaName, ct);
        TemporaryEndpointRow row = activeRows.Single(r => string.Equals(r.EndpointName, slug, StringComparison.OrdinalIgnoreCase));

        Assert.IsGreaterThan(0L, await CountSubscriptionsForEndpointAsync(testDb.ConnectionString, schemaName, slug, ct));
        Assert.AreEqual(1L, await CountSqlServicesAsync(testDb.ConnectionString, row.ServiceName, ct));
        Assert.AreEqual(1L, await CountSqlQueuesAsync(testDb.ConnectionString, schemaName, row.QueueName, ct));

        IBus bus = clientHost.Services.GetRequiredService<IBus>();
        await bus.PublishAsync(new CacheInvalidated("warm-dialog"), ct);
        await state.AllReceived.Task.WaitAsync(TimeSpan.FromSeconds(15), ct);

        await clientHost.StopAsync(ct);

        Assert.AreEqual(0L, await CountSubscriptionsForEndpointAsync(testDb.ConnectionString, schemaName, slug, ct));
        Assert.AreEqual(0L, await CountSqlServicesAsync(testDb.ConnectionString, row.ServiceName, ct));
        Assert.AreEqual(0L, await CountSqlQueuesAsync(testDb.ConnectionString, schemaName, row.QueueName, ct));

        List<TemporaryEndpointRow> remainingRows = await ListTemporaryEndpointRowsAsync(testDb.ConnectionString, schemaName, ct);
        Assert.IsEmpty(remainingRows);
        Assert.AreEqual(0L, await CountTransmissionQueueErrorsAsync(testDb.ConnectionString, ct));
    }

    [TestMethod]
    public async Task CrashOrphanReaping_RemovesExpiredEndpointSubscriptionsAndSqlObjects()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using TempEndpointTestServerHost server = await TempEndpointTestServerHost.StartAsync(
            testDb.ConnectionString,
            opt =>
            {
                opt.TemporaryEndpointReaperInterval = TimeSpan.FromSeconds(1);
                opt.MaxTemporaryEndpointTtl = TimeSpan.FromMinutes(1);
            },
            configureSecurity: null,
            initializeTopology: true,
            ct);

        const string instanceId = "f10-orphan-instance-1";
        string slug = TemporaryEndpointSlugGenerator.Generate(CacheSyncPrefix, instanceId);
        string schemaName = server.TopologyModel.SchemaName;

        using (var channel = GrpcChannel.ForAddress(server.GrpcAddress))
        {
            var client = new ClientProto.BrokerService.BrokerServiceClient(channel);
            var registerRequest = new ClientProto.RegisterEndpointRequest
            {
                EndpointName = slug,
                ClientInstanceId = instanceId,
                ApplicationName = "f10-crashed-pod",
                IsTemporary = true,
                OrphanTtlSeconds = 1,
                EnableDeadLetterQueue = false,
                EnableNativePoisonHandling = true,
                PoisonRollbackThreshold = 3,
            };
            registerRequest.SubscribedMessageTypes.Add(CacheInvalidatedUrn);

            ClientProto.RegisterEndpointResponse registered = await client.RegisterEndpointAsync(registerRequest, cancellationToken: ct);
            Assert.IsTrue(registered.ProvisionedOrValidated);

            // Simulate an abrupt disconnect: open ConsumeStream, then drop the channel without draining or calling UnregisterEndpoint.
            using var streamCts = new CancellationTokenSource();
            using AsyncDuplexStreamingCall<ClientProto.ConsumeClientFrame, ClientProto.ConsumeServerFrame> stream =
                client.ConsumeStream(cancellationToken: streamCts.Token);
            await stream.RequestStream.WriteAsync(
                new ClientProto.ConsumeClientFrame
                {
                    Init = new ClientProto.ConsumeStreamInit
                    {
                        EndpointName = slug,
                        ClientInstanceId = instanceId,
                        ApplicationName = "f10-crashed-pod",
                        InitialCredits = 1,
                        ReceiveBatchSize = 1,
                        IsTemporary = true,
                    },
                },
                ct);

            await Task.Delay(TimeSpan.FromMilliseconds(200), ct);
            await streamCts.CancelAsync();
        }

        List<TemporaryEndpointRow> beforeReap = await ListTemporaryEndpointRowsAsync(testDb.ConnectionString, schemaName, ct);
        TemporaryEndpointRow orphanRow = beforeReap.Single(r => string.Equals(r.EndpointName, slug, StringComparison.OrdinalIgnoreCase));
        Assert.IsGreaterThan(0L, await CountSubscriptionsForEndpointAsync(testDb.ConnectionString, schemaName, slug, ct));

        await WaitUntilAsync(
            async () => (await ListTemporaryEndpointRowsAsync(testDb.ConnectionString, schemaName, ct)).Count == 0,
            TimeSpan.FromSeconds(15),
            "TemporaryEndpointReaperWorker reaps expired orphan endpoint",
            ct);

        Assert.AreEqual(0L, await CountSubscriptionsForEndpointAsync(testDb.ConnectionString, schemaName, slug, ct));
        Assert.AreEqual(0L, await CountSqlServicesAsync(testDb.ConnectionString, orphanRow.ServiceName, ct));
        Assert.AreEqual(0L, await CountSqlQueuesAsync(testDb.ConnectionString, schemaName, orphanRow.QueueName, ct));
        Assert.AreEqual(0L, await CountTransmissionQueueErrorsAsync(testDb.ConnectionString, ct));
    }

    [TestMethod]
    public async Task ValidateOnly_RejectsTemporaryDdlByDefaultAndAllowsWhenExplicitlyOptedIn()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);

        // Pre-provision Schema v3 so ValidateOnly validates the durable schema cleanly.
        await using (TempEndpointTestServerHost provisioner = await TempEndpointTestServerHost.StartAsync(
            testDb.ConnectionString,
            static opt => opt.ProvisioningMode = ProvisioningMode.AutoCreate,
            configureSecurity: null,
            initializeTopology: true,
            ct))
        {
            Assert.AreEqual(TopologyModel.CurrentSchemaVersion, await GetSchemaVersionAsync(testDb.ConnectionString, provisioner.TopologyModel.SchemaName, ct));
        }

        // 1. ValidateOnly + AllowTemporaryEndpointDdl = false => fail fast, zero temporary SQL objects.
        await using (TempEndpointTestServerHost restrictedServer = await TempEndpointTestServerHost.StartAsync(
            testDb.ConnectionString,
            static opt =>
            {
                opt.ProvisioningMode = ProvisioningMode.ValidateOnly;
                opt.AllowTemporaryEndpointDdl = false;
            },
            configureSecurity: null,
            initializeTopology: true,
            ct))
        {
            var rejectedState = new ReplicaCaptureState(1);
            HostApplicationBuilder rejectedBuilder = CreateClientBuilder(
                restrictedServer.GrpcAddress,
                "f10-validate-reject",
                "f10-val-reject-1",
                cfg => cfg.TemporaryEndpoint("val-reject", ep => ep.ConfigureConsumer<CacheInvalidatedCaptureConsumer>()));
            rejectedBuilder.Services.AddSingleton(rejectedState);

            using IHost rejectedClient = rejectedBuilder.Build();
            try
            {
                await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(
                    () => rejectedClient.StartAsync(ct));
            }
            finally
            {
                await rejectedClient.StopAsync(CancellationToken.None);
            }

            string schemaName = restrictedServer.TopologyModel.SchemaName;
            Assert.IsEmpty(await ListTemporaryEndpointRowsAsync(testDb.ConnectionString, schemaName, ct));
            Assert.AreEqual(0L, await CountTemporarySqlServicesAsync(testDb.ConnectionString, restrictedServer.TopologyModel.ServicePrefix, ct));
            Assert.AreEqual(0L, await CountTemporarySqlQueuesAsync(testDb.ConnectionString, schemaName, ct));
        }

        // 2. ValidateOnly + AllowTemporaryEndpointDdl = true => temporary endpoint succeeds cleanly.
        await using (TempEndpointTestServerHost optedInServer = await TempEndpointTestServerHost.StartAsync(
            testDb.ConnectionString,
            static opt =>
            {
                opt.ProvisioningMode = ProvisioningMode.ValidateOnly;
                opt.AllowTemporaryEndpointDdl = true;
            },
            configureSecurity: null,
            initializeTopology: true,
            ct))
        {
            const string instanceId = "f10-val-allow-1";
            string expectedSlug = TemporaryEndpointSlugGenerator.Generate("val-allow", instanceId);
            var allowedState = new ReplicaCaptureState(1);
            HostApplicationBuilder allowedBuilder = CreateClientBuilder(
                optedInServer.GrpcAddress,
                "f10-validate-allow",
                instanceId,
                cfg => cfg.TemporaryEndpoint("val-allow", ep => ep.ConfigureConsumer<CacheInvalidatedCaptureConsumer>()));
            allowedBuilder.Services.AddSingleton(allowedState);

            using IHost allowedClient = allowedBuilder.Build();
            await allowedClient.StartAsync(ct);
            try
            {
                string schemaName = optedInServer.TopologyModel.SchemaName;
                List<TemporaryEndpointRow> rows = await ListTemporaryEndpointRowsAsync(testDb.ConnectionString, schemaName, ct);
                Assert.HasCount(1, rows);
                Assert.AreEqual(expectedSlug, rows[0].EndpointName);
                Assert.AreEqual(1L, await CountSqlServicesAsync(testDb.ConnectionString, rows[0].ServiceName, ct));
                Assert.AreEqual(1L, await CountSqlQueuesAsync(testDb.ConnectionString, schemaName, rows[0].QueueName, ct));
            }
            finally
            {
                await allowedClient.StopAsync(CancellationToken.None);
            }
        }
    }

    [TestMethod]
    public async Task MaxTemporaryEndpoints_RejectsThirdReplicaAndAllowsSameOwnerIdempotentReRegistration()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using TempEndpointTestServerHost server = await TempEndpointTestServerHost.StartAsync(
            testDb.ConnectionString,
            static opt => opt.MaxTemporaryEndpoints = 2,
            configureSecurity: null,
            initializeTopology: true,
            ct);

        const string replica1InstanceId = "f10-cap-replica-1";
        const string replica2InstanceId = "f10-cap-replica-2";
        const string replica3InstanceId = "f10-cap-replica-3";
        string replica1Slug = TemporaryEndpointSlugGenerator.Generate(CacheSyncPrefix, replica1InstanceId);

        HostApplicationBuilder builder1 = CreateClientBuilder(
            server.GrpcAddress,
            "f10-cap-app",
            replica1InstanceId,
            cfg => cfg.TemporaryEndpoint(CacheSyncPrefix, ep => ep.ConfigureConsumer<CacheInvalidatedCaptureConsumer>()));
        builder1.Services.AddSingleton(new ReplicaCaptureState(1));

        HostApplicationBuilder builder2 = CreateClientBuilder(
            server.GrpcAddress,
            "f10-cap-app",
            replica2InstanceId,
            cfg => cfg.TemporaryEndpoint(CacheSyncPrefix, ep => ep.ConfigureConsumer<CacheInvalidatedCaptureConsumer>()));
        builder2.Services.AddSingleton(new ReplicaCaptureState(1));

        HostApplicationBuilder builder3 = CreateClientBuilder(
            server.GrpcAddress,
            "f10-cap-app",
            replica3InstanceId,
            cfg => cfg.TemporaryEndpoint(CacheSyncPrefix, ep => ep.ConfigureConsumer<CacheInvalidatedCaptureConsumer>()));
        builder3.Services.AddSingleton(new ReplicaCaptureState(1));

        using IHost host1 = builder1.Build();
        using IHost host2 = builder2.Build();
        using IHost host3 = builder3.Build();

        await host1.StartAsync(ct);
        await host2.StartAsync(ct);
        try
        {
            string schemaName = server.TopologyModel.SchemaName;
            Assert.HasCount(2, await ListTemporaryEndpointRowsAsync(testDb.ConnectionString, schemaName, ct));

            TemporaryEndpointLimitExceededException limitEx = await Assert.ThrowsExactlyAsync<TemporaryEndpointLimitExceededException>(
                () => host3.StartAsync(ct));
            Assert.IsInstanceOfType<RpcException>(limitEx.InnerException);
            Assert.AreEqual(StatusCode.ResourceExhausted, ((RpcException)limitEx.InnerException).StatusCode);

            // Re-registering replica #1 by the same owner succeeds idempotently even while at the cap of 2.
            using var channel = GrpcChannel.ForAddress(server.GrpcAddress);
            var client = new ClientProto.BrokerService.BrokerServiceClient(channel);
            ClientProto.RegisterEndpointResponse renewed = await client.RegisterEndpointAsync(
                new ClientProto.RegisterEndpointRequest
                {
                    EndpointName = replica1Slug,
                    ClientInstanceId = replica1InstanceId,
                    ApplicationName = "f10-cap-app",
                    IsTemporary = true,
                    OrphanTtlSeconds = 120,
                    EnableDeadLetterQueue = false,
                    EnableNativePoisonHandling = true,
                    PoisonRollbackThreshold = 3,
                },
                cancellationToken: ct);
            Assert.IsTrue(renewed.ProvisionedOrValidated);
            Assert.HasCount(2, await ListTemporaryEndpointRowsAsync(testDb.ConnectionString, schemaName, ct));
        }
        finally
        {
            await host3.StopAsync(CancellationToken.None);
            await host2.StopAsync(CancellationToken.None);
            await host1.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task GrpcAuthAndOwnership_AllowsOwnerLifecycleAndDeniesOtherPrincipalOrInstance()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using TempEndpointTestServerHost server = await TempEndpointTestServerHost.StartAsync(
            testDb.ConnectionString,
            static _ => { },
            security =>
            {
                security.Grpc.Mode = GrpcAuthMode.ApiKey;
                security.Grpc.RequireTls = false;
                security.Grpc.ImplicitRegisterEndpointForConsumers = true;
                security.Grpc.ApiKeys =
                [
                    new ApiKeyCredentialOptions
                    {
                        Principal = OwnerPrincipal,
                        KeySha256 = ComputeSha256Hex(OwnerApiKey),
                        Enabled = true,
                    },
                    new ApiKeyCredentialOptions
                    {
                        Principal = OtherPrincipal,
                        KeySha256 = ComputeSha256Hex(OtherApiKey),
                        Enabled = true,
                    },
                ];
                security.Grpc.Policies =
                [
                    new EndpointAclRule
                    {
                        Principal = OwnerPrincipal,
                        AllowConsume = ["tmp-cache-sync-*"],
                        AllowPublish = [CacheInvalidatedUrn],
                    },
                    new EndpointAclRule
                    {
                        Principal = OtherPrincipal,
                        AllowConsume = ["tmp-cache-sync-*"],
                    },
                ];
            },
            initializeTopology: true,
            ct);

        const string ownerInstanceId = "f10-auth-owner-1";
        string slug = TemporaryEndpointSlugGenerator.Generate(CacheSyncPrefix, ownerInstanceId);

        var ownerState = new ReplicaCaptureState(1);
        HostApplicationBuilder ownerBuilder = CreateClientBuilder(
            server.GrpcAddress,
            "f10-auth-owner-app",
            ownerInstanceId,
            cfg => cfg.TemporaryEndpoint(CacheSyncPrefix, ep => ep.ConfigureConsumer<CacheInvalidatedCaptureConsumer>()),
            OwnerApiKey);
        ownerBuilder.Services.AddSingleton(ownerState);

        using IHost activeOwnerHost = ownerBuilder.Build();
        await activeOwnerHost.StartAsync(ct);
        try
        {
            using var channel = GrpcChannel.ForAddress(server.GrpcAddress);
            var rawClient = new ClientProto.BrokerService.BrokerServiceClient(channel);
            var otherHeaders = new Metadata
            {
                { BrokerSecurityHeaders.ApiKeyHeaderName, OtherApiKey },
            };
            var ownerHeaders = new Metadata
            {
                { BrokerSecurityHeaders.ApiKeyHeaderName, OwnerApiKey },
            };

            // 1. Different principal denied on UnregisterEndpoint.
            RpcException unregisterOtherPrincipalEx = await Assert.ThrowsExactlyAsync<RpcException>(async () =>
                await rawClient.UnregisterEndpointAsync(
                    new ClientProto.UnregisterEndpointRequest
                    {
                        EndpointName = slug,
                        ClientInstanceId = ownerInstanceId,
                    },
                    headers: otherHeaders,
                    cancellationToken: ct));
            Assert.AreEqual(StatusCode.PermissionDenied, unregisterOtherPrincipalEx.StatusCode);

            // 2. Same principal with different OwnerInstanceId denied on UnregisterEndpoint.
            RpcException unregisterOtherInstanceEx = await Assert.ThrowsExactlyAsync<RpcException>(async () =>
                await rawClient.UnregisterEndpointAsync(
                    new ClientProto.UnregisterEndpointRequest
                    {
                        EndpointName = slug,
                        ClientInstanceId = "f10-auth-impostor-instance",
                    },
                    headers: ownerHeaders,
                    cancellationToken: ct));
            Assert.AreEqual(StatusCode.PermissionDenied, unregisterOtherInstanceEx.StatusCode);

            // 3. Different principal denied on re-register.
            RpcException reregisterEx = await Assert.ThrowsExactlyAsync<RpcException>(async () =>
                await rawClient.RegisterEndpointAsync(
                    new ClientProto.RegisterEndpointRequest
                    {
                        EndpointName = slug,
                        ClientInstanceId = ownerInstanceId,
                        ApplicationName = "f10-auth-other-app",
                        IsTemporary = true,
                        OrphanTtlSeconds = 60,
                        EnableDeadLetterQueue = false,
                        EnableNativePoisonHandling = true,
                        PoisonRollbackThreshold = 3,
                    },
                    headers: otherHeaders,
                    cancellationToken: ct));
            Assert.AreEqual(StatusCode.PermissionDenied, reregisterEx.StatusCode);

            // 4. Different principal denied on ConsumeStream.
            using AsyncDuplexStreamingCall<ClientProto.ConsumeClientFrame, ClientProto.ConsumeServerFrame> stolenStream =
                rawClient.ConsumeStream(headers: otherHeaders, cancellationToken: ct);
            await stolenStream.RequestStream.WriteAsync(
                new ClientProto.ConsumeClientFrame
                {
                    Init = new ClientProto.ConsumeStreamInit
                    {
                        EndpointName = slug,
                        ClientInstanceId = ownerInstanceId,
                        ApplicationName = "f10-auth-other-app",
                        InitialCredits = 1,
                        ReceiveBatchSize = 1,
                        IsTemporary = true,
                    },
                },
                ct);
            await stolenStream.RequestStream.CompleteAsync();

            RpcException consumeEx = await Assert.ThrowsExactlyAsync<RpcException>(async () =>
            {
                while (await stolenStream.ResponseStream.MoveNext(ct))
                {
                    // Expect PermissionDenied.
                }
            });
            Assert.AreEqual(StatusCode.PermissionDenied, consumeEx.StatusCode);

            // 5. Same principal with different OwnerInstanceId denied on ConsumeStream.
            using AsyncDuplexStreamingCall<ClientProto.ConsumeClientFrame, ClientProto.ConsumeServerFrame> otherInstStream =
                rawClient.ConsumeStream(headers: ownerHeaders, cancellationToken: ct);
            await otherInstStream.RequestStream.WriteAsync(
                new ClientProto.ConsumeClientFrame
                {
                    Init = new ClientProto.ConsumeStreamInit
                    {
                        EndpointName = slug,
                        ClientInstanceId = "f10-auth-impostor-instance",
                        ApplicationName = "f10-auth-owner-app",
                        InitialCredits = 1,
                        ReceiveBatchSize = 1,
                        IsTemporary = true,
                    },
                },
                ct);
            await otherInstStream.RequestStream.CompleteAsync();

            RpcException otherInstConsumeEx = await Assert.ThrowsExactlyAsync<RpcException>(async () =>
            {
                while (await otherInstStream.ResponseStream.MoveNext(ct))
                {
                    // Expect PermissionDenied.
                }
            });
            Assert.AreEqual(StatusCode.PermissionDenied, otherInstConsumeEx.StatusCode);

            // 6. Owning principal still consumes cleanly on its temporary endpoint.
            IBus ownerBus = activeOwnerHost.Services.GetRequiredService<IBus>();
            await ownerBus.PublishAsync(new CacheInvalidated("auth-owner-ok"), ct);
            await ownerState.AllReceived.Task.WaitAsync(TimeSpan.FromSeconds(15), ct);
            CollectionAssert.AreEqual(ExpectedOwnerAuthKey, ownerState.Keys.ToArray());
        }
        finally
        {
            // Owner shuts down and unregisters cleanly.
            await activeOwnerHost.StopAsync(CancellationToken.None);
        }

        Assert.IsEmpty(await ListTemporaryEndpointRowsAsync(testDb.ConnectionString, server.TopologyModel.SchemaName, ct));
    }

    [TestMethod]
    public async Task LeaseRenewalAndReconnectRecovery_KeepsIdleConsumerAlivePastDoubleTtlAndReprovisionsAfterReap()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using TempEndpointTestServerHost server = await TempEndpointTestServerHost.StartAsync(
            testDb.ConnectionString,
            static opt =>
            {
                opt.TemporaryEndpointReaperInterval = TimeSpan.FromSeconds(1);
                opt.MaxTemporaryEndpointTtl = TimeSpan.FromMinutes(1);
            },
            configureSecurity: null,
            initializeTopology: true,
            ct);

        const string instanceId = "f10-lease-instance-1";
        string slug = TemporaryEndpointSlugGenerator.Generate(CacheSyncPrefix, instanceId);
        string schemaName = server.TopologyModel.SchemaName;

        var firstState = new ReplicaCaptureState(1);
        HostApplicationBuilder firstBuilder = CreateClientBuilder(
            server.GrpcAddress,
            "f10-lease-app",
            instanceId,
            cfg => cfg.TemporaryEndpoint(CacheSyncPrefix, ep =>
            {
                ep.TtlAfterDisconnect = TimeSpan.FromSeconds(3);
                ep.ConfigureConsumer<CacheInvalidatedCaptureConsumer>();
            }));
        firstBuilder.Services.AddSingleton(firstState);

        using (IHost firstHost = firstBuilder.Build())
        {
            await firstHost.StartAsync(ct);
            try
            {
                TemporaryEndpointRow initial = (await ListTemporaryEndpointRowsAsync(testDb.ConnectionString, schemaName, ct))
                    .Single(r => string.Equals(r.EndpointName, slug, StringComparison.OrdinalIgnoreCase));

                // Remain idle for > 2x TTL (3s) so server-driven lease renewal advances ExpiresAtUtc multiple times.
                DateTimeOffset stayAliveUntil = DateTimeOffset.UtcNow.AddSeconds(7);
                while (DateTimeOffset.UtcNow < stayAliveUntil)
                {
                    await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
                }

                List<TemporaryEndpointRow> afterIdleRows = await ListTemporaryEndpointRowsAsync(testDb.ConnectionString, schemaName, ct);
                TemporaryEndpointRow renewed = afterIdleRows.Single(r => string.Equals(r.EndpointName, slug, StringComparison.OrdinalIgnoreCase));
                Assert.IsGreaterThan(initial.ExpiresAtUtc, renewed.ExpiresAtUtc);

                IBus bus = firstHost.Services.GetRequiredService<IBus>();
                await bus.PublishAsync(new CacheInvalidated("after-double-ttl"), ct);
                await firstState.AllReceived.Task.WaitAsync(TimeSpan.FromSeconds(15), ct);
                CollectionAssert.AreEqual(ExpectedAfterDoubleTtlKey, firstState.Keys.ToArray());
            }
            finally
            {
                await firstHost.StopAsync(CancellationToken.None);
            }
        }

        // Simulate an orphaned registration getting reaped, then reconnect with the same ClientInstanceId and verify clean re-provisioning.
        using (var channel = GrpcChannel.ForAddress(server.GrpcAddress))
        {
            var rawClient = new ClientProto.BrokerService.BrokerServiceClient(channel);
            await rawClient.RegisterEndpointAsync(
                new ClientProto.RegisterEndpointRequest
                {
                    EndpointName = slug,
                    ClientInstanceId = instanceId,
                    ApplicationName = "f10-lease-app",
                    IsTemporary = true,
                    OrphanTtlSeconds = 1,
                    EnableDeadLetterQueue = false,
                    EnableNativePoisonHandling = true,
                    PoisonRollbackThreshold = 3,
                },
                cancellationToken: ct);
        }

        await WaitUntilAsync(
            async () => (await ListTemporaryEndpointRowsAsync(testDb.ConnectionString, schemaName, ct)).Count == 0,
            TimeSpan.FromSeconds(15),
            "Orphaned endpoint reaped before reconnect",
            ct);

        var reconnectedState = new ReplicaCaptureState(1);
        HostApplicationBuilder reconnectedBuilder = CreateClientBuilder(
            server.GrpcAddress,
            "f10-lease-app",
            instanceId,
            cfg => cfg.TemporaryEndpoint(CacheSyncPrefix, ep =>
            {
                ep.TtlAfterDisconnect = TimeSpan.FromSeconds(10);
                ep.ConfigureConsumer<CacheInvalidatedCaptureConsumer>();
            }));
        reconnectedBuilder.Services.AddSingleton(reconnectedState);

        using IHost reconnectedHost = reconnectedBuilder.Build();
        await reconnectedHost.StartAsync(ct);
        try
        {
            TemporaryEndpointRow reprovisioned = (await ListTemporaryEndpointRowsAsync(testDb.ConnectionString, schemaName, ct))
                .Single(r => string.Equals(r.EndpointName, slug, StringComparison.OrdinalIgnoreCase));
            Assert.AreEqual(1L, await CountSqlServicesAsync(testDb.ConnectionString, reprovisioned.ServiceName, ct));
            Assert.AreEqual(1L, await CountSqlQueuesAsync(testDb.ConnectionString, schemaName, reprovisioned.QueueName, ct));

            IBus bus = reconnectedHost.Services.GetRequiredService<IBus>();
            await bus.PublishAsync(new CacheInvalidated("after-reprovision"), ct);
            await reconnectedState.AllReceived.Task.WaitAsync(TimeSpan.FromSeconds(15), ct);
            CollectionAssert.AreEqual(ExpectedAfterReprovisionKey, reconnectedState.Keys.ToArray());
        }
        finally
        {
            await reconnectedHost.StopAsync(CancellationToken.None);
        }
    }

    [TestMethod]
    public async Task EnableDeadLetterQueueFalseVsTrue_SkipsOrWritesDlqWhileAlwaysPublishingFaults()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using TempEndpointTestServerHost server = await TempEndpointTestServerHost.StartAsync(
            testDb.ConnectionString,
            static _ => { },
            configureSecurity: null,
            initializeTopology: true,
            ct);

        string schemaName = server.TopologyModel.SchemaName;

        // 1. EnableDeadLetterQueue = false + PublishFaults = true: no _dlq queue/service created, Fault<T> still published.
        const string noDlqInstanceId = "f10-no-dlq-1";
        string noDlqSlug = TemporaryEndpointSlugGenerator.Generate("no-dlq", noDlqInstanceId);
        var noDlqFaultStore = new SingleProcessItemFaultStore();

        HostApplicationBuilder noDlqBuilder = CreateClientBuilder(
            server.GrpcAddress,
            "f10-dlq-false-app",
            noDlqInstanceId,
            cfg =>
            {
                cfg.TemporaryEndpoint("no-dlq", ep =>
                {
                    ep.EnableDeadLetterQueue = false;
                    ep.PublishFaults = true;
                    ep.UseImmediateRetry(static r => r.None());
                    ep.UseDelayedRedelivery(static d => d.None());
                    ep.ConfigureConsumer<AlwaysFailingProcessItemConsumer>();
                });
                cfg.ReceiveEndpoint(TypedFaultsEndpoint, ep =>
                    ep.ConfigureConsumer<ProcessItemFaultCaptureConsumer>());
            });
        noDlqBuilder.Services.AddSingleton(noDlqFaultStore);

        using (IHost noDlqHost = noDlqBuilder.Build())
        {
            await noDlqHost.StartAsync(ct);
            try
            {
                TemporaryEndpointRow noDlqRow = (await ListTemporaryEndpointRowsAsync(testDb.ConnectionString, schemaName, ct))
                    .Single(r => string.Equals(r.EndpointName, noDlqSlug, StringComparison.OrdinalIgnoreCase));
                Assert.IsNull(noDlqRow.DeadLetterQueueName);
                Assert.IsNull(noDlqRow.DeadLetterServiceName);

                string expectedNoDlqQueue = TopologyModel.FormatEndpointDeadLetterQueueName(noDlqSlug);
                string expectedNoDlqService = TopologyModel.FormatEndpointDeadLetterServiceUri(server.TopologyModel.ServicePrefix, noDlqSlug);
                Assert.AreEqual(0L, await CountSqlQueuesAsync(testDb.ConnectionString, schemaName, expectedNoDlqQueue, ct));
                Assert.AreEqual(0L, await CountSqlServicesAsync(testDb.ConnectionString, expectedNoDlqService, ct));

                IBus bus = noDlqHost.Services.GetRequiredService<IBus>();
                ISendEndpoint target = await bus.GetSendEndpointAsync(noDlqSlug, ct);
                await target.SendAsync(new ProcessItem("ITEM-NO-DLQ"), ct);

                ConsumeContext<Fault<ProcessItem>> faultCtx = await noDlqFaultStore.Fault.Task.WaitAsync(TimeSpan.FromSeconds(20), ct);
                Assert.AreEqual("ITEM-NO-DLQ", faultCtx.Message.Message.ItemId);
                Assert.AreEqual(noDlqSlug, faultCtx.Message.Host.EndpointName);

                await WaitUntilAsync(
                    async () => await CountQueueRowsAsync(testDb.ConnectionString, schemaName, noDlqRow.QueueName, ct) == 0,
                    TimeSpan.FromSeconds(10),
                    "Primary queue drained cleanly after skipping DLQ write",
                    ct);
                Assert.AreEqual(0L, await CountTransmissionQueueErrorsAsync(testDb.ConnectionString, ct));
            }
            finally
            {
                await noDlqHost.StopAsync(CancellationToken.None);
            }
        }

        // 2. EnableDeadLetterQueue = true + PublishFaults = true: paired _dlq created, populated on terminal failure, and dropped on StopAsync.
        const string withDlqInstanceId = "f10-with-dlq-1";
        string withDlqSlug = TemporaryEndpointSlugGenerator.Generate("with-dlq", withDlqInstanceId);
        var withDlqFaultStore = new SingleProcessItemFaultStore();

        HostApplicationBuilder withDlqBuilder = CreateClientBuilder(
            server.GrpcAddress,
            "f10-dlq-true-app",
            withDlqInstanceId,
            cfg =>
            {
                cfg.TemporaryEndpoint("with-dlq", ep =>
                {
                    ep.EnableDeadLetterQueue = true;
                    ep.PublishFaults = true;
                    ep.UseImmediateRetry(static r => r.None());
                    ep.UseDelayedRedelivery(static d => d.None());
                    ep.ConfigureConsumer<AlwaysFailingProcessItemConsumer>();
                });
                cfg.ReceiveEndpoint(TypedFaultsEndpoint, ep =>
                    ep.ConfigureConsumer<ProcessItemFaultCaptureConsumer>());
            });
        withDlqBuilder.Services.AddSingleton(withDlqFaultStore);

        using IHost withDlqHost = withDlqBuilder.Build();
        await withDlqHost.StartAsync(ct);

        TemporaryEndpointRow withDlqRow = (await ListTemporaryEndpointRowsAsync(testDb.ConnectionString, schemaName, ct))
            .Single(r => string.Equals(r.EndpointName, withDlqSlug, StringComparison.OrdinalIgnoreCase));
        Assert.IsNotNull(withDlqRow.DeadLetterQueueName);
        Assert.IsNotNull(withDlqRow.DeadLetterServiceName);
        Assert.AreEqual(1L, await CountSqlQueuesAsync(testDb.ConnectionString, schemaName, withDlqRow.DeadLetterQueueName, ct));
        Assert.AreEqual(1L, await CountSqlServicesAsync(testDb.ConnectionString, withDlqRow.DeadLetterServiceName, ct));

        IBus withDlqBus = withDlqHost.Services.GetRequiredService<IBus>();
        ISendEndpoint withDlqTarget = await withDlqBus.GetSendEndpointAsync(withDlqSlug, ct);
        await withDlqTarget.SendAsync(new ProcessItem("ITEM-WITH-DLQ"), ct);

        ConsumeContext<Fault<ProcessItem>> withDlqFault = await withDlqFaultStore.Fault.Task.WaitAsync(TimeSpan.FromSeconds(20), ct);
        Assert.AreEqual("ITEM-WITH-DLQ", withDlqFault.Message.Message.ItemId);

        await WaitUntilAsync(
            async () => await CountDlqRowsAsync(
                testDb.ConnectionString,
                schemaName,
                withDlqRow.DeadLetterQueueName,
                server.TopologyModel.DlqMessageTypeUri,
                ct) == 1,
            TimeSpan.FromSeconds(10),
            "Exactly 1 DLQ row written to temporary endpoint paired DLQ",
            ct);

        await withDlqHost.StopAsync(ct);

        Assert.AreEqual(0L, await CountSqlQueuesAsync(testDb.ConnectionString, schemaName, withDlqRow.QueueName, ct));
        Assert.AreEqual(0L, await CountSqlServicesAsync(testDb.ConnectionString, withDlqRow.ServiceName, ct));
        Assert.AreEqual(0L, await CountSqlQueuesAsync(testDb.ConnectionString, schemaName, withDlqRow.DeadLetterQueueName, ct));
        Assert.AreEqual(0L, await CountSqlServicesAsync(testDb.ConnectionString, withDlqRow.DeadLetterServiceName, ct));
        Assert.IsEmpty(await ListTemporaryEndpointRowsAsync(testDb.ConnectionString, schemaName, ct));
        Assert.AreEqual(0L, await CountTransmissionQueueErrorsAsync(testDb.ConnectionString, ct));
    }

    private static HostApplicationBuilder CreateClientBuilder(
        Uri grpcAddress,
        string applicationName,
        string clientInstanceId,
        Action<IServiceBrokerClientConfigurator> configure,
        string? apiKey = null)
    {
        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.Services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = grpcAddress;
                opt.ApplicationName = applicationName;
                opt.ClientInstanceId = clientInstanceId;
                opt.ShutdownTimeout = TimeSpan.FromSeconds(5);
                opt.DefaultRequestTimeout = TimeSpan.FromSeconds(10);
                opt.ReconnectMinDelay = TimeSpan.FromMilliseconds(150);
                opt.ReconnectMaxDelay = TimeSpan.FromMilliseconds(500);
                if (apiKey is not null)
                {
                    opt.AllowInsecureCredentials = true;
                    opt.UseApiKey(apiKey);
                }
            });
            configure(cfg);
        });

        return builder;
    }

    private static string ComputeSha256Hex(string rawKey) =>
        Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(rawKey)));

    private static async Task<List<TemporaryEndpointRow>> ListTemporaryEndpointRowsAsync(
        string connectionString,
        string schemaName,
        CancellationToken ct)
    {
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.TemporaryEndpointsTableName);
        var rows = new List<TemporaryEndpointRow>();

        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using var cmd = new SqlCommand(
            $"""
             SELECT
                 [EndpointName],
                 [QueueName],
                 [ServiceName],
                 [DeadLetterQueueName],
                 [DeadLetterServiceName],
                 [OwnerInstanceId],
                 [OwnerPrincipalId],
                 [State],
                 [ExpiresAtUtc]
             FROM {tableName}
             ORDER BY [EndpointName];
             """,
            conn);

        await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
        while (await reader.ReadAsync(ct).ConfigureAwait(false))
        {
            DateTime expiresUtc = DateTime.SpecifyKind(reader.GetDateTime(8), DateTimeKind.Utc);
            rows.Add(new TemporaryEndpointRow(
                reader.GetString(0),
                reader.GetString(1),
                reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                reader.GetString(5),
                reader.IsDBNull(6) ? null : reader.GetString(6),
                reader.GetByte(7),
                new DateTimeOffset(expiresUtc)));
        }

        return rows;
    }

    private static async Task<int> GetSchemaVersionAsync(
        string connectionString,
        string schemaName,
        CancellationToken ct)
    {
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.SchemaVersionsTableName);
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using var cmd = new SqlCommand($"SELECT MAX([Version]) FROM {tableName};", conn);
        return Convert.ToInt32(await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false), CultureInfo.InvariantCulture);
    }

    private static async Task<long> CountSqlServicesAsync(string connectionString, string serviceName, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using var cmd = new SqlCommand("SELECT COUNT_BIG(*) FROM sys.services WHERE name = @serviceName;", conn);
        cmd.Parameters.AddWithValue("@serviceName", serviceName);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false), CultureInfo.InvariantCulture);
    }

    private static async Task<long> CountSqlQueuesAsync(string connectionString, string schemaName, string queueName, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using var cmd = new SqlCommand(
            """
            SELECT COUNT_BIG(*)
            FROM sys.service_queues AS q
            INNER JOIN sys.schemas AS s ON q.schema_id = s.schema_id
            WHERE s.name = @schemaName AND q.name = @queueName;
            """,
            conn);
        cmd.Parameters.AddWithValue("@schemaName", schemaName);
        cmd.Parameters.AddWithValue("@queueName", queueName);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false), CultureInfo.InvariantCulture);
    }

    private static async Task<long> CountTemporarySqlServicesAsync(string connectionString, string servicePrefix, CancellationToken ct)
    {
        string pattern = $"{servicePrefix.TrimEnd('/')}/services/tmp-%";
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using var cmd = new SqlCommand("SELECT COUNT_BIG(*) FROM sys.services WHERE name LIKE @pattern;", conn);
        cmd.Parameters.AddWithValue("@pattern", pattern);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false), CultureInfo.InvariantCulture);
    }

    private static async Task<long> CountTemporarySqlQueuesAsync(string connectionString, string schemaName, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using var cmd = new SqlCommand(
            """
            SELECT COUNT_BIG(*)
            FROM sys.service_queues AS q
            INNER JOIN sys.schemas AS s ON q.schema_id = s.schema_id
            WHERE s.name = @schemaName AND q.name LIKE N'q\_tmp\_%' ESCAPE N'\';
            """,
            conn);
        cmd.Parameters.AddWithValue("@schemaName", schemaName);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false), CultureInfo.InvariantCulture);
    }

    private static async Task<long> CountSubscriptionsForEndpointAsync(
        string connectionString,
        string schemaName,
        string endpointName,
        CancellationToken ct)
    {
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.SubscriptionsTableName);
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using var cmd = new SqlCommand($"SELECT COUNT_BIG(*) FROM {tableName} WHERE [EndpointName] = @endpointName;", conn);
        cmd.Parameters.AddWithValue("@endpointName", endpointName);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false), CultureInfo.InvariantCulture);
    }

    private static async Task<long> CountTransmissionQueueErrorsAsync(string connectionString, CancellationToken ct)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using var cmd = new SqlCommand(
            "SELECT COUNT_BIG(*) FROM sys.transmission_queue WHERE transmission_status IS NOT NULL AND transmission_status <> N'';",
            conn);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false), CultureInfo.InvariantCulture);
    }

    private static async Task<long> CountQueueRowsAsync(
        string connectionString,
        string schemaName,
        string queueName,
        CancellationToken ct)
    {
        string escapedQueue = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, queueName);
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using var cmd = new SqlCommand($"SELECT COUNT_BIG(*) FROM {escapedQueue} WITH (NOLOCK);", conn);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false), CultureInfo.InvariantCulture);
    }

    private static async Task<long> CountDlqRowsAsync(
        string connectionString,
        string schemaName,
        string dlqQueueName,
        string dlqMessageTypeUri,
        CancellationToken ct)
    {
        string escapedQueue = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, dlqQueueName);
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync(ct).ConfigureAwait(false);
        await using var cmd = new SqlCommand(
            $"SELECT COUNT_BIG(*) FROM {escapedQueue} WITH (NOLOCK) WHERE message_type_name = @msgType;",
            conn);
        cmd.Parameters.AddWithValue("@msgType", dlqMessageTypeUri);
        return Convert.ToInt64(await cmd.ExecuteScalarAsync(ct).ConfigureAwait(false), CultureInfo.InvariantCulture);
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

            await Task.Delay(TimeSpan.FromMilliseconds(100), ct).ConfigureAwait(false);
        }

        Assert.Fail($"Timed out waiting for: {description}.");
    }

    private sealed record TemporaryEndpointRow(
        string EndpointName,
        string QueueName,
        string ServiceName,
        string? DeadLetterQueueName,
        string? DeadLetterServiceName,
        string OwnerInstanceId,
        string? OwnerPrincipalId,
        byte State,
        DateTimeOffset ExpiresAtUtc);

    [MessageType(CacheInvalidatedUrn)]
    private sealed record CacheInvalidated(string CacheKey);

    [MessageType(ProcessItemUrn)]
    private sealed record ProcessItem(string ItemId);

    private sealed class ReplicaCaptureState(int expectedCount)
    {
        private readonly int _expectedCount = expectedCount;
        private int _receivedCount;

        public ConcurrentQueue<string> Keys { get; } = new();

        public TaskCompletionSource AllReceived { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public void Record(string cacheKey)
        {
            Keys.Enqueue(cacheKey);
            if (Interlocked.Increment(ref _receivedCount) == _expectedCount)
            {
                AllReceived.TrySetResult();
            }
        }
    }

    private sealed class CacheInvalidatedCaptureConsumer(ReplicaCaptureState state) : IConsumer<CacheInvalidated>
    {
        public Task ConsumeAsync(ConsumeContext<CacheInvalidated> context, CancellationToken cancellationToken = default)
        {
            state.Record(context.Message.CacheKey);
            return Task.CompletedTask;
        }
    }

    private sealed class SingleProcessItemFaultStore
    {
        public TaskCompletionSource<ConsumeContext<Fault<ProcessItem>>> Fault { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    private sealed class AlwaysFailingProcessItemConsumer : IConsumer<ProcessItem>
    {
        public Task ConsumeAsync(ConsumeContext<ProcessItem> context, CancellationToken cancellationToken = default) =>
            throw new InvalidOperationException($"Forced terminal failure for item '{context.Message.ItemId}'.");
    }

    private sealed class ProcessItemFaultCaptureConsumer(SingleProcessItemFaultStore store) : IConsumer<Fault<ProcessItem>>
    {
        public Task ConsumeAsync(ConsumeContext<Fault<ProcessItem>> context, CancellationToken cancellationToken = default)
        {
            store.Fault.TrySetResult(context);
            return Task.CompletedTask;
        }
    }

    private sealed class TempEndpointTestServerHost : IAsyncDisposable
    {
        private readonly WebApplication _app;
        private readonly ITopologyStateProvider _topologyProvider;

        private TempEndpointTestServerHost(
            WebApplication app,
            Uri grpcAddress,
            ITopologyStateProvider topologyProvider)
        {
            _app = app;
            GrpcAddress = grpcAddress;
            _topologyProvider = topologyProvider;
        }

        public Uri GrpcAddress { get; }

        public ITopologyModel TopologyModel => _topologyProvider.CurrentModel;

        public static async Task<TempEndpointTestServerHost> StartAsync(
            string sqlConnectionString,
            Action<SqlServerTransportOptions> configureSql,
            Action<BrokerSecurityOptions>? configureSecurity,
            bool initializeTopology,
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
                    opt.ReceiveWaitTimeout = TimeSpan.FromMilliseconds(250);
                    configureSql(opt);
                },
                static _ => { },
                configureSecurity);
            builder.Services.AddHealthChecks().AddServiceBrokerHealthCheck();

            WebApplication app = builder.Build();
            app.MapServiceBrokerHealthChecks();
            app.MapServiceBrokerGrpc();

            await app.StartAsync(ct).ConfigureAwait(false);

            IServer server = app.Services.GetRequiredService<IServer>();
            string[] addresses = server.Features.Get<IServerAddressesFeature>()!.Addresses.ToArray();
            var grpcUri = new Uri(addresses[1]);

            ITopologyStateProvider topologyProvider = app.Services.GetRequiredService<ITopologyStateProvider>();
            if (initializeTopology)
            {
                await topologyProvider.InitializeAsync(ct).ConfigureAwait(false);
            }

            return new TempEndpointTestServerHost(app, grpcUri, topologyProvider);
        }

        public async ValueTask DisposeAsync()
        {
            await _app.StopAsync(CancellationToken.None).ConfigureAwait(false);
            await _app.DisposeAsync().ConfigureAwait(false);
        }
    }
}
