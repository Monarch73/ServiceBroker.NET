extern alias ClientAsm;

using System.Data;
using System.Net;
using System.Text;
using System.Text.Json;
using Google.Protobuf;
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
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;
using ServiceBroker.Net.Tests.Fixtures;
using ClientProto = ClientAsm::ServiceBroker.Net.Protocol.V1;

namespace ServiceBroker.Net.Tests.Integration;

/// <summary>
/// Verifies topic and header routing against SQL Server 2022: T-SQL and .NET matcher parity, <c>sp_Publish</c> filtering,
/// routing key validation, binding persistence, and alternate endpoint routing over gRPC.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Integration)]
public sealed class SubscriptionRoutingSqlIntegrationTests
{
    private const string Schema = TopologyModel.DefaultSchemaName;
    private const string Urn = "urn:message:it-routing:order:v1";
    private const string OtherUrn = "urn:message:it-routing:other:v1";
    private const string SpecialUrn = "urn:message:it-routing:special:v1";

    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task MatchRoutingKeyFunction_GeneratedMatrix_AgreesWithSubscriptionRouteMatcher()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await ProvisionAsync(ct);

        string[] patterns =
        [
            .. Combine(["a", "B", "*", "#"], maxSegments: 4),
            RepeatSegments("a", 64),
            RepeatSegments("*", 64),
            RepeatSegments("#.*", 32),
            $"#.{RepeatSegments("a", 32)}.b",
            new string('x', 255),
        ];
        string?[] keys =
        [
            null,
            string.Empty,
            .. Combine(["a", "A", "B"], maxSegments: 4),
            RepeatSegments("a", 64),
            $"{RepeatSegments("a", 63)}.b",
            RepeatSegments("a", 65),
            new string('x', 255),
            new string('X', 255),
        ];

        await using var connection = new SqlConnection(testDb.ConnectionString);
        await connection.OpenAsync(ct);
        await using var command = new SqlCommand(
            """
            SELECT CAST(p.[key] AS INT), CAST(k.[key] AS INT), [sb].[fn_MatchRoutingKey](p.[value], k.[value])
            FROM OPENJSON(@patterns) AS p CROSS JOIN OPENJSON(@keys) AS k;
            """,
            connection)
        {
            CommandTimeout = 120,
        };
        command.Parameters.Add(new SqlParameter("@patterns", SqlDbType.NVarChar, -1) { Value = JsonSerializer.Serialize(patterns) });
        command.Parameters.Add(new SqlParameter("@keys", SqlDbType.NVarChar, -1) { Value = JsonSerializer.Serialize(keys) });

        int evaluated = 0;
        int matched = 0;
        await using SqlDataReader reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            string pattern = patterns[reader.GetInt32(0)];
            string? key = keys[reader.GetInt32(1)];
            bool expected = SubscriptionRouteMatcher.IsTopicMatch(pattern, key);
            Assert.AreEqual(expected, reader.GetBoolean(2), $"Pattern '{pattern}', key '{key ?? "<null>"}'.");
            evaluated++;
            matched += expected ? 1 : 0;
        }

        Assert.AreEqual(patterns.Length * keys.Length, evaluated);
        Assert.IsGreaterThan(1_000, matched);
    }

    [TestMethod]
    public async Task SpPublish_TopicAndHeaderBindings_DeliversOnceToSameSubscribersAsRegistry()
    {
        CancellationToken ct = TestContext.CancellationToken;
        string[] endpoints = ["plain", "topic", "all", "any", "combined", "tsql", "spaces"];
        await using IsolatedTestDatabase testDb = await ProvisionAsync(ct, endpoints);
        using SubscriptionRegistry registry = CreateRegistry(testDb);

        await RegisterAsync(registry, "plain", ct, SubscriptionBinding.CreateUnfiltered(Urn));
        await RegisterAsync(registry, "topic", ct, SubscriptionBinding.Create(Urn, "orders.eu.*"), SubscriptionBinding.Create(Urn, "orders.#"));
        await RegisterAsync(registry, "all", ct, SubscriptionBinding.Create(Urn, headerFilters: Headers(("Region", "EU"), ("tier", "gold"))));
        await RegisterAsync(registry, "any", ct, SubscriptionBinding.Create(Urn, headerFilters: Headers(("Region", "EU"), ("tier", "gold")), headerMatchMode: HeaderMatchMode.Any));
        await RegisterAsync(registry, "combined", ct, SubscriptionBinding.Create(Urn, "orders.*", Headers(("region", "EU"))));
        await RegisterAsync(registry, "tsql", ct, SubscriptionBinding.Create(Urn, "from.sql", Headers((ServiceBrokerHeaders.Source, ServiceBrokerHeaders.Sources.TSql))));
        await RegisterAsync(registry, "spaces", ct, SubscriptionBinding.Create(Urn, headerFilters: Headers(("pad", "x "), ("empty", ""))));

        (string? RoutingKey, Dictionary<string, string>? Headers, string[] Expected)[] cases =
        [
            (null, null, ["plain"]),
            ("", null, ["plain"]),
            ("orders", null, ["plain", "topic"]),
            ("orders.eu.created", null, ["plain", "topic"]),
            ("Orders.eu.created", null, ["plain"]),
            ("orders.eu", Headers(("REGION", "EU")), ["any", "combined", "plain", "topic"]),
            ("orders.eu.x", Headers(("region", "EU"), ("TIER", "gold")), ["all", "any", "plain", "topic"]),
            (null, Headers(("region", "eu"), ("tier", "Gold")), ["plain"]),
            (null, Headers(("region", "US"), ("tier", "gold")), ["any", "plain"]),
            ("from.sql", null, ["plain", "tsql"]),
            (null, Headers(("pad", "x "), ("empty", "")), ["plain", "spaces"]),
            (null, Headers(("pad", "x"), ("empty", "")), ["plain"]),
            (null, Headers(("pad", "x ")), ["plain"]),
        ];

        await using var connection = new SqlConnection(testDb.ConnectionString);
        await connection.OpenAsync(ct);
        foreach ((string? routingKey, Dictionary<string, string>? headers, string[] expected) in cases)
        {
            string description = $"key '{routingKey ?? "<null>"}', headers {JsonSerializer.Serialize(headers)}";
            (Guid messageId, int matched) = await SpPublishAsync(connection, Urn, routingKey, headers, ct);
            Assert.AreEqual(expected.Length, matched, description);
            string[] delivered = [.. (await ReadQueuedEnvelopesAsync(connection, endpoints, matched, messageId, ct)).Select(static m => m.Endpoint)];
            CollectionAssert.AreEqual(expected, delivered, $"{description}: {string.Join(',', delivered)}");

            var messageHeaders = new Dictionary<string, string>(headers ?? [], StringComparer.OrdinalIgnoreCase)
            {
                [ServiceBrokerHeaders.Source] = ServiceBrokerHeaders.Sources.TSql,
            };
            IReadOnlyList<string> resolved = await registry.ResolveSubscriberServicesAsync(
                Schema, [Urn], () => new MessageRoutingContext(routingKey, messageHeaders), ct);
            CollectionAssert.AreEqual(expected.Select(ServiceUri).ToArray(), resolved.ToArray(), description);
        }
    }

    [TestMethod]
    public async Task SpSendAndSpPublish_RoutingKey_IsValidatedAndWrittenToEnvelope()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await ProvisionAsync(ct, "target");
        using SubscriptionRegistry registry = CreateRegistry(testDb);
        await RegisterAsync(registry, "target", ct, SubscriptionBinding.CreateUnfiltered(Urn));

        await using var connection = new SqlConnection(testDb.ConnectionString);
        await connection.OpenAsync(ct);

        string[] invalidKeys =
        [
            " ", "orders ", " orders", "orders eu", "orders.*", "#", ".orders", "orders.", "a..b", "a/b", "b\u00FCro", "a\n", "a]b", "a^b",
            RepeatSegments("a", 65), new('a', 256), new('a', 300),
        ];
        foreach (string invalidKey in invalidKeys)
        {
            Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() => RoutingKeyValidator.ValidateOptionalRoutingKey(invalidKey));
            SqlException publishError = await Assert.ThrowsExactlyAsync<SqlException>(() => SpPublishAsync(connection, Urn, invalidKey, null, ct));
            Assert.AreEqual(51012, publishError.Number, invalidKey);
            SqlException sendError = await Assert.ThrowsExactlyAsync<SqlException>(() => SpSendAsync(connection, "target", invalidKey, ct));
            Assert.AreEqual(51012, sendError.Number, invalidKey);
        }

        var serializer = new SystemTextJsonMessageSerializer();
        foreach (string validKey in new[] { "", "a", "-._", "Orders.eu-1.x_2", RepeatSegments("a", 64), new string('a', 255) })
        {
            (Guid publishedId, _) = await SpPublishAsync(connection, Urn, validKey, null, ct);
            Guid sentId = await SpSendAsync(connection, "target", validKey, ct);
            foreach (Guid messageId in new[] { publishedId, sentId })
            {
                (_, byte[] body) = (await ReadQueuedEnvelopesAsync(connection, ["target"], 1, messageId, ct)).Single();
                MessageEnvelope envelope = serializer.DeserializeEnvelope(body);
                Assert.AreEqual(validKey.Length == 0 ? null : validKey, envelope.RoutingKey);
                Assert.AreEqual(validKey.Length == 0 ? null : validKey, envelope.Headers.GetValueOrDefault(ServiceBrokerHeaders.RoutingKey));
            }
        }
    }

    [TestMethod]
    public async Task UpsertSubscriptionBindings_ReRegistration_ReplacesOnlyStaleBindingsOfListedTypes()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await ProvisionAsync(ct, "one", "two");
        using SubscriptionRegistry registry = CreateRegistry(testDb);
        SubscriptionBinding kept = SubscriptionBinding.Create(Urn, "orders.#", Headers(("Region", "EU"), ("a", "1")), HeaderMatchMode.Any);
        SubscriptionBinding stale = SubscriptionBinding.Create(Urn, "old.*");
        SubscriptionBinding added = SubscriptionBinding.Create(Urn, "new.*");

        await RegisterAsync(registry, "one", ct, kept, stale, SubscriptionBinding.Create(OtherUrn, "other"));
        await RegisterAsync(registry, "two", ct, stale);
        SubscriptionDto original = (await registry.ListSubscriptionsAsync(Schema, ct)).Single(s => s.BindingKey == kept.BindingKey);

        await RegisterAsync(registry, "one", ct, kept, added);

        IReadOnlyList<SubscriptionDto> rows = await registry.ListSubscriptionsAsync(Schema, ct);
        string[] expected =
        [
            $"{Urn}|one|{kept.BindingKey}",
            $"{Urn}|one|{added.BindingKey}",
            $"{Urn}|two|{stale.BindingKey}",
            $"{OtherUrn}|one|{SubscriptionBinding.Create(OtherUrn, "other").BindingKey}",
        ];
        CollectionAssert.AreEquivalent(expected, rows.Select(static r => $"{r.MessageType}|{r.EndpointName}|{r.BindingKey}").ToArray());
        SubscriptionDto updated = rows.Single(r => r.BindingKey == kept.BindingKey);
        Assert.AreEqual(original.RegisteredAtUtc, updated.RegisteredAtUtc);
        Assert.IsGreaterThanOrEqualTo(original.LastSeenAtUtc, updated.LastSeenAtUtc);
        Assert.AreEqual("orders.#", updated.RoutingKeyPattern);
        Assert.IsFalse(updated.MatchAllHeaders);
        Assert.HasCount(2, updated.HeaderFilters!);
        Assert.AreEqual("EU", updated.HeaderFilters!["region"]);

        Assert.IsTrue(await registry.DeleteSubscriptionAsync(Schema, Urn, ServiceUri("one"), kept.BindingKey, ct));
        Assert.IsFalse(await registry.DeleteSubscriptionAsync(Schema, Urn, ServiceUri("one"), kept.BindingKey, ct));
        Assert.HasCount(3, await registry.ListSubscriptionsAsync(Schema, ct));

        // A client that only knows message types replaces filtered bindings with an unfiltered one.
        await RegisterAsync(registry, "one", ct, SubscriptionBinding.CreateUnfiltered(Urn));
        SubscriptionDto unfiltered = (await registry.ListSubscriptionsAsync(Schema, ct)).Single(static r => r.MessageType == Urn && r.EndpointName == "one");
        Assert.AreEqual(string.Empty, unfiltered.BindingKey);
    }

    [TestMethod]
    public async Task UpsertSubscriptionBindings_ConcurrentRegistrations_LeaveOneCompleteSet()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await ProvisionAsync(ct, "one");
        using SubscriptionRegistry registry = CreateRegistry(testDb);
        SubscriptionBinding[][] sets =
        [
            [SubscriptionBinding.Create(Urn, "a.*"), SubscriptionBinding.Create(Urn, "b.*")],
            [SubscriptionBinding.Create(Urn, "c.*"), SubscriptionBinding.Create(Urn, "d.*")],
        ];

        for (int round = 0; round < 10; round++)
        {
            await Task.WhenAll(sets.Concat(sets).Select(set => RegisterAsync(registry, "one", ct, set)));

            string[] keys = [.. (await registry.ListSubscriptionsAsync(Schema, ct)).Select(static r => r.BindingKey).Order(StringComparer.Ordinal)];
            Assert.IsTrue(
                sets.Any(set => keys.SequenceEqual(set.Select(static b => b.BindingKey).Order(StringComparer.Ordinal))),
                $"Round {round} left {keys.Length} bindings of mixed registrations.");
        }
    }

    [TestMethod]
    public async Task UpsertSubscriptionBindings_KeySizeLimit_AcceptsMaximumAndRejectsLargerKeyBeforeInsert()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await ProvisionAsync(ct);
        using SubscriptionRegistry registry = CreateRegistry(testDb);

        // 450 characters are 900 bytes: URN + service URI + 64-character binding key.
        string service = $"//servicebroker.net/services/{new string('s', 121)}";
        string filteredUrn = CreateUrn(450 - service.Length - SubscriptionBindingKey.MaxLength);
        string longService = $"//servicebroker.net/services/{new string('s', 200)}";
        string unfilteredUrn = CreateUrn(450 - longService.Length);

        await registry.UpsertSubscriptionBindingsAsync(Schema, service, "one", [SubscriptionBinding.Create(filteredUrn, "a")], ct);
        await registry.UpsertSubscriptionBindingsAsync(Schema, longService, "one", [SubscriptionBinding.CreateUnfiltered(unfilteredUrn)], ct);
        Assert.HasCount(2, await registry.ListSubscriptionsAsync(Schema, ct));

        ServiceBrokerConfigurationException filteredError = await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(
            () => registry.UpsertSubscriptionBindingsAsync(Schema, service, "one", [SubscriptionBinding.Create($"{filteredUrn}x", "a")], ct));
        Assert.Contains("900", filteredError.Message);
        await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(
            () => registry.UpsertSubscriptionBindingsAsync(
                Schema, longService, "one", [SubscriptionBinding.CreateUnfiltered($"{unfilteredUrn}x")], ct));

        // Proves that the limit is SQL Server's own and not stricter.
        await using var connection = new SqlConnection(testDb.ConnectionString);
        await connection.OpenAsync(ct);
        await using var command = new SqlCommand(
            "INSERT INTO [sb].[Subscriptions] ([MessageType], [SubscriberService], [EndpointName], [RegisteredAtUtc], [LastSeenAtUtc]) VALUES (@urn, @service, N'one', SYSUTCDATETIME(), SYSUTCDATETIME());",
            connection);
        command.Parameters.Add(new SqlParameter("@urn", SqlDbType.NVarChar, 256) { Value = $"{unfilteredUrn}x" });
        command.Parameters.Add(new SqlParameter("@service", SqlDbType.NVarChar, 256) { Value = longService });
        SqlException rawError = await Assert.ThrowsExactlyAsync<SqlException>(() => command.ExecuteNonQueryAsync(ct));
        Assert.AreEqual(1946, rawError.Number);
    }

    [TestMethod]
    public async Task SpPublish_HeaderKeysDifferingInCase_EvaluatesSameValueAsConsumerSees()
    {
        CancellationToken ct = TestContext.CancellationToken;
        string[] endpoints = ["plain", "first", "last", "ascii-s", "ascii-i", "ascii-k"];
        await using IsolatedTestDatabase testDb = await ProvisionAsync(ct, endpoints);
        using SubscriptionRegistry registry = CreateRegistry(testDb);
        await RegisterAsync(registry, "plain", ct, SubscriptionBinding.CreateUnfiltered(Urn));
        await RegisterAsync(registry, "first", ct, SubscriptionBinding.Create(Urn, headerFilters: Headers(("region", "US"))));
        await RegisterAsync(registry, "last", ct, SubscriptionBinding.Create(Urn, headerFilters: Headers(("region", "EU"))));
        await RegisterAsync(registry, "ascii-s", ct, SubscriptionBinding.Create(Urn, headerFilters: Headers(("sx", "1"))));
        await RegisterAsync(registry, "ascii-i", ct, SubscriptionBinding.Create(Urn, headerFilters: Headers(("ix", "1"))));
        await RegisterAsync(registry, "ascii-k", ct, SubscriptionBinding.Create(Urn, headerFilters: Headers(("kx", "1"))));

        (Dictionary<string, string> Headers, string[] Expected)[] cases =
        [
            (Headers(("Region", "US"), ("x", "1"), ("REGION", "EU")), ["last", "plain"]),
            (Headers(("REGION", "EU"), ("region", "US")), ["first", "plain"]),
            (Headers(("SX", "1"), ("IX", "1"), ("KX", "1")), ["ascii-i", "ascii-k", "ascii-s", "plain"]),
            // These characters fold to ASCII letters under some rules, but never match an ASCII filter key.
            (Headers(("\u017Fx", "1"), ("\u0131x", "1"), ("\u0130x", "1"), ("\u212Ax", "1")), ["plain"]),
        ];

        await using var connection = new SqlConnection(testDb.ConnectionString);
        await connection.OpenAsync(ct);
        foreach ((Dictionary<string, string> headers, string[] expected) in cases)
        {
            string description = JsonSerializer.Serialize(headers);
            (Guid messageId, int matched) = await SpPublishAsync(connection, Urn, null, headers, ct);
            Assert.AreEqual(expected.Length, matched, description);
            List<(string Endpoint, byte[] Body)> delivered = await ReadQueuedEnvelopesAsync(connection, endpoints, matched, messageId, ct);
            CollectionAssert.AreEqual(expected, delivered.Select(static m => m.Endpoint).ToArray(), description);

            MessageEnvelope envelope = new SystemTextJsonMessageSerializer().DeserializeEnvelope(delivered[0].Body);
            IReadOnlyList<string> resolved = await registry.ResolveSubscriberServicesAsync(
                Schema,
                [Urn],
                () => new MessageRoutingContext(
                    SubscriptionRouteMatcher.ResolveEffectiveRoutingKey(explicitRoutingKey: null, envelope),
                    envelope.Headers),
                ct);
            CollectionAssert.AreEqual(expected.Select(ServiceUri).ToArray(), resolved.ToArray(), description);
        }
    }

    [TestMethod]
    public async Task RegistrationLockHeld_LoadWaitsForReplacementAndRegistrationTimesOutAsUnavailable()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await ProvisionAsync(ct, "one");
        using SubscriptionRegistry registry = CreateRegistry(testDb);
        SubscriptionBinding replacement = SubscriptionBinding.Create(Urn, "new");
        await RegisterAsync(registry, "one", ct, SubscriptionBinding.CreateUnfiltered(Urn));

        await using var connection = new SqlConnection(testDb.ConnectionString);
        await connection.OpenAsync(ct);
        await using var transaction = (SqlTransaction)await connection.BeginTransactionAsync(ct);
        await using var command = new SqlCommand(
            """
            DECLARE @result INT;
            EXEC @result = sp_getapplock @Resource = N'[sb].[Subscriptions]:registration', @LockMode = 'Exclusive', @LockOwner = 'Transaction', @LockTimeout = 0;
            IF @result < 0 THROW 50000, N'lock not granted', 1;
            DELETE FROM [sb].[Subscriptions];
            """,
            connection,
            transaction);
        await command.ExecuteNonQueryAsync(ct);

        Task<IReadOnlyList<string>> load = ResolveAsync();
        BrokerUnavailableException timeout = await Assert.ThrowsExactlyAsync<BrokerUnavailableException>(
            () => RegisterWithoutCacheAsync(SubscriptionBinding.CreateUnfiltered(OtherUrn)));
        Assert.Contains("-1", timeout.Message);

        // The reader started first, so it has waited as long as the registration and reports the same condition.
        await Assert.ThrowsExactlyAsync<BrokerUnavailableException>(() => load);

        // A reader that arrives while the replacement is still running sees the new binding, not the gap.
        load = ResolveAsync();
        await Task.Delay(TimeSpan.FromMilliseconds(500), ct);
        Assert.IsFalse(load.IsCompleted);
        command.CommandText = """
            INSERT INTO [sb].[Subscriptions] ([MessageType], [SubscriberService], [EndpointName], [RegisteredAtUtc], [LastSeenAtUtc], [BindingKey], [RoutingKeyPattern], [MatchAllHeaders])
            VALUES (@urn, @service, N'one', SYSUTCDATETIME(), SYSUTCDATETIME(), @bindingKey, @pattern, 1);
            """;
        command.Parameters.AddWithValue("@urn", Urn);
        command.Parameters.AddWithValue("@service", ServiceUri("one"));
        command.Parameters.AddWithValue("@bindingKey", replacement.BindingKey);
        command.Parameters.AddWithValue("@pattern", replacement.RoutingKeyPattern);
        await command.ExecuteNonQueryAsync(ct);
        await transaction.CommitAsync(ct);
        Assert.HasCount(1, await load);

        Task<IReadOnlyList<string>> ResolveAsync() =>
            registry.ResolveSubscriberServicesAsync(
                Schema, [Urn], static () => new MessageRoutingContext("new", new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)), ct);

        Task RegisterWithoutCacheAsync(SubscriptionBinding binding) =>
            CreateStore(testDb).UpsertSubscriptionBindingsAsync(Schema, "one", ServiceUri("one"), [binding], DateTime.UtcNow, ct);
    }

    [TestMethod]
    public async Task CorruptFilterRow_StaysListedFailsOnlyItsTypeAndIsRepairedByRegistration()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await ProvisionAsync(ct, "one");
        using SubscriptionRegistry registry = CreateRegistry(testDb);
        SubscriptionBinding filtered = SubscriptionBinding.Create(Urn, "orders.*", Headers(("region", "EU")), HeaderMatchMode.Any);
        await RegisterAsync(registry, "one", ct, filtered, SubscriptionBinding.CreateUnfiltered(OtherUrn));
        await using var connection = new SqlConnection(testDb.ConnectionString);
        await connection.OpenAsync(ct);
        await using var command = new SqlCommand(
            "UPDATE [sb].[Subscriptions] SET [RoutingKeyPattern] = NULL, [HeaderFiltersJson] = N'{broken', [MatchAllHeaders] = 1 WHERE [MessageType] = @urn;",
            connection);
        command.Parameters.AddWithValue("@urn", Urn);
        Assert.AreEqual(1, await command.ExecuteNonQueryAsync(ct));
        registry.InvalidateCache();

        await Assert.ThrowsExactlyAsync<CorruptSubscriptionException>(() => ResolveAsync(Urn));
        Assert.HasCount(1, await ResolveAsync(OtherUrn));
        SubscriptionDto listed = (await registry.ListSubscriptionsAsync(Schema, ct)).Single(static r => r.MessageType == Urn);
        Assert.AreEqual(filtered.BindingKey, listed.BindingKey);
        Assert.IsNull(listed.HeaderFilters);

        await RegisterAsync(registry, "one", ct, filtered);

        Assert.HasCount(1, await ResolveAsync(Urn));
        listed = (await registry.ListSubscriptionsAsync(Schema, ct)).Single(static r => r.MessageType == Urn);
        Assert.AreEqual("orders.*", listed.RoutingKeyPattern);
        Assert.AreEqual("EU", listed.HeaderFilters!["region"]);
        Assert.IsFalse(listed.MatchAllHeaders);

        Task<IReadOnlyList<string>> ResolveAsync(string urn) =>
            registry.ResolveSubscriberServicesAsync(
                Schema, [urn], () => new MessageRoutingContext("orders.x", Headers(("region", "EU"))), ct);
    }

    [TestMethod]
    public async Task UpsertSubscriptionBindings_UnfilteredReplacesFiltered_LogsWarningOnce()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await ProvisionAsync(ct, "one");
        var logger = new EventRecordingLogger();
        using SubscriptionRegistry registry = CreateRegistry(testDb, logger);

        await UpsertAsync(SubscriptionBinding.Create(Urn, "a"), SubscriptionBinding.Create(Urn, "b"));
        await UpsertAsync(SubscriptionBinding.Create(Urn, "a"));
        Assert.IsEmpty(logger.Entries);

        await UpsertAsync(SubscriptionBinding.CreateUnfiltered(Urn));
        await UpsertAsync(SubscriptionBinding.CreateUnfiltered(Urn));

        (int eventId, LogLevel level, string message) = logger.Entries.Single();
        Assert.AreEqual(ServiceBrokerLogEventIds.FilteredBindingsReplacedByUnfiltered, eventId);
        Assert.AreEqual(LogLevel.Warning, level);
        Assert.Contains(Urn, message);

        Task UpsertAsync(params SubscriptionBinding[] bindings) =>
            registry.UpsertSubscriptionBindingsAsync(Schema, ServiceUri("one"), "one", bindings, ct);
    }

    [TestMethod]
    public async Task ConsumeStream_AckWithInvalidHeaderOnlyKey_EndsStreamAndDeadLettersAfterPoisonThreshold()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using WebApplication app = await StartServerAsync(testDb.ConnectionString, ct);
        using GrpcChannel channel = GrpcChannel.ForAddress(
            app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.First());
        var client = new ClientProto.BrokerService.BrokerServiceClient(channel);
        var serializer = new SystemTextJsonMessageSerializer();
        await client.RegisterEndpointAsync(
            new ClientProto.RegisterEndpointRequest { EndpointName = "bad-ack", SubscribedMessageTypes = { Urn } }, cancellationToken: ct);
        MessageEnvelope consumed = CreateEnvelope(Urn);
        await client.PublishAsync(
            new ClientProto.PublishRequest
            {
                Message = new ClientProto.OutgoingMessage { EnvelopeJsonUtf8 = ByteString.CopyFrom(serializer.SerializeEnvelope(consumed).Span) },
            },
            cancellationToken: ct);
        MessageEnvelope invalid = CreateEnvelope(OtherUrn) with { Headers = Headers((ServiceBrokerHeaders.RoutingKey, "orders.*")) };
        var ack = new ClientProto.DeliveryAck
        {
            DownstreamPublishes = { new ClientProto.OutgoingMessage { EnvelopeJsonUtf8 = ByteString.CopyFrom(serializer.SerializeEnvelope(invalid).Span) } },
        };

        int deliveries = 0;
        while (await DeliverAsync())
        {
            deliveries++;
            Assert.IsLessThanOrEqualTo(5, deliveries, "The message must not be redelivered forever.");
        }

        Assert.AreEqual(PoisonMessageGuard.DefaultRollbackThreshold, deliveries);
        await using var connection = new SqlConnection(testDb.ConnectionString);
        await connection.OpenAsync(ct);
        await using var command = new SqlCommand(
            "SELECT COUNT(*) FROM [sb].[q_bad-ack_dlq] WITH (NOLOCK) WHERE message_body IS NOT NULL;".Replace(
                "q_bad-ack", TopologyModel.FormatEndpointQueueName("bad-ack"), StringComparison.Ordinal),
            connection);
        Assert.AreEqual(1, await command.ExecuteScalarAsync(ct));
        Assert.IsEmpty(await ReadQueuedEnvelopesAsync(connection, ["bad-ack"], 0, consumed.MessageId, ct));

        // Returns false when no delivery arrives anymore.
        async Task<bool> DeliverAsync()
        {
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
            timeout.CancelAfter(TimeSpan.FromSeconds(5));
            using AsyncDuplexStreamingCall<ClientProto.ConsumeClientFrame, ClientProto.ConsumeServerFrame> call = client.ConsumeStream(cancellationToken: timeout.Token);
            await call.RequestStream.WriteAsync(
                new ClientProto.ConsumeClientFrame
                {
                    Init = new ClientProto.ConsumeStreamInit { EndpointName = "bad-ack", ClientInstanceId = "raw", ApplicationName = "it", InitialCredits = 1, ReceiveBatchSize = 1 },
                },
                ct);
            try
            {
                if (!await call.ResponseStream.MoveNext(timeout.Token))
                {
                    return false;
                }
            }
            catch (RpcException ex) when (ex.StatusCode == StatusCode.Cancelled)
            {
                return false;
            }

            ack.DeliveryId = call.ResponseStream.Current.Delivery.DeliveryId;
            await call.RequestStream.WriteAsync(new ClientProto.ConsumeClientFrame { Ack = ack }, ct);
            RpcException rejected = await Assert.ThrowsExactlyAsync<RpcException>(() => call.ResponseStream.MoveNext(timeout.Token));
            Assert.AreEqual(StatusCode.InvalidArgument, rejected.StatusCode);
            return true;
        }
    }

    [TestMethod]
    public async Task RegisterEndpoint_OversizedSubscriptionKey_IsRejectedBeforeProvisioning()
    {
        CancellationToken ct = TestContext.CancellationToken;
        string endpointName = new('e', 64);
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using WebApplication app = await StartServerAsync(testDb.ConnectionString, ct, servicePrefix: $"//{new string('p', 80)}");
        using GrpcChannel channel = GrpcChannel.ForAddress(
            app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.First());
        var client = new ClientProto.BrokerService.BrokerServiceClient(channel);

        RpcException exception = await Assert.ThrowsExactlyAsync<RpcException>(async () => await client.RegisterEndpointAsync(
            new ClientProto.RegisterEndpointRequest
            {
                EndpointName = endpointName,
                SubscriptionBindings = { new ClientProto.SubscriptionBindingProto { MessageType = CreateUrn(256), RoutingKeyPattern = "a" } },
            },
            cancellationToken: ct));

        Assert.AreEqual(StatusCode.InvalidArgument, exception.StatusCode);
        Assert.Contains("900 bytes", exception.Status.Detail);
        Assert.DoesNotContain(
            endpointName, app.Services.GetRequiredService<ITopologyStateProvider>().CurrentModel.Endpoints.Select(static e => e.EndpointName));
    }

    [TestMethod]
    public async Task GrpcPublish_FiltersAlternateEndpointAndLoopGuard_WorkEndToEnd()
    {
        CancellationToken ct = TestContext.CancellationToken;
        await using IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        await using WebApplication app = await StartServerAsync(testDb.ConnectionString, ct);
        using GrpcChannel channel = GrpcChannel.ForAddress(
            app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.First());
        var client = new ClientProto.BrokerService.BrokerServiceClient(channel);
        var serializer = new SystemTextJsonMessageSerializer();
        string[] endpoints = ["eu-orders", "unroutable", "special-unroutable"];

        await client.RegisterEndpointAsync(
            new ClientProto.RegisterEndpointRequest
            {
                EndpointName = "eu-orders",
                SubscriptionBindings =
                {
                    new ClientProto.SubscriptionBindingProto { MessageType = Urn, RoutingKeyPattern = "orders.eu.#" },
                    new ClientProto.SubscriptionBindingProto
                    {
                        MessageType = Urn,
                        HeaderFilters = { ["region"] = "EU", ["tier"] = "gold" },
                        HeaderMatchMode = ClientProto.HeaderMatchModeProto.Any,
                    },
                },
            },
            cancellationToken: ct);

        await using var connection = new SqlConnection(testDb.ConnectionString);
        await connection.OpenAsync(ct);

        // The explicit key contradicts the envelope; routing and consumer must both use the explicit one.
        MessageEnvelope envelope = CreateEnvelope(Urn) with { RoutingKey = "orders.us" };
        ClientProto.PublishResponse routed = await PublishAsync(envelope, "orders.eu.created");
        Assert.AreEqual(1, routed.SubscriberCount);
        Assert.IsFalse(routed.RoutedToAlternate);
        (string endpoint, byte[] body) = (await ReadQueuedEnvelopesAsync(connection, endpoints, 1, envelope.MessageId, ct)).Single();
        Assert.AreEqual("eu-orders", endpoint);
        AssertRoutingKey("orders.eu.created", serializer.DeserializeEnvelope(body));

        // No binding matches, so the global alternate endpoint receives the event.
        envelope = CreateEnvelope(Urn);
        ClientProto.PublishResponse alternate = await PublishAsync(envelope, "orders.us.created");
        Assert.AreEqual(0, alternate.SubscriberCount);
        Assert.IsTrue(alternate.RoutedToAlternate);
        (endpoint, body) = (await ReadQueuedEnvelopesAsync(connection, endpoints, 1, envelope.MessageId, ct)).Single();
        Assert.AreEqual("unroutable", endpoint);
        MessageEnvelope alternateEnvelope = serializer.DeserializeEnvelope(body);
        AssertRoutingKey("orders.us.created", alternateEnvelope);
        Assert.AreEqual(ServiceUri("unroutable"), alternateEnvelope.DestinationService);
        Assert.AreEqual("no-matching-subscribers", alternateEnvelope.Headers[ServiceBrokerHeaders.AlternateReason]);
        Assert.AreEqual("unroutable", alternateEnvelope.Headers[ServiceBrokerHeaders.AlternateEndpoint]);
        Assert.AreEqual("1", alternateEnvelope.Headers[ServiceBrokerHeaders.AlternateHops]);
        Assert.AreEqual(envelope.Payload.GetRawText(), alternateEnvelope.Payload.GetRawText());

        // Re-publishing the alternate-routed envelope advances sb-alternate-hops up to MaxAlternateRoutingHops (3), then stops.
        MessageEnvelope currentAlt = alternateEnvelope;
        for (int expectedHop = 2; expectedHop <= AlternateRoutingHops.DefaultMaxHops; expectedHop++)
        {
            Guid hopId = Guid.CreateVersion7();
            ClientProto.PublishResponse hopResp = await PublishAsync(currentAlt with { MessageId = hopId }, string.Empty);
            Assert.AreEqual(0, hopResp.SubscriberCount);
            Assert.IsTrue(hopResp.RoutedToAlternate);
            (endpoint, body) = (await ReadQueuedEnvelopesAsync(connection, endpoints, 1, hopId, ct)).Single();
            Assert.AreEqual("unroutable", endpoint);
            currentAlt = serializer.DeserializeEnvelope(body);
            Assert.AreEqual(expectedHop.ToString(System.Globalization.CultureInfo.InvariantCulture), currentAlt.Headers[ServiceBrokerHeaders.AlternateHops]);
        }

        Guid loopId = Guid.CreateVersion7();
        ClientProto.PublishResponse loop = await PublishAsync(currentAlt with { MessageId = loopId }, string.Empty);
        Assert.AreEqual(0, loop.SubscriberCount);
        Assert.IsFalse(loop.RoutedToAlternate);
        Assert.IsEmpty(await ReadQueuedEnvelopesAsync(connection, endpoints, 0, loopId, ct));

        // The per-type alternate endpoint takes precedence over the global one.
        envelope = CreateEnvelope(SpecialUrn);
        Assert.IsTrue((await PublishAsync(envelope, string.Empty)).RoutedToAlternate);
        (endpoint, _) = (await ReadQueuedEnvelopesAsync(connection, endpoints, 1, envelope.MessageId, ct)).Single();
        Assert.AreEqual("special-unroutable", endpoint);

        // A request without a destination uses the same bindings: only a matching routing key finds the endpoint.
        MessageEnvelope request = CreateEnvelope(Urn) with { RoutingKey = "orders.eu" };
        RpcException timeout = await Assert.ThrowsExactlyAsync<RpcException>(() => RequestAsync(request));
        Assert.AreEqual(StatusCode.DeadlineExceeded, timeout.StatusCode);
        (endpoint, _) = (await ReadQueuedEnvelopesAsync(connection, endpoints, 1, request.MessageId, ct)).Single();
        Assert.AreEqual("eu-orders", endpoint);
        RpcException unmatched = await Assert.ThrowsExactlyAsync<RpcException>(() => RequestAsync(request with { RoutingKey = "orders.us" }));
        Assert.AreEqual(StatusCode.InvalidArgument, unmatched.StatusCode);

        // Filters are part of the registration contract, so an invalid pattern is rejected before provisioning.
        RpcException invalidBinding = await Assert.ThrowsExactlyAsync<RpcException>(async () => await client.RegisterEndpointAsync(
            new ClientProto.RegisterEndpointRequest
            {
                EndpointName = "never-created",
                SubscriptionBindings = { new ClientProto.SubscriptionBindingProto { MessageType = Urn, RoutingKeyPattern = "ord*" } },
            },
            cancellationToken: ct));
        Assert.AreEqual(StatusCode.InvalidArgument, invalidBinding.StatusCode);
        Assert.DoesNotContain(
            "never-created", app.Services.GetRequiredService<ITopologyStateProvider>().CurrentModel.Endpoints.Select(static e => e.EndpointName));

        RpcException invalid = await Assert.ThrowsExactlyAsync<RpcException>(() => PublishAsync(CreateEnvelope(Urn), "orders.*"));
        Assert.AreEqual(StatusCode.InvalidArgument, invalid.StatusCode);

        async Task RequestAsync(MessageEnvelope message) =>
            await client.RequestAsync(
                new ClientProto.BrokerRequestMessage
                {
                    EnvelopeJsonUtf8 = ByteString.CopyFrom(serializer.SerializeEnvelope(message).Span),
                    TimeoutMs = 1_000,
                },
                cancellationToken: ct);

        async Task<ClientProto.PublishResponse> PublishAsync(MessageEnvelope message, string routingKey) =>
            await client.PublishAsync(
                new ClientProto.PublishRequest
                {
                    Message = new ClientProto.OutgoingMessage
                    {
                        EnvelopeJsonUtf8 = ByteString.CopyFrom(serializer.SerializeEnvelope(message).Span),
                        RoutingKey = routingKey,
                    },
                },
                cancellationToken: ct);
    }

    private static void AssertRoutingKey(string expected, MessageEnvelope envelope)
    {
        Assert.AreEqual(expected, envelope.RoutingKey);
        Assert.AreEqual(expected, envelope.Headers[ServiceBrokerHeaders.RoutingKey]);
    }

    private static MessageEnvelope CreateEnvelope(string messageType) => new()
    {
        EnvelopeVersion = MessageEnvelope.CurrentVersion,
        MessageId = Guid.CreateVersion7(),
        MessageType = messageType,
        MessageTypes = [messageType],
        SentAt = DateTimeOffset.UtcNow,
        SourceService = "it-routing",
        Headers = new Dictionary<string, string>(),
        Payload = JsonSerializer.SerializeToElement(new { text = "gr\u00FC\u00DFe" }),
    };

    private static async Task<WebApplication> StartServerAsync(
        string connectionString,
        CancellationToken ct,
        string servicePrefix = TopologyModel.DefaultServicePrefix)
    {
        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.WebHost.ConfigureKestrel(static kestrel =>
            kestrel.Listen(IPAddress.Loopback, 0, static listen => listen.Protocols = HttpProtocols.Http2));
        builder.Services.AddServiceBrokerService(options =>
        {
            options.ConnectionString = connectionString;
            options.ServicePrefix = servicePrefix;
            options.AlternateEndpoint = "unroutable";
            options.AlternateEndpointsByMessageType[SpecialUrn] = "special-unroutable";
        });

        WebApplication app = builder.Build();
        app.MapServiceBrokerGrpc();
        await app.StartAsync(ct);
        return app;
    }

    private static async Task<IsolatedTestDatabase> ProvisionAsync(CancellationToken ct, params string[] endpointNames)
    {
        IsolatedTestDatabase testDb = await SqlServerTestFixture.CreateIsolatedDatabaseAsync(ct);
        var options = new TopologyOptions { ProvisioningMode = ProvisioningMode.AutoCreate };
        foreach (string endpointName in endpointNames)
        {
            options.Endpoints.Add(new EndpointTopologyDefinition(endpointName));
        }

        await new TopologyProvisioner(testDb.CreateConnectionFactory()).ProvisionAsync(TopologyModel.Build(options), options, ct);
        return testDb;
    }

    private static SqlSubscriptionStore CreateStore(IsolatedTestDatabase testDb, ILogger<SqlSubscriptionStore>? logger = null) =>
        new(new SqlBrokerTransactionFactory(testDb.CreateConnectionFactory()), logger);

    private static SubscriptionRegistry CreateRegistry(IsolatedTestDatabase testDb, ILogger<SubscriptionRegistry>? logger = null) => new(
        CreateStore(testDb),
        Options.Create(new SqlServerTransportOptions { ConnectionString = testDb.ConnectionString }),
        logger: logger);

    private static Task RegisterAsync(
        SubscriptionRegistry registry,
        string endpointName,
        CancellationToken ct,
        params SubscriptionBinding[] bindings) =>
        registry.UpsertSubscriptionBindingsAsync(Schema, ServiceUri(endpointName), endpointName, bindings, ct);

    private static string ServiceUri(string endpointName) =>
        TopologyModel.FormatEndpointServiceUri(TopologyModel.DefaultServicePrefix, endpointName);

    private static async Task<(Guid MessageId, int Matched)> SpPublishAsync(
        SqlConnection connection,
        string messageType,
        string? routingKey,
        Dictionary<string, string>? headers,
        CancellationToken ct)
    {
        await using SqlCommand command = CreateProcedureCommand(connection, "[sb].[sp_Publish]", routingKey);
        command.Parameters.Add(new SqlParameter("@MessageType", SqlDbType.NVarChar, 256) { Value = messageType });
        command.Parameters.Add(new SqlParameter("@HeadersJson", SqlDbType.NVarChar, -1) { Value = headers is null ? DBNull.Value : JsonSerializer.Serialize(headers) });
        SqlParameter matched = command.Parameters.Add(new SqlParameter("@MatchedSubscribers", SqlDbType.Int) { Direction = ParameterDirection.Output });
        await command.ExecuteNonQueryAsync(ct);
        return ((Guid)command.Parameters["@MessageId"].Value, (int)matched.Value);
    }

    private static async Task<Guid> SpSendAsync(SqlConnection connection, string endpointName, string? routingKey, CancellationToken ct)
    {
        await using SqlCommand command = CreateProcedureCommand(connection, "[sb].[sp_Send]", routingKey);
        command.Parameters.Add(new SqlParameter("@MessageType", SqlDbType.NVarChar, 256) { Value = Urn });
        command.Parameters.Add(new SqlParameter("@TargetEndpoint", SqlDbType.NVarChar, 128) { Value = endpointName });
        await command.ExecuteNonQueryAsync(ct);
        return (Guid)command.Parameters["@MessageId"].Value;
    }

    private static SqlCommand CreateProcedureCommand(SqlConnection connection, string procedure, string? routingKey)
    {
        var command = new SqlCommand(procedure, connection) { CommandType = CommandType.StoredProcedure };
        command.Parameters.Add(new SqlParameter("@PayloadJson", SqlDbType.NVarChar, -1) { Value = "{}" });
        command.Parameters.Add(new SqlParameter("@MessageId", SqlDbType.UniqueIdentifier) { Direction = ParameterDirection.InputOutput, Value = DBNull.Value });
        command.Parameters.Add(new SqlParameter("@RoutingKey", SqlDbType.NVarChar, 4000) { Value = (object?)routingKey ?? DBNull.Value });
        return command;
    }

    /// <summary>Reads the queued copies of one message, waiting until at least the expected number has arrived.</summary>
    private static async Task<List<(string Endpoint, byte[] Body)>> ReadQueuedEnvelopesAsync(
        SqlConnection connection,
        string[] endpointNames,
        int expectedCount,
        Guid messageId,
        CancellationToken ct)
    {
        string sql = string.Join(
            " UNION ALL ",
            endpointNames.Select(static name => $"SELECT N'{name}' AS [Endpoint], message_body FROM [sb].[{TopologyModel.FormatEndpointQueueName(name)}] WITH (NOLOCK) WHERE message_body IS NOT NULL"));
        for (int attempt = 0; ; attempt++)
        {
            var found = new List<(string Endpoint, byte[] Body)>();
            await using (var command = new SqlCommand($"SELECT [Endpoint], CAST(message_body AS VARBINARY(MAX)) FROM ({sql}) AS q ORDER BY [Endpoint];", connection))
            await using (SqlDataReader reader = await command.ExecuteReaderAsync(ct))
            {
                while (await reader.ReadAsync(ct))
                {
                    byte[] body = (byte[])reader[1];
                    if (Encoding.UTF8.GetString(body).Contains(messageId.ToString("D"), StringComparison.Ordinal))
                    {
                        found.Add((reader.GetString(0), body));
                    }
                }
            }

            if (found.Count >= expectedCount || attempt == 50)
            {
                return found;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(100), ct);
        }
    }

    private static Dictionary<string, string> Headers(params (string Key, string Value)[] entries) =>
        entries.ToDictionary(static e => e.Key, static e => e.Value);

    private static string CreateUrn(int length) => $"urn:message:{new string('u', length - "urn:message:".Length)}";

    private static string RepeatSegments(string segment, int count) => string.Join('.', Enumerable.Repeat(segment, count));

    private static IEnumerable<string> Combine(string[] segments, int maxSegments)
    {
        string[] current = segments;
        for (int length = 1; ; length++)
        {
            foreach (string value in current)
            {
                yield return value;
            }

            if (length == maxSegments)
            {
                yield break;
            }

            current = [.. current.SelectMany(_ => segments, static (prefix, segment) => $"{prefix}.{segment}")];
        }
    }

    private sealed class EventRecordingLogger : ILogger<SubscriptionRegistry>
    {
        public List<(int EventId, LogLevel Level, string Message)> Entries { get; } = [];

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter) =>
            Entries.Add((eventId.Id, logLevel, formatter(state, exception)));
    }
}
