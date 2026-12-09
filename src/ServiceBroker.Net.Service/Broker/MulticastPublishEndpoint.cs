using System.Data;
using System.Globalization;
using System.Transactions;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Executes 1-to-many Publish/Subscribe fan-out using <see cref="SubscriptionRegistry"/>, per-subscriber 1-to-1
/// <see cref="DialogPoolManager"/> handles, and SQL Server native multi-handle multicast <c>SEND ON CONVERSATION (@h0, @h1, ...)</c>
/// with transparent broken-handle refresh and retry (<c>FR-025</c>, <c>FR-027</c>, <c>FR-028</c>, <c>ADR-007</c>).
/// </summary>
public sealed partial class MulticastPublishEndpoint
{
    private readonly ISqlConnectionFactory _connectionFactory;
    private readonly IServiceBrokerTransport _transport;
    private readonly SubscriptionRegistry _subscriptionRegistry;
    private readonly DialogPoolManager _dialogPool;
    private readonly SqlServerTransportOptions _options;
    private readonly ILogger<MulticastPublishEndpoint>? _logger;

    private long _multicastSqlSendCount;
    private long _unsubscribedPublishCount;
    private long _brokenMulticastRecoveryCount;

    /// <summary>
    /// Initializes a new instance of the <see cref="MulticastPublishEndpoint"/> class.
    /// </summary>
    public MulticastPublishEndpoint(
        ISqlConnectionFactory connectionFactory,
        IServiceBrokerTransport transport,
        SubscriptionRegistry subscriptionRegistry,
        DialogPoolManager dialogPool,
        SqlServerTransportOptions options,
        ILogger<MulticastPublishEndpoint>? logger = null)
    {
        ArgumentNullException.ThrowIfNull(connectionFactory);
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(subscriptionRegistry);
        ArgumentNullException.ThrowIfNull(dialogPool);
        ArgumentNullException.ThrowIfNull(options);

        _connectionFactory = connectionFactory;
        _transport = transport;
        _subscriptionRegistry = subscriptionRegistry;
        _dialogPool = dialogPool;
        _options = options;
        _logger = logger;
    }

    /// <summary>Gets the cumulative number of SQL multicast/send statements executed across publishes.</summary>
    public long MulticastSqlSendCount => Volatile.Read(ref _multicastSqlSendCount);

    /// <summary>Gets the cumulative number of publishes that matched 0 subscribers (<c>FR-025</c>).</summary>
    public long UnsubscribedPublishCount => Volatile.Read(ref _unsubscribedPublishCount);

    /// <summary>Gets the cumulative number of broken multicast handle recoveries performed (<c>FR-027</c>).</summary>
    public long BrokenMulticastRecoveryCount => Volatile.Read(ref _brokenMulticastRecoveryCount);

    /// <summary>
    /// Publishes <paramref name="envelopeUtf8Bytes"/> on an existing <paramref name="transaction"/> to all unique subscribers
    /// matching <paramref name="messageTypes"/> using chunked native SQL multicast <c>SEND</c>.
    /// </summary>
    /// <returns>The number of unique subscriber endpoints delivered to (0 if unsubscribed).</returns>
    public async Task<int> PublishOnTransactionAsync(
        TopologyModel model,
        SqlConnection connection,
        SqlTransaction transaction,
        IReadOnlyList<string> messageTypes,
        ReadOnlyMemory<byte> envelopeUtf8Bytes,
        string? partitionKey = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(model);
        ArgumentNullException.ThrowIfNull(connection);
        ArgumentNullException.ThrowIfNull(transaction);
        ArgumentNullException.ThrowIfNull(messageTypes);

        IReadOnlyList<string> subscribers = await _subscriptionRegistry
            .ResolveSubscriberServicesAsync(model.SchemaName, messageTypes, cancellationToken)
            .ConfigureAwait(false);

        if (subscribers.Count == 0)
        {
            Interlocked.Increment(ref _unsubscribedPublishCount);
            string primaryType = messageTypes.Count > 0 ? messageTypes[0] : "(unknown)";
            ServiceBrokerMetrics.RecordPublishUnsubscribed(primaryType);
            if (_logger is not null)
            {
                LogUnsubscribedPublish(_logger, primaryType);
            }

            return 0;
        }

        int chunkSize = Math.Clamp(
            _options.MaxMulticastBatchSize,
            ServiceBrokerServiceDefaults.MinMulticastBatchSize,
            ServiceBrokerServiceDefaults.MaxMulticastBatchSize);

        for (int offset = 0; offset < subscribers.Count; offset += chunkSize)
        {
            int count = Math.Min(chunkSize, subscribers.Count - offset);
            var targets = new TargetSlot[count];
            var handles = new Guid[count];

            for (int i = 0; i < count; i++)
            {
                string targetServiceUri = subscribers[offset + i];
                int slotIndex = _dialogPool.SelectSlot(partitionKey, targetServiceUri);
                DialogPoolManager.CachedDialogSlot slot = await _dialogPool
                    .AcquireSlotAsync(model, targetServiceUri, slotIndex, cancellationToken)
                    .ConfigureAwait(false);
                targets[i] = new TargetSlot(targetServiceUri, slotIndex, slot);
                handles[i] = slot.ConversationHandle;
            }

            try
            {
                await _transport.SendMulticastAsync(
                    connection,
                    transaction,
                    handles,
                    model.EnvelopeMessageTypeUri,
                    envelopeUtf8Bytes,
                    cancellationToken).ConfigureAwait(false);
            }
            catch (SqlException ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))
            {
                // Probe which handle(s) in the chunk are invalid/closed/errored and refresh ONLY broken slots autonomously (ADR-007)
                HashSet<Guid> healthyHandles = await ProbeHealthyHandlesAsync(handles, cancellationToken)
                    .ConfigureAwait(false);

                int refreshedCount = 0;
                for (int i = 0; i < count; i++)
                {
                    if (!healthyHandles.Contains(handles[i]))
                    {
                        DialogPoolManager.CachedDialogSlot replacement = await _dialogPool
                            .RecoverBrokenSlotAsync(model, targets[i].ServiceUri, targets[i].SlotIndex, handles[i], cancellationToken)
                            .ConfigureAwait(false);
                        targets[i] = targets[i] with { Slot = replacement };
                        handles[i] = replacement.ConversationHandle;
                        refreshedCount++;
                    }
                }

                // If probe returned all healthy (e.g., race or permission denied on DMV), refresh all handles in chunk defensively
                if (refreshedCount == 0)
                {
                    for (int i = 0; i < count; i++)
                    {
                        DialogPoolManager.CachedDialogSlot replacement = await _dialogPool
                            .RecoverBrokenSlotAsync(model, targets[i].ServiceUri, targets[i].SlotIndex, handles[i], cancellationToken)
                            .ConfigureAwait(false);
                        targets[i] = targets[i] with { Slot = replacement };
                        handles[i] = replacement.ConversationHandle;
                    }
                }

                Interlocked.Increment(ref _brokenMulticastRecoveryCount);

                await _transport.SendMulticastAsync(
                    connection,
                    transaction,
                    handles,
                    model.EnvelopeMessageTypeUri,
                    envelopeUtf8Bytes,
                    cancellationToken).ConfigureAwait(false);
            }

            Interlocked.Increment(ref _multicastSqlSendCount);
            for (int i = 0; i < count; i++)
            {
                targets[i].Slot.IncrementMessageCount();
            }
        }

        return subscribers.Count;
    }

    private async Task<HashSet<Guid>> ProbeHealthyHandlesAsync(Guid[] handles, CancellationToken cancellationToken)
    {
        var healthy = new HashSet<Guid>();
        if (handles.Length == 0)
        {
            return healthy;
        }

        try
        {
            using var suppress = new TransactionScope(TransactionScopeOption.Suppress, TransactionScopeAsyncFlowOption.Enabled);
            await using SqlConnection conn = await _connectionFactory
                .CreateOpenConnectionAsync(cancellationToken)
                .ConfigureAwait(false);

            string[] paramNames = new string[handles.Length];
            for (int i = 0; i < handles.Length; i++)
            {
                paramNames[i] = string.Create(CultureInfo.InvariantCulture, $"@h{i}");
            }

            await using var cmd = new SqlCommand(
                $"""
                 SELECT [conversation_handle]
                 FROM sys.conversation_endpoints
                 WHERE [conversation_handle] IN ({string.Join(", ", paramNames)})
                   AND [state] IN ('SO', 'CO');
                 """,
                conn);

            for (int i = 0; i < handles.Length; i++)
            {
                cmd.Parameters.Add(new SqlParameter(paramNames[i], SqlDbType.UniqueIdentifier) { Value = handles[i] });
            }

            await using SqlDataReader reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                healthy.Add(reader.GetGuid(0));
            }

            suppress.Complete();
        }
        catch (SqlException)
        {
            // Graceful least-privilege degradation if VIEW DATABASE STATE is not granted: caller refreshes chunk handles safely.
            healthy.Clear();
        }

        return healthy;
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.UnsubscribedPublish,
        Level = LogLevel.Debug,
        Message = "Published event of type '{MessageType}' matched 0 subscribers; completing cleanly without SQL SEND.")]
    private static partial void LogUnsubscribedPublish(ILogger logger, string messageType);

    private readonly record struct TargetSlot(string ServiceUri, int SlotIndex, DialogPoolManager.CachedDialogSlot Slot);
}
