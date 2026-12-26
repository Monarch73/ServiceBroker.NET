using System.Data;
using Microsoft.Data.SqlClient;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// SQL Server implementation of <see cref="ISubscriptionStore"/> backed by <c>[sb].[Subscriptions]</c>.
/// </summary>
internal sealed class SqlSubscriptionStore : ISubscriptionStore
{
    private readonly IBrokerTransactionFactory _transactionFactory;

    public SqlSubscriptionStore(IBrokerTransactionFactory transactionFactory)
    {
        ArgumentNullException.ThrowIfNull(transactionFactory);
        _transactionFactory = transactionFactory;
    }

    public Task UpsertSubscriptionsAsync(
        string schemaName,
        string endpointName,
        string subscriberService,
        IReadOnlyList<string> messageTypes,
        DateTime nowUtc,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messageTypes);
        string validSchema = SqlIdentifierValidator.ValidateSchemaName(schemaName);
        string validEndpoint = SqlIdentifierValidator.ValidateEndpointName(endpointName);
        string validServiceUri = SqlIdentifierValidator.ValidateServiceBrokerUri(subscriberService);

        if (messageTypes.Count == 0)
        {
            return Task.CompletedTask;
        }

        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(validSchema, TopologyModel.SubscriptionsTableName);

        return _transactionFactory.ExecuteAutonomousAsync(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                foreach (string urn in messageTypes)
                {
                    DefaultMessageTypeNameFormatter.ValidateUrn(urn, requireCanonicalMessageFormat: false);
                    await using var cmd = new SqlCommand(
                        $"""
                         UPDATE {tableName} WITH (UPDLOCK, HOLDLOCK)
                         SET [EndpointName]  = @endpointName,
                             [LastSeenAtUtc] = @nowUtc
                         WHERE [MessageType]       = @messageType
                           AND [SubscriberService] = @subscriberService;

                         IF @@ROWCOUNT = 0
                         BEGIN
                             INSERT INTO {tableName}
                                 ([MessageType], [SubscriberService], [EndpointName], [RegisteredAtUtc], [LastSeenAtUtc])
                             VALUES
                                 (@messageType, @subscriberService, @endpointName, @nowUtc, @nowUtc);
                         END
                         """,
                        sqlTx.Connection,
                        sqlTx.Transaction);

                    cmd.Parameters.Add(new SqlParameter("@messageType", SqlDbType.NVarChar, 256) { Value = urn });
                    cmd.Parameters.Add(new SqlParameter("@subscriberService", SqlDbType.NVarChar, 256) { Value = validServiceUri });
                    cmd.Parameters.Add(new SqlParameter("@endpointName", SqlDbType.NVarChar, 128) { Value = validEndpoint });
                    cmd.Parameters.Add(new SqlParameter("@nowUtc", SqlDbType.DateTime2, 3) { Value = nowUtc });

                    await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                }
            },
            cancellationToken);
    }

    public Task<IReadOnlyList<SubscriptionDto>> ListSubscriptionsAsync(
        string schemaName,
        CancellationToken cancellationToken = default)
    {
        string validSchema = SqlIdentifierValidator.ValidateSchemaName(schemaName);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(validSchema, TopologyModel.SubscriptionsTableName);

        return _transactionFactory.ExecuteAutonomousAsync<IReadOnlyList<SubscriptionDto>>(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                var rows = new List<SubscriptionDto>();

                await using var cmd = new SqlCommand(
                    $"""
                     SELECT [MessageType], [SubscriberService], [EndpointName], [RegisteredAtUtc], [LastSeenAtUtc]
                     FROM {tableName}
                     ORDER BY [MessageType] ASC, [EndpointName] ASC, [SubscriberService] ASC;
                     """,
                    sqlTx.Connection,
                    sqlTx.Transaction);

                await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    rows.Add(new SubscriptionDto(
                        MessageType: reader.GetString(0),
                        SubscriberService: reader.GetString(1),
                        EndpointName: reader.GetString(2),
                        RegisteredAtUtc: new DateTimeOffset(DateTime.SpecifyKind(reader.GetDateTime(3), DateTimeKind.Utc)),
                        LastSeenAtUtc: new DateTimeOffset(DateTime.SpecifyKind(reader.GetDateTime(4), DateTimeKind.Utc))));
                }

                return rows;
            },
            cancellationToken);
    }

    public Task<bool> DeleteSubscriptionAsync(
        string schemaName,
        string messageType,
        string subscriberService,
        CancellationToken cancellationToken = default)
    {
        string validSchema = SqlIdentifierValidator.ValidateSchemaName(schemaName);
        DefaultMessageTypeNameFormatter.ValidateUrn(messageType, requireCanonicalMessageFormat: false);
        string validServiceUri = SqlIdentifierValidator.ValidateServiceBrokerUri(subscriberService);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(validSchema, TopologyModel.SubscriptionsTableName);

        return _transactionFactory.ExecuteAutonomousAsync(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                await using var cmd = new SqlCommand(
                    $"""
                     DELETE FROM {tableName}
                     WHERE [MessageType]       = @messageType
                       AND [SubscriberService] = @subscriberService;
                     """,
                    sqlTx.Connection,
                    sqlTx.Transaction);
                cmd.Parameters.Add(new SqlParameter("@messageType", SqlDbType.NVarChar, 256) { Value = messageType });
                cmd.Parameters.Add(new SqlParameter("@subscriberService", SqlDbType.NVarChar, 256) { Value = validServiceUri });

                int affected = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                return affected > 0;
            },
            cancellationToken);
    }

    public Task<int> DeleteSubscriptionsForServiceAsync(
        string schemaName,
        string subscriberService,
        CancellationToken cancellationToken = default)
    {
        string validSchema = SqlIdentifierValidator.ValidateSchemaName(schemaName);
        string validServiceUri = SqlIdentifierValidator.ValidateServiceBrokerUri(subscriberService);
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(validSchema, TopologyModel.SubscriptionsTableName);

        return _transactionFactory.ExecuteAutonomousAsync(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                await using var cmd = new SqlCommand(
                    $"DELETE FROM {tableName} WHERE [SubscriberService] = @subscriberService;",
                    sqlTx.Connection,
                    sqlTx.Transaction);
                cmd.Parameters.Add(new SqlParameter("@subscriberService", SqlDbType.NVarChar, 256) { Value = validServiceUri });

                return await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
            },
            cancellationToken);
    }

    public Task<IReadOnlyList<(string MessageType, string SubscriberService)>> LoadSubscriptionIndexAsync(
        string schemaName,
        CancellationToken cancellationToken = default)
    {
        string tableName = SqlIdentifierValidator.FormatSchemaQualifiedObject(schemaName, TopologyModel.SubscriptionsTableName);

        return _transactionFactory.ExecuteAutonomousAsync<IReadOnlyList<(string MessageType, string SubscriberService)>>(
            async (tx, ct) =>
            {
                SqlBrokerTransactionContext sqlTx = SqlBrokerTransactionContext.Unwrap(tx);
                var pairs = new List<(string MessageType, string SubscriberService)>();

                await using var cmd = new SqlCommand(
                    $"SELECT [MessageType], [SubscriberService] FROM {tableName};",
                    sqlTx.Connection,
                    sqlTx.Transaction);

                await using SqlDataReader reader = await cmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                {
                    pairs.Add((reader.GetString(0), reader.GetString(1)));
                }

                return pairs;
            },
            cancellationToken);
    }
}
