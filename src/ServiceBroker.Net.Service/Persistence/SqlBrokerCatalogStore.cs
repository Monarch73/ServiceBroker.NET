using Microsoft.Data.SqlClient;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// SQL Server implementation of <see cref="IBrokerCatalogStore"/> backed by <see cref="SqlBrokerCatalogReader"/>.
/// </summary>
internal sealed class SqlBrokerCatalogStore : IBrokerCatalogStore
{
    private readonly ISqlConnectionFactory _connectionFactory;

    public SqlBrokerCatalogStore(ISqlConnectionFactory connectionFactory)
    {
        ArgumentNullException.ThrowIfNull(connectionFactory);
        _connectionFactory = connectionFactory;
    }

    public string TargetDescription => _connectionFactory.DescribeTarget();

    public async Task<BrokerDiagnosticsCatalogSnapshot> ReadDiagnosticsSnapshotAsync(
        string schemaName,
        int maxTransmissionQueueErrors,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(schemaName);

        await using SqlConnection connection = await _connectionFactory
            .CreateOpenConnectionAsync(cancellationToken)
            .ConfigureAwait(false);

        bool isBrokerEnabled = await SqlBrokerCatalogReader
            .QueryIsBrokerEnabledAsync(connection, cancellationToken)
            .ConfigureAwait(false);
        Dictionary<string, (bool IsReceiveEnabled, long RowCount)> queueStats =
            await SqlBrokerCatalogReader
                .QueryQueueStatsAsync(connection, schemaName, cancellationToken)
                .ConfigureAwait(false);
        Dictionary<string, string> queueServiceUris =
            await SqlBrokerCatalogReader
                .QueryQueueServiceUrisAsync(connection, schemaName, cancellationToken)
                .ConfigureAwait(false);
        List<ConversationStateCountDto> conversationStates =
            await SqlBrokerCatalogReader
                .TryQueryConversationStatesAsync(connection, cancellationToken)
                .ConfigureAwait(false);
        List<TransmissionQueueErrorDto> txErrors =
            await SqlBrokerCatalogReader
                .TryQueryTransmissionQueueErrorsAsync(connection, maxTransmissionQueueErrors, cancellationToken)
                .ConfigureAwait(false);

        return new BrokerDiagnosticsCatalogSnapshot(
            IsBrokerEnabled: isBrokerEnabled,
            QueueStats: queueStats,
            QueueServiceUris: queueServiceUris,
            ConversationStates: conversationStates,
            TransmissionErrors: txErrors);
    }
}
