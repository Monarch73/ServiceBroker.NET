using System.Data;
using System.Data.Common;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Metadata;
using Microsoft.EntityFrameworkCore.Storage;
using ServiceBroker.Net.EntityFrameworkCore.Entities;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Outbox;

namespace ServiceBroker.Net.EntityFrameworkCore.Locking;

internal static class EfCoreRelationalMetadataHelper
{
    internal const string LimitParameterName = "@limit";
    internal const string NowParameterName = "@now";
    internal const string LockIdParameterName = "@lockId";
    internal const string LockedUntilParameterName = "@lockedUntil";

    internal static readonly string[] OrderedOutboxPropertyNames =
    [
        nameof(OutboxMessage.SequenceNumber),
        nameof(OutboxMessage.MessageId),
        nameof(OutboxMessage.OutboxId),
        nameof(OutboxMessage.InboxMessageId),
        nameof(OutboxMessage.InboxEndpointName),
        nameof(OutboxMessage.OperationKind),
        nameof(OutboxMessage.EndpointName),
        nameof(OutboxMessage.PartitionKey),
        nameof(OutboxMessage.PrimaryMessageType),
        nameof(OutboxMessage.MessageTypesJson),
        nameof(OutboxMessage.TraceParent),
        nameof(OutboxMessage.TraceState),
        nameof(OutboxMessage.EnvelopeJsonUtf8),
        nameof(OutboxMessage.CreatedAtUtc),
        nameof(OutboxMessage.DeliveredAtUtc),
        nameof(OutboxMessage.LockId),
        nameof(OutboxMessage.LockedUntilUtc),
        nameof(OutboxMessage.AttemptCount),
        nameof(OutboxMessage.NextAttemptAtUtc),
        nameof(OutboxMessage.LastError),
        nameof(OutboxMessage.ScheduleTokenId),
        nameof(OutboxMessage.ScheduledEnqueueTimeUtc),
    ];

    /// <summary>
    /// Validates in-memory that both <see cref="OutboxMessage"/> and <see cref="InboxState"/>
    /// are mapped on <paramref name="dbContext"/> without opening a database connection.
    /// </summary>
    /// <typeparam name="TDbContext">The application <see cref="DbContext"/> type.</typeparam>
    /// <param name="dbContext">The context whose EF Core model should be inspected.</param>
    internal static void EnsureModelConfigured<TDbContext>(DbContext dbContext)
        where TDbContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(dbContext);

        if (dbContext.Model.FindEntityType(typeof(OutboxMessage)) is null)
        {
            throw new ServiceBrokerConfigurationException(
                $"Entity '{nameof(OutboxMessage)}' is not mapped on DbContext '{typeof(TDbContext).Name}'. " +
                "Call 'modelBuilder.AddServiceBrokerOutboxInboxEntities()' inside OnModelCreating.");
        }

        if (dbContext.Model.FindEntityType(typeof(InboxState)) is null)
        {
            throw new ServiceBrokerConfigurationException(
                $"Entity '{nameof(InboxState)}' is not mapped on DbContext '{typeof(TDbContext).Name}'. " +
                "Call 'modelBuilder.AddServiceBrokerOutboxInboxEntities()' inside OnModelCreating.");
        }
    }

    internal static OutboxTableMetadata ResolveOutboxTableMetadata(DbContext dbContext)
    {
        ArgumentNullException.ThrowIfNull(dbContext);

        IEntityType entityType = dbContext.Model.FindEntityType(typeof(OutboxMessage))
            ?? throw new ServiceBrokerConfigurationException(
                $"Entity '{nameof(OutboxMessage)}' is not mapped on DbContext '{dbContext.GetType().Name}'. " +
                "Call 'modelBuilder.AddServiceBrokerOutboxInboxEntities()' inside OnModelCreating.");

        string tableName = entityType.GetTableName()
            ?? throw new ServiceBrokerConfigurationException(
                $"Entity '{nameof(OutboxMessage)}' on DbContext '{dbContext.GetType().Name}' is not mapped to a relational table.");

        string? schema = entityType.GetSchema();
        StoreObjectIdentifier storeObject = StoreObjectIdentifier.Table(tableName, schema);
        ISqlGenerationHelper sqlHelper = dbContext.Database.GetService<ISqlGenerationHelper>();

        string qualifiedTable = string.IsNullOrEmpty(schema)
            ? sqlHelper.DelimitIdentifier(tableName)
            : $"{sqlHelper.DelimitIdentifier(schema)}.{sqlHelper.DelimitIdentifier(tableName)}";

        string ResolveColumn(string propertyName)
        {
            IProperty property = entityType.FindProperty(propertyName)
                ?? throw new ServiceBrokerConfigurationException(
                    $"Property '{propertyName}' is missing from entity '{nameof(OutboxMessage)}' on DbContext '{dbContext.GetType().Name}'.");

            string columnName = property.GetColumnName(storeObject)
                ?? throw new ServiceBrokerConfigurationException(
                    $"Property '{propertyName}' on entity '{nameof(OutboxMessage)}' is not mapped to a relational column.");

            return sqlHelper.DelimitIdentifier(columnName);
        }

        var orderedColumns = new string[OrderedOutboxPropertyNames.Length];
        for (int i = 0; i < OrderedOutboxPropertyNames.Length; i++)
        {
            orderedColumns[i] = ResolveColumn(OrderedOutboxPropertyNames[i]);
        }

        return new OutboxTableMetadata(
            QualifiedTableName: qualifiedTable,
            SequenceNumberColumn: orderedColumns[0],
            DeliveredAtUtcColumn: orderedColumns[14],
            NextAttemptAtUtcColumn: orderedColumns[18],
            LockedUntilUtcColumn: orderedColumns[16],
            LockIdColumn: orderedColumns[15],
            OrderedColumns: orderedColumns);
    }

    internal static async Task<IReadOnlyList<OutboxMessage>> ExecuteClaimQueryAsync(
        DbContext dbContext,
        string sql,
        Guid lockId,
        int limit,
        DateTime nowUtc,
        DateTime lockedUntilUtc,
        DbType dateTimeDbType,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(dbContext);
        ArgumentException.ThrowIfNullOrWhiteSpace(sql);

        if (limit <= 0)
        {
            return [];
        }

        DateTime normalizedNowUtc = NormalizeUtc(nowUtc);
        DateTime normalizedLockedUntilUtc = NormalizeUtc(lockedUntilUtc);

        DbConnection connection = dbContext.Database.GetDbConnection();
        bool openedLocally = false;

        if (connection.State != ConnectionState.Open)
        {
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
            openedLocally = true;
        }

        try
        {
            await using DbCommand command = connection.CreateCommand();
            command.CommandText = sql;
            command.Transaction = dbContext.Database.CurrentTransaction?.GetDbTransaction();

            if (dbContext.Database.GetCommandTimeout() is { } commandTimeout)
            {
                command.CommandTimeout = commandTimeout;
            }

            AddParameter(command, LimitParameterName, limit, DbType.Int32);
            AddParameter(command, NowParameterName, normalizedNowUtc, dateTimeDbType);
            AddParameter(command, LockIdParameterName, lockId, DbType.Guid);
            AddParameter(command, LockedUntilParameterName, normalizedLockedUntilUtc, dateTimeDbType);

            var claimed = new List<OutboxMessage>();
            await using DbDataReader reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);

            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                claimed.Add(ReadOutboxMessage(reader));
            }

            claimed.Sort(static (left, right) => left.SequenceNumber.CompareTo(right.SequenceNumber));
            return claimed;
        }
        finally
        {
            if (openedLocally && connection.State != ConnectionState.Closed)
            {
                await connection.CloseAsync().ConfigureAwait(false);
            }
        }
    }

    internal static DateTime NormalizeUtc(DateTime value) => value.Kind switch
    {
        DateTimeKind.Utc => value,
        DateTimeKind.Local => value.ToUniversalTime(),
        _ => DateTime.SpecifyKind(value, DateTimeKind.Utc),
    };

    private static void AddParameter(DbCommand command, string name, object value, DbType dbType)
    {
        DbParameter parameter = command.CreateParameter();
        parameter.ParameterName = name;
        parameter.DbType = dbType;
        parameter.Value = value;
        command.Parameters.Add(parameter);
    }

    private static OutboxMessage ReadOutboxMessage(DbDataReader reader) => new()
    {
        SequenceNumber = reader.GetInt64(0),
        MessageId = reader.GetGuid(1),
        OutboxId = reader.IsDBNull(2) ? null : reader.GetGuid(2),
        InboxMessageId = reader.IsDBNull(3) ? null : reader.GetGuid(3),
        InboxEndpointName = reader.IsDBNull(4) ? null : reader.GetString(4),
        OperationKind = (OutboxOperationKind)reader.GetInt32(5),
        EndpointName = reader.GetString(6),
        PartitionKey = reader.IsDBNull(7) ? null : reader.GetString(7),
        PrimaryMessageType = reader.GetString(8),
        MessageTypesJson = reader.GetString(9),
        TraceParent = reader.IsDBNull(10) ? null : reader.GetString(10),
        TraceState = reader.IsDBNull(11) ? null : reader.GetString(11),
        EnvelopeJsonUtf8 = ReadBytes(reader, 12),
        CreatedAtUtc = NormalizeUtc(reader.GetDateTime(13)),
        DeliveredAtUtc = reader.IsDBNull(14) ? null : NormalizeUtc(reader.GetDateTime(14)),
        LockId = reader.IsDBNull(15) ? null : reader.GetGuid(15),
        LockedUntilUtc = reader.IsDBNull(16) ? null : NormalizeUtc(reader.GetDateTime(16)),
        AttemptCount = reader.GetInt32(17),
        NextAttemptAtUtc = reader.IsDBNull(18) ? null : NormalizeUtc(reader.GetDateTime(18)),
        LastError = reader.IsDBNull(19) ? null : reader.GetString(19),
        ScheduleTokenId = reader.IsDBNull(20) ? null : reader.GetGuid(20),
        ScheduledEnqueueTimeUtc = reader.IsDBNull(21) ? null : NormalizeUtc(reader.GetDateTime(21)),
    };

    private static byte[] ReadBytes(DbDataReader reader, int ordinal)
    {
        if (reader.GetValue(ordinal) is byte[] bytes)
        {
            return bytes;
        }

        long length = reader.GetBytes(ordinal, 0, null, 0, 0);
        byte[] buffer = new byte[length];
        _ = reader.GetBytes(ordinal, 0, buffer, 0, buffer.Length);
        return buffer;
    }
}
