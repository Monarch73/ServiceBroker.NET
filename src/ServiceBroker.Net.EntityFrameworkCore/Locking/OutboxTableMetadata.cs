namespace ServiceBroker.Net.EntityFrameworkCore.Locking;

internal sealed record OutboxTableMetadata(
    string QualifiedTableName,
    string SequenceNumberColumn,
    string DeliveredAtUtcColumn,
    string NextAttemptAtUtcColumn,
    string LockedUntilUtcColumn,
    string LockIdColumn,
    IReadOnlyList<string> OrderedColumns);
