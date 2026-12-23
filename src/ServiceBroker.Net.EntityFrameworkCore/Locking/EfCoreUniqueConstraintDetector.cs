using System.Collections.Concurrent;
using System.Data.Common;
using System.Reflection;
using Microsoft.EntityFrameworkCore;

namespace ServiceBroker.Net.EntityFrameworkCore.Locking;

internal static class EfCoreUniqueConstraintDetector
{
    private const string PostgresUniqueViolationSqlState = "23505";
    private const int SqlServerUniqueIndexError = 2601;
    private const int SqlServerPrimaryKeyError = 2627;
    private const int MySqlDuplicateEntryError = 1062;
    private const int SqliteConstraintErrorCode = 19;
    private const int SqliteConstraintPrimaryKeyExtendedCode = 1555;
    private const int SqliteConstraintUniqueExtendedCode = 2067;

    private static readonly ConcurrentDictionary<Type, ExceptionPropertyCache> PropertyCache = new();

    internal static bool IsUniqueConstraintViolation(DbUpdateException exception)
    {
        ArgumentNullException.ThrowIfNull(exception);

        Exception? current = exception.InnerException;
        while (current is not null)
        {
            if (current is DbException dbException && IsUniqueConstraintDbException(dbException))
            {
                return true;
            }

            current = current.InnerException;
        }

        return false;
    }

    private static bool IsUniqueConstraintDbException(DbException dbException)
    {
        if (string.Equals(dbException.SqlState, PostgresUniqueViolationSqlState, StringComparison.Ordinal))
        {
            return true;
        }

        ExceptionPropertyCache properties = PropertyCache.GetOrAdd(
            dbException.GetType(),
            static type => new ExceptionPropertyCache(
                type.GetProperty("Number", BindingFlags.Instance | BindingFlags.Public),
                type.GetProperty("SqliteExtendedErrorCode", BindingFlags.Instance | BindingFlags.Public),
                type.GetProperty("SqliteErrorCode", BindingFlags.Instance | BindingFlags.Public)));

        if (TryGetIntProperty(properties.Number, dbException) is SqlServerUniqueIndexError or SqlServerPrimaryKeyError or MySqlDuplicateEntryError)
        {
            return true;
        }

        if (TryGetIntProperty(properties.SqliteExtendedErrorCode, dbException) is SqliteConstraintPrimaryKeyExtendedCode or SqliteConstraintUniqueExtendedCode)
        {
            return true;
        }

        return TryGetIntProperty(properties.SqliteErrorCode, dbException) == SqliteConstraintErrorCode;
    }

    private static int? TryGetIntProperty(PropertyInfo? property, object target)
    {
        if (property is null || property.PropertyType != typeof(int))
        {
            return null;
        }

        return property.GetValue(target) is int code ? code : null;
    }

    private sealed record ExceptionPropertyCache(
        PropertyInfo? Number,
        PropertyInfo? SqliteExtendedErrorCode,
        PropertyInfo? SqliteErrorCode);
}
