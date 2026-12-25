using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Client.Configuration;

/// <summary>
/// Shared evaluator for <c>Handle</c>/<c>Ignore</c> exception filter rules across retry, kill switch, and circuit breaker policies.
/// Denylist (<c>Ignore</c>) always takes precedence over allowlist (<c>Handle</c>).
/// </summary>
internal static class ExceptionFilterMatcher
{
    public static ExceptionFilterRule CreateRule<TException>(Func<TException, bool>? predicate = null)
        where TException : Exception
    {
        Func<Exception, bool>? wrapped = predicate is null ? null : ex => predicate((TException)ex);
        return new ExceptionFilterRule(typeof(TException), wrapped);
    }

    public static bool ShouldHandle(
        Exception exception,
        IReadOnlyList<ExceptionFilterRule> handleRules,
        IReadOnlyList<ExceptionFilterRule> ignoreRules,
        bool excludeCircuitBreakerOpenByDefault = false)
    {
        ArgumentNullException.ThrowIfNull(exception);
        ArgumentNullException.ThrowIfNull(handleRules);
        ArgumentNullException.ThrowIfNull(ignoreRules);

        if (exception is OutOfMemoryException or MessageSerializationException)
        {
            return false;
        }

        foreach (ExceptionFilterRule ignore in ignoreRules)
        {
            if (ignore.Matches(exception))
            {
                return false;
            }
        }

        if (excludeCircuitBreakerOpenByDefault && exception is CircuitBreakerOpenException)
        {
            foreach (ExceptionFilterRule handle in handleRules)
            {
                if (handle.ExceptionType == typeof(CircuitBreakerOpenException) && handle.Matches(exception))
                {
                    return true;
                }
            }

            return false;
        }

        if (handleRules.Count > 0)
        {
            foreach (ExceptionFilterRule handle in handleRules)
            {
                if (handle.Matches(exception))
                {
                    return true;
                }
            }

            return false;
        }

        return true;
    }
}
