namespace ServiceBroker.Net.Client.Configuration;

internal sealed record ExceptionFilterRule(Type ExceptionType, Func<Exception, bool>? Predicate)
{
    public bool Matches(Exception exception) =>
        ExceptionType.IsInstanceOfType(exception) && (Predicate is null || Predicate(exception));
}
