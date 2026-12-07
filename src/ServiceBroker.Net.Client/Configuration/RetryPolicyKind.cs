namespace ServiceBroker.Net.Client.Configuration;

internal enum RetryPolicyKind
{
    None = 0,
    Immediate = 1,
    Interval = 2,
    Intervals = 3,
    Exponential = 4,
}
