namespace ServiceBroker.Net.Sagas.Configuration;

internal enum MissingInstancePolicy
{
    Fault = 0,
    Discard = 1,
    Execute = 2,
}
