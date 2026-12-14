namespace ServiceBroker.Net.Service.Broker;

internal enum DeliveryNackAction
{
    DeadLetter = 0,
    DelayedRedelivery = 1,
    RequestFault = 2,
    Discard = 3,
}
