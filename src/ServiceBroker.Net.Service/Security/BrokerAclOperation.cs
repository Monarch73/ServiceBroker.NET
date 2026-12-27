namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Operations evaluated by the gRPC endpoint and message-type ACL engine.
/// </summary>
internal enum BrokerAclOperation
{
    Send,
    Publish,
    Consume,
    Request,
    RegisterEndpoint,
    ScheduleSend,
    SchedulePublish,
    CancelSchedule,
    ManageRecurringSchedule,
}
