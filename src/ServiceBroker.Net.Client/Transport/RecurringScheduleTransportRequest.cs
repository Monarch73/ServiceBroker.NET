using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Client.Transport;

/// <summary>
/// Transport representation of a recurring CRON schedule upsert request submitted to <c>ServiceBroker.Net.Service</c>.
/// </summary>
internal sealed record RecurringScheduleTransportRequest(
    string ScheduleKey,
    string CronExpression,
    string TimeZoneId,
    RecurringMisfirePolicy MisfirePolicy,
    ScheduledTransportOperationKind OperationKind,
    OutgoingTransportMessage Message,
    long? TimeToLiveMs);
