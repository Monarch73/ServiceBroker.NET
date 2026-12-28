using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Client.Configuration;

/// <summary>
/// Compiled startup declaration for a recurring CRON send or publish schedule executed during host startup.
/// </summary>
internal sealed record StartupRecurringScheduleDefinition(
    string ScheduleKey,
    bool IsPublish,
    string? EndpointName,
    string CronExpression,
    string TimeZoneId,
    RecurringMisfirePolicy MisfirePolicy,
    string? PartitionKey,
    TimeSpan? TimeToLive,
    IReadOnlyDictionary<string, string> Headers,
    object Message,
    Type MessageClrType,
    string? RoutingKey = null);
