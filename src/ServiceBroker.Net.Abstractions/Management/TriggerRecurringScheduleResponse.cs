namespace ServiceBroker.Net.Management;

/// <summary>
/// Response returned by <c>POST /api/v1/recurring/{key}/trigger</c>.
/// </summary>
/// <param name="ScheduleKey">Unique logical identifier of the triggered recurring schedule.</param>
/// <param name="MessageId">Unique identifier (UUIDv7) of the message dispatched by the manual trigger.</param>
/// <param name="TriggeredAtUtc">UTC timestamp when the manual trigger dispatched the message.</param>
public sealed record TriggerRecurringScheduleResponse(
    string ScheduleKey,
    Guid MessageId,
    DateTimeOffset TriggeredAtUtc);
