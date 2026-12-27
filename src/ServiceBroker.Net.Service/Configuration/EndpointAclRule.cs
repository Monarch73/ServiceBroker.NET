namespace ServiceBroker.Net.Service.Configuration;

/// <summary>
/// Defines an additive allow-only ACL rule matching a principal (exact or <c>"*"</c>) or role.
/// All operations are denied by default whenever gRPC authentication is enabled.
/// </summary>
public sealed class EndpointAclRule
{
    /// <summary>
    /// Gets or sets an optional principal identifier matched case-insensitively (or <c>"*"</c> to match any authenticated principal).
    /// </summary>
    public string? Principal { get; set; }

    /// <summary>
    /// Gets or sets an optional role or scope name matched case-insensitively against the principal's roles.
    /// </summary>
    public string? Role { get; set; }

    /// <summary>
    /// Gets or sets endpoint glob patterns (case-insensitive) allowed for point-to-point <c>Send</c>, <c>SendBatch</c>,
    /// and in-stream <c>DeliveryAck.downstream_sends</c>.
    /// </summary>
    public List<string> AllowSend { get; set; } = [];

    /// <summary>
    /// Gets or sets message type URN glob patterns (case-sensitive ordinal) allowed for <c>Publish</c>, <c>PublishBatch</c>,
    /// and in-stream <c>DeliveryAck.downstream_publishes</c>.
    /// </summary>
    public List<string> AllowPublish { get; set; } = [];

    /// <summary>
    /// Gets or sets endpoint glob patterns (case-insensitive) allowed for <c>ConsumeStream</c>.
    /// </summary>
    public List<string> AllowConsume { get; set; } = [];

    /// <summary>
    /// Gets or sets endpoint glob patterns (case-insensitive) allowed for <c>Request</c>.
    /// </summary>
    public List<string> AllowRequest { get; set; } = [];

    /// <summary>
    /// Gets or sets endpoint glob patterns (case-insensitive) allowed for <c>RegisterEndpoint</c>.
    /// </summary>
    public List<string> AllowRegisterEndpoint { get; set; } = [];

    /// <summary>
    /// Gets or sets endpoint glob patterns (case-insensitive) allowed for scheduled point-to-point sends.
    /// </summary>
    public List<string> AllowScheduleSend { get; set; } = [];

    /// <summary>
    /// Gets or sets message type URN glob patterns (case-sensitive ordinal) allowed for scheduled event publishes.
    /// </summary>
    public List<string> AllowSchedulePublish { get; set; } = [];

    /// <summary>
    /// Gets or sets whether principals matching this rule are permitted to call <c>CancelScheduledMessage</c> (default <see langword="false"/>).
    /// </summary>
    public bool AllowCancelSchedule { get; set; }

    /// <summary>
    /// Gets or sets schedule key glob patterns (case-insensitive) allowed for recurring CRON schedule management
    /// (<c>UpsertRecurringSchedule</c>, <c>PauseRecurringSchedule</c>, <c>ResumeRecurringSchedule</c>,
    /// <c>TriggerRecurringSchedule</c>, and <c>DeleteRecurringSchedule</c>).
    /// Upserts additionally require <see cref="AllowScheduleSend"/> or <see cref="AllowSchedulePublish"/> for the target.
    /// </summary>
    public List<string> AllowManageRecurringSchedules { get; set; } = [];
}
