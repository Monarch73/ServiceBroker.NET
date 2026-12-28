namespace ServiceBroker.Net.Management;

/// <summary>
/// Lifecycle status of a scheduled message stored in the broker scheduler table.
/// </summary>
public enum ScheduledMessageStatus
{
    /// <summary>The message is awaiting timer expiration and dispatch.</summary>
    Pending = 0,

    /// <summary>The timer fired and the message was dispatched to its target endpoint(s).</summary>
    Dispatched = 1,

    /// <summary>The scheduled message was cancelled prior to dispatch.</summary>
    Cancelled = 2,

    /// <summary>The timer fired, but dispatch failed permanently and the message was set aside.</summary>
    Failed = 3,
}
