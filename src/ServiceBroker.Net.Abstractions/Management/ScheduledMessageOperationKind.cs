namespace ServiceBroker.Net.Management;

/// <summary>
/// Identifies whether a scheduled message performs a point-to-point send or a multicast publish upon dispatch.
/// </summary>
public enum ScheduledMessageOperationKind
{
    /// <summary>Point-to-point command send to a target receive endpoint.</summary>
    Send = 0,

    /// <summary>Publish-subscribe multicast event broadcast.</summary>
    Publish = 1,
}
