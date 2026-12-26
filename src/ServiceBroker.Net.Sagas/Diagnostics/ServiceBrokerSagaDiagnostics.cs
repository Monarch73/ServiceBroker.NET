using System.Diagnostics;
using ServiceBroker.Net.Diagnostics;

namespace ServiceBroker.Net.Sagas.Diagnostics;

/// <summary>
/// OpenTelemetry child-span helpers attached to <see cref="ServiceBrokerDiagnostics.ActivitySource"/>
/// for ServiceBroker.NET saga event execution.
/// </summary>
public static class ServiceBrokerSagaDiagnostics
{
    /// <summary>Tag storing the logical state machine type name (bounded cardinality).</summary>
    public const string MachineTag = "servicebroker.saga.machine";

    /// <summary>Tag storing the logical saga event name (bounded cardinality).</summary>
    public const string EventTag = "servicebroker.saga.event";

    /// <summary>Tag storing the saga state before handling the event (bounded cardinality).</summary>
    public const string FromStateTag = "servicebroker.saga.state.from";

    /// <summary>Tag storing the saga state after handling the event (bounded cardinality).</summary>
    public const string ToStateTag = "servicebroker.saga.state.to";

    /// <summary>Tag storing the bounded outcome classification of the saga dispatch.</summary>
    public const string OutcomeTag = "servicebroker.saga.outcome";

    /// <summary>
    /// Starts an <see cref="ActivityKind.Internal"/> child span on <see cref="ServiceBrokerDiagnostics.ActivitySource"/>
    /// named <c>"saga {stateMachineName} {eventName}"</c>.
    /// </summary>
    /// <param name="stateMachineName">The logical state machine name.</param>
    /// <param name="eventName">The logical event name.</param>
    /// <param name="correlationId">The optional saga correlation identifier (span tag only; never used in metrics).</param>
    /// <returns>The started <see cref="Activity"/>, or <see langword="null"/> when no listener is sampling.</returns>
    public static Activity? StartSagaActivity(string stateMachineName, string eventName, Guid? correlationId = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(stateMachineName);
        ArgumentException.ThrowIfNullOrWhiteSpace(eventName);

        Activity? activity = ServiceBrokerDiagnostics.ActivitySource.StartActivity(
            $"saga {stateMachineName} {eventName}",
            ActivityKind.Internal);

        if (activity is null)
        {
            return null;
        }

        if (activity.IsAllDataRequested)
        {
            activity.SetTag(MachineTag, stateMachineName);
            activity.SetTag(EventTag, eventName);
            if (correlationId is { } id && id != Guid.Empty)
            {
                activity.SetTag(ServiceBrokerDiagnostics.Tags.ServiceBrokerCorrelationId, id.ToString("D"));
            }
        }

        return activity;
    }

    /// <summary>
    /// Records the bounded state-transition and outcome tags on an active saga span.
    /// </summary>
    /// <param name="activity">The active span, or <see langword="null"/>.</param>
    /// <param name="fromState">The state name before handling the event.</param>
    /// <param name="toState">The state name after handling the event.</param>
    /// <param name="outcome">The bounded outcome label.</param>
    public static void SetOutcome(Activity? activity, string? fromState, string? toState, string outcome)
    {
        if (activity is null || !activity.IsAllDataRequested)
        {
            return;
        }

        if (!string.IsNullOrEmpty(fromState))
        {
            activity.SetTag(FromStateTag, fromState);
        }

        if (!string.IsNullOrEmpty(toState))
        {
            activity.SetTag(ToStateTag, toState);
        }

        activity.SetTag(OutcomeTag, outcome);
    }

    /// <summary>
    /// Records a sanitized exception event and error status on an active saga span.
    /// </summary>
    /// <param name="activity">The active span, or <see langword="null"/>.</param>
    /// <param name="exception">The exception to record.</param>
    public static void RecordException(Activity? activity, Exception exception) =>
        ServiceBrokerDiagnostics.RecordException(activity, exception);
}
