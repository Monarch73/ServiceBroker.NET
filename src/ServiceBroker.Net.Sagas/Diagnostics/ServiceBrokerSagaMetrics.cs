using System.Diagnostics;
using System.Diagnostics.Metrics;
using ServiceBroker.Net.Diagnostics;

namespace ServiceBroker.Net.Sagas.Diagnostics;

/// <summary>
/// Bounded-cardinality OpenTelemetry metrics attached to <see cref="ServiceBrokerMetrics.Meter"/>
/// for ServiceBroker.NET sagas. High-cardinality identifiers such as <c>CorrelationId</c> are never emitted.
/// </summary>
public static class ServiceBrokerSagaMetrics
{
    private static readonly Counter<long> SagasStartedCounter = ServiceBrokerMetrics.Meter.CreateCounter<long>(
        "servicebroker.sagas.started",
        unit: "{saga}",
        description: "Total saga instances created.");

    private static readonly Counter<long> SagaTransitionsCounter = ServiceBrokerMetrics.Meter.CreateCounter<long>(
        "servicebroker.sagas.transitions",
        unit: "{transition}",
        description: "Total saga state transitions completed.");

    private static readonly Counter<long> SagasFinalizedCounter = ServiceBrokerMetrics.Meter.CreateCounter<long>(
        "servicebroker.sagas.finalized",
        unit: "{saga}",
        description: "Total saga instances that reached the Final state.");

    private static readonly Counter<long> ConcurrencyConflictsCounter = ServiceBrokerMetrics.Meter.CreateCounter<long>(
        "servicebroker.sagas.concurrency_conflicts",
        unit: "{conflict}",
        description: "Total saga repository concurrency conflicts encountered.");

    private static readonly Counter<long> StaleSchedulesIgnoredCounter = ServiceBrokerMetrics.Meter.CreateCounter<long>(
        "servicebroker.sagas.stale_schedules_ignored",
        unit: "{message}",
        description: "Total stale scheduled messages discarded after token verification failed.");

    private static readonly Counter<long> UnhandledEventsCounter = ServiceBrokerMetrics.Meter.CreateCounter<long>(
        "servicebroker.sagas.unhandled_events",
        unit: "{event}",
        description: "Total saga events arriving in states without a matching handler.");

    private static readonly Histogram<double> SagaDurationMsHistogram = ServiceBrokerMetrics.Meter.CreateHistogram<double>(
        "servicebroker.sagas.duration",
        unit: "ms",
        description: "Saga event execution duration in milliseconds.");

    /// <summary>Records creation of a new saga instance.</summary>
    /// <param name="machineName">The bounded state machine name.</param>
    /// <param name="eventName">The bounded initiating event name.</param>
    public static void RecordStarted(string machineName, string eventName) =>
        SagasStartedCounter.Add(
            1,
            new KeyValuePair<string, object?>(ServiceBrokerSagaDiagnostics.MachineTag, machineName),
            new KeyValuePair<string, object?>(ServiceBrokerSagaDiagnostics.EventTag, eventName));

    /// <summary>Records a saga state transition.</summary>
    /// <param name="machineName">The bounded state machine name.</param>
    /// <param name="eventName">The bounded event name triggering the transition.</param>
    /// <param name="fromState">The previous state name.</param>
    /// <param name="toState">The new state name.</param>
    public static void RecordTransition(string machineName, string eventName, string fromState, string toState)
    {
        var tags = new TagList
        {
            { ServiceBrokerSagaDiagnostics.MachineTag, machineName },
            { ServiceBrokerSagaDiagnostics.EventTag, eventName },
            { ServiceBrokerSagaDiagnostics.FromStateTag, fromState },
            { ServiceBrokerSagaDiagnostics.ToStateTag, toState },
        };
        SagaTransitionsCounter.Add(1, tags);
    }

    /// <summary>Records finalization of a saga instance.</summary>
    /// <param name="machineName">The bounded state machine name.</param>
    public static void RecordFinalized(string machineName) =>
        SagasFinalizedCounter.Add(
            1,
            new KeyValuePair<string, object?>(ServiceBrokerSagaDiagnostics.MachineTag, machineName));

    /// <summary>Records a repository concurrency conflict.</summary>
    /// <param name="machineName">The bounded state machine name.</param>
    public static void RecordConcurrencyConflict(string machineName) =>
        ConcurrencyConflictsCounter.Add(
            1,
            new KeyValuePair<string, object?>(ServiceBrokerSagaDiagnostics.MachineTag, machineName));

    /// <summary>Records a discarded stale scheduled message.</summary>
    /// <param name="machineName">The bounded state machine name.</param>
    /// <param name="eventName">The bounded schedule event name.</param>
    public static void RecordStaleScheduleIgnored(string machineName, string eventName) =>
        StaleSchedulesIgnoredCounter.Add(
            1,
            new KeyValuePair<string, object?>(ServiceBrokerSagaDiagnostics.MachineTag, machineName),
            new KeyValuePair<string, object?>(ServiceBrokerSagaDiagnostics.EventTag, eventName));

    /// <summary>Records an event arriving in a state with no handler.</summary>
    /// <param name="machineName">The bounded state machine name.</param>
    /// <param name="stateName">The current state name.</param>
    /// <param name="eventName">The bounded event name.</param>
    public static void RecordUnhandledEvent(string machineName, string stateName, string eventName)
    {
        var tags = new TagList
        {
            { ServiceBrokerSagaDiagnostics.MachineTag, machineName },
            { ServiceBrokerSagaDiagnostics.FromStateTag, stateName },
            { ServiceBrokerSagaDiagnostics.EventTag, eventName },
        };
        UnhandledEventsCounter.Add(1, tags);
    }

    /// <summary>Records the duration and outcome of a saga event dispatch.</summary>
    /// <param name="machineName">The bounded state machine name.</param>
    /// <param name="eventName">The bounded event name.</param>
    /// <param name="outcome">The bounded outcome classification.</param>
    /// <param name="durationMs">The elapsed processing duration in milliseconds.</param>
    public static void RecordDuration(string machineName, string eventName, string outcome, double durationMs)
    {
        var tags = new TagList
        {
            { ServiceBrokerSagaDiagnostics.MachineTag, machineName },
            { ServiceBrokerSagaDiagnostics.EventTag, eventName },
            { ServiceBrokerSagaDiagnostics.OutcomeTag, outcome },
        };
        SagaDurationMsHistogram.Record(durationMs, tags);
    }
}
