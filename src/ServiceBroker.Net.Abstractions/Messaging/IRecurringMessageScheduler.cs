namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Manages durable, zero-polling recurring CRON schedules backed by native SQL Server Service Broker
/// <c>BEGIN CONVERSATION TIMER</c> dialogs.
/// </summary>
public interface IRecurringMessageScheduler
{
    /// <summary>
    /// Creates or idempotently updates a recurring point-to-point send schedule identified by <paramref name="scheduleKey"/>.
    /// </summary>
    /// <typeparam name="TMessage">The command message contract type.</typeparam>
    /// <param name="scheduleKey">Unique, URL-safe logical identifier of the recurring schedule.</param>
    /// <param name="endpointName">The target receive endpoint name.</param>
    /// <param name="cronExpression">A 5-field, 6-field (leading seconds), or standard <c>@</c> macro CRON expression.</param>
    /// <param name="message">The command message payload template cloned on each firing.</param>
    /// <param name="configure">Optional callback to customize timezone, misfire policy, TTL, partition key, or headers.</param>
    /// <param name="cancellationToken">Token used to cancel the upsert operation.</param>
    /// <returns>A <see cref="RecurringScheduleHandle"/> describing the resulting schedule state.</returns>
    Task<RecurringScheduleHandle> UpsertRecurringSendAsync<TMessage>(
        string scheduleKey,
        string endpointName,
        string cronExpression,
        TMessage message,
        Action<RecurringScheduleOptions>? configure = null,
        CancellationToken cancellationToken = default)
        where TMessage : class;

    /// <summary>
    /// Creates or idempotently updates a recurring multicast publish schedule identified by <paramref name="scheduleKey"/>.
    /// </summary>
    /// <typeparam name="TMessage">The event message contract type.</typeparam>
    /// <param name="scheduleKey">Unique, URL-safe logical identifier of the recurring schedule.</param>
    /// <param name="cronExpression">A 5-field, 6-field (leading seconds), or standard <c>@</c> macro CRON expression.</param>
    /// <param name="message">The event message payload template cloned on each firing.</param>
    /// <param name="configure">Optional callback to customize timezone, misfire policy, TTL, partition key, or headers.</param>
    /// <param name="cancellationToken">Token used to cancel the upsert operation.</param>
    /// <returns>A <see cref="RecurringScheduleHandle"/> describing the resulting schedule state.</returns>
    Task<RecurringScheduleHandle> UpsertRecurringPublishAsync<TMessage>(
        string scheduleKey,
        string cronExpression,
        TMessage message,
        Action<RecurringScheduleOptions>? configure = null,
        CancellationToken cancellationToken = default)
        where TMessage : class;

    /// <summary>
    /// Pauses the recurring schedule identified by <paramref name="scheduleKey"/> so future firings stop until resumed.
    /// </summary>
    /// <param name="scheduleKey">Unique logical identifier of the recurring schedule.</param>
    /// <param name="cancellationToken">Token used to cancel the pause operation.</param>
    /// <returns><see langword="true"/> if the schedule existed and was paused; otherwise <see langword="false"/>.</returns>
    Task<bool> PauseRecurringAsync(string scheduleKey, CancellationToken cancellationToken = default);

    /// <summary>
    /// Resumes the paused recurring schedule identified by <paramref name="scheduleKey"/> and arms a fresh timer.
    /// </summary>
    /// <param name="scheduleKey">Unique logical identifier of the recurring schedule.</param>
    /// <param name="cancellationToken">Token used to cancel the resume operation.</param>
    /// <returns><see langword="true"/> if the schedule existed and was resumed; otherwise <see langword="false"/>.</returns>
    Task<bool> ResumeRecurringAsync(string scheduleKey, CancellationToken cancellationToken = default);

    /// <summary>
    /// Immediately dispatches one instance of the recurring schedule identified by <paramref name="scheduleKey"/>
    /// without altering its paused state or next scheduled fire time.
    /// </summary>
    /// <param name="scheduleKey">Unique logical identifier of the recurring schedule.</param>
    /// <param name="cancellationToken">Token used to cancel the trigger operation.</param>
    /// <returns>The dispatched message identifier, or <see langword="null"/> if no schedule with <paramref name="scheduleKey"/> exists.</returns>
    Task<Guid?> TriggerRecurringNowAsync(string scheduleKey, CancellationToken cancellationToken = default);

    /// <summary>
    /// Deletes the recurring schedule identified by <paramref name="scheduleKey"/> and stops any active timer dialog.
    /// </summary>
    /// <param name="scheduleKey">Unique logical identifier of the recurring schedule.</param>
    /// <param name="cancellationToken">Token used to cancel the delete operation.</param>
    /// <returns><see langword="true"/> if the schedule existed and was deleted; otherwise <see langword="false"/>.</returns>
    Task<bool> DeleteRecurringAsync(string scheduleKey, CancellationToken cancellationToken = default);
}
