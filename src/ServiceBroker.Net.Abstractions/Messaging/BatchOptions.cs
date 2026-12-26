namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Configures client-side batch collection thresholds and concurrency for <c>IConsumer&lt;Batch&lt;TMessage&gt;&gt;</c>.
/// </summary>
public sealed class BatchOptions
{
    /// <summary>Maximum number of messages collected into a single batch invocation. Defaults to <c>100</c>.</summary>
    public int MessageLimit { get; set; } = 100;

    /// <summary>Maximum duration to wait after the first buffered message before flushing a partial batch. Defaults to 1 second.</summary>
    public TimeSpan TimeLimit { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>Maximum number of concurrent <c>IConsumer&lt;Batch&lt;TMessage&gt;&gt;</c> invocations. Defaults to <c>1</c>.</summary>
    public int ConcurrencyLimit { get; set; } = 1;

    /// <summary>Creates a shallow copy of this options instance.</summary>
    /// <returns>A new <see cref="BatchOptions"/> instance with the same configuration values.</returns>
    public BatchOptions Clone() => new()
    {
        MessageLimit = MessageLimit,
        TimeLimit = TimeLimit,
        ConcurrencyLimit = ConcurrencyLimit,
    };
}
