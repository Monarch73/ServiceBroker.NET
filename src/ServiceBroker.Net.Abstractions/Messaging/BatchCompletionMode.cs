namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Indicates why a <see cref="Batch{TMessage}"/> was flushed for consumer execution.
/// </summary>
public enum BatchCompletionMode
{
    /// <summary>The batch reached <see cref="BatchOptions.MessageLimit"/>.</summary>
    MessageLimit = 0,

    /// <summary>The batch collection window <see cref="BatchOptions.TimeLimit"/> elapsed.</summary>
    TimeLimit = 1,

    /// <summary>The host or broker stream initiated graceful shutdown or draining.</summary>
    Shutdown = 2,
}
