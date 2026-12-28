namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Outcome of dispatching one publish.
/// </summary>
/// <param name="SubscriberCount">Number of unique subscriber endpoints delivered to, excluding the alternate endpoint.</param>
/// <param name="RoutedToAlternate">Whether the message was sent to an alternate endpoint because no subscriber matched.</param>
/// <param name="AlternateEndpoint">Name of the alternate endpoint, or <see langword="null"/> when it was not used.</param>
public readonly record struct PublishDispatchResult(
    int SubscriberCount,
    bool RoutedToAlternate,
    string? AlternateEndpoint = null);
