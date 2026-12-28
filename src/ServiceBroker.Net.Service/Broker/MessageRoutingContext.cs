namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Lightweight routing metadata evaluated against filtered subscription bindings.
/// </summary>
/// <param name="RoutingKey">The effective routing key of the message, or <see langword="null"/> when absent.</param>
/// <param name="Headers">The message headers, or <see langword="null"/> when absent.</param>
public readonly record struct MessageRoutingContext(
    string? RoutingKey,
    IReadOnlyDictionary<string, string>? Headers);
