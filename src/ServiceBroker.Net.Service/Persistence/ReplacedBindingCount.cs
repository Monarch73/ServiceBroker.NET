namespace ServiceBroker.Net.Service.Persistence;

/// <summary>
/// Reports filtered bindings removed when an endpoint registered an unfiltered binding for the same message type.
/// </summary>
/// <param name="MessageType">The logical message type URN.</param>
/// <param name="RemovedCount">The number of filtered bindings removed.</param>
public sealed record ReplacedBindingCount(string MessageType, int RemovedCount);
