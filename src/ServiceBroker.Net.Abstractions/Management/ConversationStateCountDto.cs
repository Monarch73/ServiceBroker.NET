namespace ServiceBroker.Net.Management;

/// <summary>
/// Row count grouped by <c>sys.conversation_endpoints.state</c> (<c>SO</c>, <c>CO</c>, <c>DI</c>, <c>DO</c>, <c>CD</c>, <c>ER</c>).
/// </summary>
public sealed record ConversationStateCountDto(string State, string StateDescription, long Count);
