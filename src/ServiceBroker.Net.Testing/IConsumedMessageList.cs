namespace ServiceBroker.Net.Testing;

/// <summary>
/// Awaitable probe list of successfully consumed deliveries observed by <see cref="ITestHarness"/>.
/// </summary>
public interface IConsumedMessageList : IMessageProbeList<ConsumedMessageRecord>;
