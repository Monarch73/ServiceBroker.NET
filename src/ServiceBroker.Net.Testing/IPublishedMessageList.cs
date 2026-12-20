namespace ServiceBroker.Net.Testing;

/// <summary>
/// Awaitable probe list of published multicast events observed by <see cref="ITestHarness"/>.
/// </summary>
public interface IPublishedMessageList : IMessageProbeList<PublishedMessageRecord>;
