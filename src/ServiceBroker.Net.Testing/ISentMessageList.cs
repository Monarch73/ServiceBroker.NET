namespace ServiceBroker.Net.Testing;

/// <summary>
/// Awaitable probe list of point-to-point sent messages and requests observed by <see cref="ITestHarness"/>.
/// </summary>
public interface ISentMessageList : IMessageProbeList<SentMessageRecord>;
