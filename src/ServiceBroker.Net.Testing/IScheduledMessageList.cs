namespace ServiceBroker.Net.Testing;

/// <summary>
/// Awaitable probe list of scheduled messages observed by <see cref="ITestHarness"/>.
/// </summary>
public interface IScheduledMessageList : IMessageProbeList<ScheduledMessageRecord>;
