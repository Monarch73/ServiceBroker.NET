namespace ServiceBroker.Net.Testing;

/// <summary>
/// Awaitable probe list of dead-lettered deliveries observed by <see cref="ITestHarness"/>.
/// </summary>
public interface IDeadLetteredMessageList : IMessageProbeList<DeadLetteredMessageRecord>;
