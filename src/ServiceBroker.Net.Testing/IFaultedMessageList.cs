namespace ServiceBroker.Net.Testing;

/// <summary>
/// Awaitable probe list of faulted consumer attempts observed by <see cref="ITestHarness"/>.
/// </summary>
public interface IFaultedMessageList : IMessageProbeList<FaultedMessageRecord>;
