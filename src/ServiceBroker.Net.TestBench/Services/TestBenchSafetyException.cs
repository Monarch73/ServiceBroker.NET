using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.TestBench.Services;

/// <summary>
/// Exception thrown when a destructive TestBench operation is rejected by <c>NFR-022</c> database safety guards.
/// </summary>
public sealed class TestBenchSafetyException(string message) : ServiceBrokerException(message);
