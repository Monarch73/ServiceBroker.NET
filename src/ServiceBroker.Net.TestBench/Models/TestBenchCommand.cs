using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.TestBench.Models;

/// <summary>Point-to-point test command seeded by <c>ServiceBroker.Net.TestBench</c>.</summary>
[MessageType("urn:message:testbench:test-command:v1")]
public sealed record TestBenchCommand(string Key, string Payload, int Sequence = 0);
