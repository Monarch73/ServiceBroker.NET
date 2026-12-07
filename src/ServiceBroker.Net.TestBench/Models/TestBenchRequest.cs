using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.TestBench.Models;

/// <summary>Request/Response test request sent by <c>ServiceBroker.Net.TestBench</c>.</summary>
[MessageType("urn:message:testbench:test-request:v1")]
public sealed record TestBenchRequest(string Key, string Payload);
