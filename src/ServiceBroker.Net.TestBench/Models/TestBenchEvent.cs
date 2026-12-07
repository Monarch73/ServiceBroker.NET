using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.TestBench.Models;

/// <summary>Pub/Sub test event published by <c>ServiceBroker.Net.TestBench</c>.</summary>
[MessageType("urn:message:testbench:test-event:v1")]
public sealed record TestBenchEvent(string Key, string Payload, int Sequence = 0);
