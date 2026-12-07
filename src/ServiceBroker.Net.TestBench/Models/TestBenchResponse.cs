using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.TestBench.Models;

/// <summary>Request/Response test reply returned by a TestBench dynamic responder.</summary>
[MessageType("urn:message:testbench:test-response:v1")]
public sealed record TestBenchResponse(string Key, string Result, string ResponderEndpoint);
