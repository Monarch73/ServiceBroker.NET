namespace ServiceBroker.Net.TestBench.Models;

/// <summary>Native SQL Server queue inside-view row.</summary>
public sealed record SqlQueueDmvDto(string SchemaName, string QueueName, bool IsReceiveEnabled, long RowCount);
