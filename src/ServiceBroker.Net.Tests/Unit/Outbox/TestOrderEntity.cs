namespace ServiceBroker.Net.Tests.Unit.Outbox;

public sealed class TestOrderEntity
{
    public long Id { get; set; }

    public string OrderNumber { get; set; } = string.Empty;

    public decimal TotalAmount { get; set; }
}
