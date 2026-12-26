using ServiceBroker.Aspire.Contracts;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Aspire.OrderWorker;

/// <summary>
/// Consumes <see cref="OrderSubmitted"/> events delivered over gRPC from <c>ServiceBroker.Net.Service</c>.
/// </summary>
public sealed partial class OrderSubmittedConsumer(ILogger<OrderSubmittedConsumer> logger)
    : IConsumer<OrderSubmitted>
{
    private readonly ILogger<OrderSubmittedConsumer> _logger = logger;

    /// <inheritdoc />
    public Task ConsumeAsync(
        ConsumeContext<OrderSubmitted> context,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(context);
        cancellationToken.ThrowIfCancellationRequested();

        LogOrderSubmitted(
            _logger,
            context.Message.OrderId,
            context.Message.TotalAmount,
            context.Message.SubmittedAtUtc,
            context.MessageId);

        return Task.CompletedTask;
    }

    [LoggerMessage(
        Level = LogLevel.Information,
        Message = "Processed OrderSubmitted {OrderId} for amount {TotalAmount} (submitted {SubmittedAtUtc}, messageId {MessageId})")]
    private static partial void LogOrderSubmitted(
        ILogger logger,
        string orderId,
        decimal totalAmount,
        DateTimeOffset submittedAtUtc,
        Guid messageId);
}
