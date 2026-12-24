using ServiceBroker.Net.Client.Extensibility;

namespace ServiceBroker.Net.Tests.Unit.Outbox;

internal sealed class RecordingRawTransportDispatcher : IRawBrokerTransportDispatcher
{
    public int MaxBatchPayloadBytes { get; set; } = 1024 * 1024;

    public List<IReadOnlyList<PreparedOutgoingEnvelope>> SendBatches { get; } = [];

    public List<IReadOnlyList<PreparedOutgoingEnvelope>> PublishBatches { get; } = [];

    public List<PreparedOutgoingEnvelope> ScheduledMessages { get; } = [];

    public Func<IReadOnlyList<PreparedOutgoingEnvelope>, CancellationToken, Task>? OnSendBatchAsync { get; set; }

    public Func<IReadOnlyList<PreparedOutgoingEnvelope>, CancellationToken, Task>? OnPublishBatchAsync { get; set; }

    public Func<PreparedOutgoingEnvelope, CancellationToken, Task>? OnScheduleAsync { get; set; }

    public async Task SendRawBatchAsync(
        IReadOnlyList<PreparedOutgoingEnvelope> messages,
        CancellationToken cancellationToken = default)
    {
        if (OnSendBatchAsync is not null)
        {
            await OnSendBatchAsync(messages, cancellationToken);
        }

        SendBatches.Add([.. messages]);
    }

    public async Task PublishRawBatchAsync(
        IReadOnlyList<PreparedOutgoingEnvelope> messages,
        CancellationToken cancellationToken = default)
    {
        if (OnPublishBatchAsync is not null)
        {
            await OnPublishBatchAsync(messages, cancellationToken);
        }

        PublishBatches.Add([.. messages]);
    }

    public async Task ScheduleRawAsync(
        PreparedOutgoingEnvelope message,
        CancellationToken cancellationToken = default)
    {
        if (OnScheduleAsync is not null)
        {
            await OnScheduleAsync(message, cancellationToken);
        }

        ScheduledMessages.Add(message);
    }
}
