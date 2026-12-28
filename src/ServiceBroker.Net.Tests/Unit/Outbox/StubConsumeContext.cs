using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Tests.Unit.Outbox;

internal sealed class StubConsumeContext : ConsumeContext
{
    public StubConsumeContext(Guid messageId, string endpointName, IReadOnlyDictionary<string, string>? headers = null)
    {
        MessageId = messageId;
        DestinationService = endpointName;
        Headers = headers ?? new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        BrokerInfo = new ServiceBrokerReceiveInfo(
            DeliveryId: messageId.ToString("D"),
            ConversationGroupId: Guid.CreateVersion7(),
            ConversationHandle: Guid.CreateVersion7(),
            MessageSequenceNumber: 1,
            ServiceName: endpointName,
            ContractName: "urn:test:contract",
            RetryAttempt: 0,
            RedeliveryAttempt: 0,
            LeaseExpiresAt: DateTimeOffset.UtcNow.AddMinutes(5));
    }

    public Guid MessageId { get; }

    public string MessageType { get; } = "urn:message:test:event";

    public IReadOnlyList<string> MessageTypes { get; } = ["urn:message:test:event"];

    public int SchemaVersion { get; } = 1;

    public Guid? CorrelationId { get; }

    public Guid? CausationId { get; }

    public Guid? ConversationId { get; }

    public DateTimeOffset SentAt { get; } = DateTimeOffset.UtcNow;

    public DateTimeOffset? ExpiresAt { get; }

    public string SourceService { get; } = "test-producer";

    public string DestinationService { get; }

    public string? ResponseService { get; }

    public IReadOnlyDictionary<string, string> Headers { get; }

    public CancellationToken CancellationToken { get; }

    public ServiceBrokerReceiveInfo BrokerInfo { get; }

    public Task PublishAsync<TMessage>(TMessage message, CancellationToken cancellationToken = default)
        where TMessage : class =>
        Task.CompletedTask;

    public Task PublishAsync<TMessage>(TMessage message, Action<PublishContext<TMessage>> configure, CancellationToken cancellationToken = default)
        where TMessage : class =>
        Task.CompletedTask;

    public Task PublishBatchAsync<TMessage>(IEnumerable<TMessage> messages, Action<PublishContext<TMessage>>? configureEach = null, CancellationToken cancellationToken = default)
        where TMessage : class =>
        Task.CompletedTask;

    public ValueTask<ISendEndpoint> GetSendEndpointAsync(string endpointName, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException();

    public Task RespondAsync<TResponse>(TResponse response, CancellationToken cancellationToken = default)
        where TResponse : class =>
        Task.CompletedTask;

    public Task RespondAsync<TResponse>(TResponse response, Action<SendContext<TResponse>> configure, CancellationToken cancellationToken = default)
        where TResponse : class =>
        Task.CompletedTask;

    public Task<ScheduledMessageHandle> ScheduleSendAsync<TMessage>(
        string endpointName,
        DateTimeOffset scheduledEnqueueTime,
        TMessage message,
        Action<SendContext<TMessage>>? configure = null,
        CancellationToken cancellationToken = default)
        where TMessage : class =>
        throw new NotSupportedException();

    public Task<ScheduledMessageHandle> ScheduleSendAsync<TMessage>(
        string endpointName,
        TimeSpan delay,
        TMessage message,
        Action<SendContext<TMessage>>? configure = null,
        CancellationToken cancellationToken = default)
        where TMessage : class =>
        throw new NotSupportedException();

    public Task<ScheduledMessageHandle> SchedulePublishAsync<TMessage>(
        DateTimeOffset scheduledEnqueueTime,
        TMessage message,
        Action<PublishContext<TMessage>>? configure = null,
        CancellationToken cancellationToken = default)
        where TMessage : class =>
        throw new NotSupportedException();

    public Task<ScheduledMessageHandle> SchedulePublishAsync<TMessage>(
        TimeSpan delay,
        TMessage message,
        Action<PublishContext<TMessage>>? configure = null,
        CancellationToken cancellationToken = default)
        where TMessage : class =>
        throw new NotSupportedException();

    public Task<bool> CancelScheduledAsync(Guid tokenId, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException();
}
