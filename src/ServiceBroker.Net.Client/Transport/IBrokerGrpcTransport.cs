using ServiceBroker.Net.Client.Configuration;

namespace ServiceBroker.Net.Client.Transport;

/// <summary>
/// Internal transport boundary between <c>ServiceBroker.Net.Client</c> and <c>ServiceBroker.Net.Service</c> (<c>SPEC-03</c>).
/// </summary>
internal interface IBrokerGrpcTransport : IAsyncDisposable
{
    Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken);
    Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken);
    Task SendAsync(OutgoingTransportMessage message, CancellationToken cancellationToken);
    Task SendBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken);
    Task<int> PublishAsync(OutgoingTransportMessage message, CancellationToken cancellationToken);
    Task PublishBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken);
    Task<ScheduledTransportResult> ScheduleMessageAsync(ScheduledTransportMessage message, CancellationToken cancellationToken);
    Task<bool> CancelScheduledMessageAsync(Guid tokenId, CancellationToken cancellationToken);
    Task<RecurringScheduleTransportHandle> UpsertRecurringScheduleAsync(
        RecurringScheduleTransportRequest request,
        CancellationToken cancellationToken);
    Task<RecurringScheduleTransportActionResult> PauseRecurringScheduleAsync(
        string scheduleKey,
        CancellationToken cancellationToken);
    Task<RecurringScheduleTransportActionResult> ResumeRecurringScheduleAsync(
        string scheduleKey,
        CancellationToken cancellationToken);
    Task<RecurringScheduleTransportTriggerResult> TriggerRecurringScheduleAsync(
        string scheduleKey,
        CancellationToken cancellationToken);
    Task<bool> DeleteRecurringScheduleAsync(
        string scheduleKey,
        CancellationToken cancellationToken);
    Task<BrokerRequestTransportResponse> RequestAsync(
        string? destinationEndpoint,
        Guid requestMessageId,
        ReadOnlyMemory<byte> requestEnvelopeJsonUtf8,
        TimeSpan timeout,
        CancellationToken cancellationToken);
    Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
        ClientEndpointRegistration endpoint,
        CancellationToken cancellationToken,
        CancellationToken handshakeCancellationToken = default);
}
