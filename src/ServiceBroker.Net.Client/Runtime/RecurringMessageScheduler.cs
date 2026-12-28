using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Singleton client implementation of <see cref="IRecurringMessageScheduler"/> that validates recurring CRON schedule
/// definitions, builds clean template envelopes without ambient trace headers, and submits them over <see cref="IBrokerGrpcTransport"/>.
/// </summary>
internal sealed class RecurringMessageScheduler : IRecurringMessageScheduler
{
    private readonly IBrokerGrpcTransport _transport;
    private readonly ClientConfigurationSnapshot _config;
    private readonly MessageTypeRegistry _registry;
    private readonly IMessageSerializer _serializer;
    private readonly TimeProvider _timeProvider;

    public RecurringMessageScheduler(
        IBrokerGrpcTransport transport,
        ClientConfigurationSnapshot config,
        MessageTypeRegistry registry,
        IMessageSerializer serializer,
        TimeProvider? timeProvider = null)
    {
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(config);
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(serializer);

        _transport = transport;
        _config = config;
        _registry = registry;
        _serializer = serializer;
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    public Task<RecurringScheduleHandle> UpsertRecurringSendAsync<TMessage>(
        string scheduleKey,
        string endpointName,
        string cronExpression,
        TMessage message,
        Action<RecurringScheduleOptions>? configure = null,
        CancellationToken cancellationToken = default)
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(message);

        var options = new RecurringScheduleOptions();
        configure?.Invoke(options);

        return UpsertCoreAsync(
            scheduleKey,
            isPublish: false,
            endpointName,
            cronExpression,
            message,
            message.GetType(),
            options,
            cancellationToken);
    }

    public Task<RecurringScheduleHandle> UpsertRecurringPublishAsync<TMessage>(
        string scheduleKey,
        string cronExpression,
        TMessage message,
        Action<RecurringScheduleOptions>? configure = null,
        CancellationToken cancellationToken = default)
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(message);

        var options = new RecurringScheduleOptions();
        configure?.Invoke(options);

        return UpsertCoreAsync(
            scheduleKey,
            isPublish: true,
            endpointName: null,
            cronExpression,
            message,
            message.GetType(),
            options,
            cancellationToken);
    }

    public async Task<bool> PauseRecurringAsync(string scheduleKey, CancellationToken cancellationToken = default)
    {
        string validKey = RecurringScheduleKeyValidator.Validate(scheduleKey);
        RecurringScheduleTransportActionResult result = await _transport
            .PauseRecurringScheduleAsync(validKey, cancellationToken)
            .ConfigureAwait(false);

        if (result.Changed)
        {
            ServiceBrokerMetrics.RecordRecurringSchedulePaused(ServiceBrokerDiagnostics.Components.Client);
        }

        return result.Found;
    }

    public async Task<bool> ResumeRecurringAsync(string scheduleKey, CancellationToken cancellationToken = default)
    {
        string validKey = RecurringScheduleKeyValidator.Validate(scheduleKey);
        RecurringScheduleTransportActionResult result = await _transport
            .ResumeRecurringScheduleAsync(validKey, cancellationToken)
            .ConfigureAwait(false);

        if (result.Changed)
        {
            ServiceBrokerMetrics.RecordRecurringScheduleResumed(ServiceBrokerDiagnostics.Components.Client);
        }

        return result.Found;
    }

    public async Task<Guid?> TriggerRecurringNowAsync(string scheduleKey, CancellationToken cancellationToken = default)
    {
        string validKey = RecurringScheduleKeyValidator.Validate(scheduleKey);
        RecurringScheduleTransportTriggerResult result = await _transport
            .TriggerRecurringScheduleAsync(validKey, cancellationToken)
            .ConfigureAwait(false);

        return result.Found ? result.MessageId : null;
    }

    public async Task<bool> DeleteRecurringAsync(string scheduleKey, CancellationToken cancellationToken = default)
    {
        string validKey = RecurringScheduleKeyValidator.Validate(scheduleKey);
        bool deleted = await _transport
            .DeleteRecurringScheduleAsync(validKey, cancellationToken)
            .ConfigureAwait(false);

        if (deleted)
        {
            ServiceBrokerMetrics.RecordRecurringScheduleDeleted(ServiceBrokerDiagnostics.Components.Client);
        }

        return deleted;
    }

    internal Task<RecurringScheduleHandle> UpsertStartupDefinitionAsync(
        StartupRecurringScheduleDefinition definition,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(definition);

        var options = new RecurringScheduleOptions
        {
            TimeZoneId = definition.TimeZoneId,
            MisfirePolicy = definition.MisfirePolicy,
            PartitionKey = definition.PartitionKey,
            RoutingKey = definition.RoutingKey,
            TimeToLive = definition.TimeToLive,
        };

        foreach (KeyValuePair<string, string> entry in definition.Headers)
        {
            options.Headers[entry.Key] = entry.Value;
        }

        return UpsertCoreAsync(
            definition.ScheduleKey,
            definition.IsPublish,
            definition.EndpointName,
            definition.CronExpression,
            definition.Message,
            definition.MessageClrType,
            options,
            cancellationToken);
    }

    private async Task<RecurringScheduleHandle> UpsertCoreAsync(
        string scheduleKey,
        bool isPublish,
        string? endpointName,
        string cronExpression,
        object message,
        Type messageClrType,
        RecurringScheduleOptions options,
        CancellationToken cancellationToken)
    {
        (string validKey, string normalizedCron, string timeZoneId, Dictionary<string, string> headers, string? routingKey) =
            ClientConfigurationValidator.ValidateRecurringSchedule(
                scheduleKey,
                isPublish,
                endpointName,
                cronExpression,
                options);

        RegisteredMessageType reg = _registry.Register(messageClrType);
        headers[ServiceBrokerHeaders.MessageKind] = isPublish
            ? ServiceBrokerHeaders.MessageKinds.Event
            : ServiceBrokerHeaders.MessageKinds.Command;

        string? partitionKey = string.IsNullOrWhiteSpace(options.PartitionKey) ? null : options.PartitionKey;
        if (partitionKey is not null)
        {
            headers[ServiceBrokerHeaders.PartitionKey] = partitionKey;
        }

        if (routingKey is not null)
        {
            headers[ServiceBrokerHeaders.RoutingKey] = routingKey;
        }

        // Intentionally omit ambient traceparent/tracestate so stale request traces never repeat on future ticks.
        DateTimeOffset nowUtc = _timeProvider.GetUtcNow().ToUniversalTime();
        var templateEnvelope = new MessageEnvelope
        {
            EnvelopeVersion = MessageEnvelope.CurrentVersion,
            MessageId = Guid.CreateVersion7(),
            MessageType = reg.PrimaryUrn,
            MessageTypes = reg.MessageTypes,
            SchemaVersion = reg.SchemaVersion,
            SentAt = nowUtc,
            ExpiresAt = null,
            SourceService = _config.Options.ApplicationName,
            DestinationService = null,
            RoutingKey = routingKey,
            ContentType = _serializer.ContentType,
            Headers = headers,
            Payload = _serializer.SerializePayload(message, messageClrType),
        };

        ReadOnlyMemory<byte> envelopeBytes = _serializer.SerializeEnvelope(templateEnvelope);
        if (envelopeBytes.Length > _config.Options.MaxMessageSizeBytes)
        {
            throw new MessageTooLargeException(envelopeBytes.Length, _config.Options.MaxMessageSizeBytes);
        }

        long? timeToLiveMs = options.TimeToLive is { } ttl
            ? Math.Max(1L, (long)Math.Ceiling(ttl.TotalMilliseconds))
            : null;

        var transportMessage = new OutgoingTransportMessage(
            EndpointName: isPublish ? string.Empty : endpointName!,
            PartitionKey: partitionKey,
            MessageTypes: isPublish ? reg.MessageTypes : [],
            EnvelopeJsonUtf8: envelopeBytes,
            RoutingKey: routingKey);

        var transportRequest = new RecurringScheduleTransportRequest(
            ScheduleKey: validKey,
            CronExpression: normalizedCron,
            TimeZoneId: timeZoneId,
            MisfirePolicy: options.MisfirePolicy,
            OperationKind: isPublish ? ScheduledTransportOperationKind.Publish : ScheduledTransportOperationKind.Send,
            Message: transportMessage,
            TimeToLiveMs: timeToLiveMs);

        RecurringScheduleTransportHandle result = await _transport
            .UpsertRecurringScheduleAsync(transportRequest, cancellationToken)
            .ConfigureAwait(false);

        ServiceBrokerMetrics.RecordRecurringScheduleUpserted(ServiceBrokerDiagnostics.Components.Client);
        return new RecurringScheduleHandle(result.ScheduleKey, result.NextFireTimeUtc, result.IsPaused);
    }
}
