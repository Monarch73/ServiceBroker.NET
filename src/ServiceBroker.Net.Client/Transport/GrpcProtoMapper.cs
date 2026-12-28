using System.Diagnostics.CodeAnalysis;
using Google.Protobuf;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Protocol.V1;

namespace ServiceBroker.Net.Client.Transport;

/// <summary>
/// Translates between internal client transport DTOs and generated <c>servicebroker.v1</c> Protobuf frames.
/// </summary>
internal static class GrpcProtoMapper
{
    internal static OutgoingMessage ToProtoOutgoing(OutgoingTransportMessage message)
    {
        ArgumentNullException.ThrowIfNull(message);

        var proto = new OutgoingMessage
        {
            EndpointName = message.EndpointName ?? string.Empty,
            PartitionKey = message.PartitionKey ?? string.Empty,
            EnvelopeJsonUtf8 = UnsafeByteOperations.UnsafeWrap(message.EnvelopeJsonUtf8),
            RoutingKey = message.RoutingKey ?? string.Empty,
        };
        proto.MessageTypes.AddRange(message.MessageTypes);
        return proto;
    }

    internal static ScheduledOutgoingMessage ToProtoScheduled(ScheduledTransportMessage scheduled)
    {
        ArgumentNullException.ThrowIfNull(scheduled);

        return new ScheduledOutgoingMessage
        {
            TokenId = scheduled.TokenId.ToString("D"),
            OperationKind = MapScheduledOperationKind(scheduled.OperationKind),
            Message = ToProtoOutgoing(scheduled.Message),
            ScheduledEnqueueUnixMs = scheduled.ScheduledEnqueueTimeUtc.ToUniversalTime().ToUnixTimeMilliseconds(),
        };
    }

    internal static ScheduleMessageRequest ToScheduleMessageRequest(ScheduledTransportMessage scheduled)
    {
        ArgumentNullException.ThrowIfNull(scheduled);

        return new ScheduleMessageRequest
        {
            ScheduledMessage = ToProtoScheduled(scheduled),
        };
    }

    internal static ScheduledTransportResult ToScheduledTransportResult(ScheduleMessageResponse response)
    {
        ArgumentNullException.ThrowIfNull(response);

        return new ScheduledTransportResult(
            Guid.TryParse(response.TokenId, out Guid tokenId) ? tokenId : Guid.Empty,
            Guid.TryParse(response.MessageId, out Guid messageId) ? messageId : Guid.Empty,
            DateTimeOffset.FromUnixTimeMilliseconds(response.ScheduledEnqueueUnixMs));
    }

    internal static UpsertRecurringScheduleRequest ToUpsertRecurringScheduleRequest(
        RecurringScheduleTransportRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);

        return new UpsertRecurringScheduleRequest
        {
            ScheduleKey = request.ScheduleKey,
            CronExpression = request.CronExpression,
            TimeZoneId = request.TimeZoneId,
            MisfirePolicy = MapRecurringMisfirePolicy(request.MisfirePolicy),
            OperationKind = MapScheduledOperationKind(request.OperationKind),
            Message = ToProtoOutgoing(request.Message),
            TimeToLiveMs = request.TimeToLiveMs ?? 0,
        };
    }

    internal static RecurringScheduleTransportHandle ToRecurringScheduleTransportHandle(
        UpsertRecurringScheduleResponse response)
    {
        ArgumentNullException.ThrowIfNull(response);

        DateTimeOffset? nextFireUtc = response.HasNextFireTime
            ? DateTimeOffset.FromUnixTimeMilliseconds(response.NextFireUnixMs)
            : null;
        return new RecurringScheduleTransportHandle(response.ScheduleKey, nextFireUtc, response.IsPaused);
    }

    internal static RecurringScheduleTransportActionResult ToRecurringScheduleTransportActionResult(
        RecurringScheduleActionResponse response)
    {
        ArgumentNullException.ThrowIfNull(response);

        DateTimeOffset? nextFireUtc = response.HasNextFireTime
            ? DateTimeOffset.FromUnixTimeMilliseconds(response.NextFireUnixMs)
            : null;
        return new RecurringScheduleTransportActionResult(response.Found, response.IsPaused, nextFireUtc, response.Changed);
    }

    internal static RecurringScheduleTransportTriggerResult ToRecurringScheduleTransportTriggerResult(
        TriggerRecurringScheduleResponse response)
    {
        ArgumentNullException.ThrowIfNull(response);

        Guid? messageId = Guid.TryParse(response.MessageId, out Guid parsed) && parsed != Guid.Empty
            ? parsed
            : null;
        DateTimeOffset? triggeredAtUtc = response.Found && response.TriggeredAtUnixMs > 0
            ? DateTimeOffset.FromUnixTimeMilliseconds(response.TriggeredAtUnixMs)
            : null;
        return new RecurringScheduleTransportTriggerResult(response.Found, messageId, triggeredAtUtc);
    }

    internal static RegisterEndpointRequest ToRegisterEndpointRequest(
        ServiceBrokerClientOptions options,
        ClientEndpointRegistration endpoint,
        int receiveWaitTimeoutMs)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(endpoint);

        var request = new RegisterEndpointRequest
        {
            ClientInstanceId = options.ClientInstanceId,
            ApplicationName = options.ApplicationName,
            EndpointName = endpoint.EndpointName,
            ConcurrencyLimit = endpoint.ConcurrencyLimit,
            ReceiveBatchSize = endpoint.ReceiveBatchSize,
            ReceiveWaitTimeoutMs = receiveWaitTimeoutMs,
            EnableNativePoisonHandling = endpoint.EnableNativePoisonMessageHandling,
            PoisonRollbackThreshold = endpoint.PoisonRollbackThreshold,
            IsTemporary = endpoint.IsTemporary,
            OrphanTtlSeconds = endpoint.IsTemporary && endpoint.OrphanTtl is { } ttl
                ? (int)Math.Clamp(Math.Ceiling(ttl.TotalSeconds), 1, int.MaxValue)
                : 0,
            EnableDeadLetterQueue = endpoint.EnableDeadLetterQueue,
        };
        request.SubscribedMessageTypes.AddRange(
            endpoint.ConsumerBindings.Select(static b => b.MessageTypeUrn).Distinct(StringComparer.Ordinal));

        if (endpoint.SubscriptionBindings.Count > 0)
        {
            // Wave 2 contract: when subscription_bindings is non-empty, the server ignores subscribed_message_types,
            // so emit ALL bindings (both filtered and unfiltered).
            foreach (SubscriptionBinding binding in endpoint.SubscriptionBindings)
            {
                var protoBinding = new SubscriptionBindingProto
                {
                    MessageType = binding.MessageTypeUrn,
                    RoutingKeyPattern = binding.RoutingKeyPattern ?? string.Empty,
                    HeaderMatchMode = binding.HeaderMatchMode switch
                    {
                        HeaderMatchMode.Any => HeaderMatchModeProto.Any,
                        _ => HeaderMatchModeProto.All,
                    },
                };

                if (binding.HeaderFilters is not null)
                {
                    foreach (KeyValuePair<string, string> filter in binding.HeaderFilters)
                    {
                        protoBinding.HeaderFilters[filter.Key] = filter.Value;
                    }
                }

                request.SubscriptionBindings.Add(protoBinding);
            }
        }

        return request;
    }

    internal static UnregisterEndpointRequest ToUnregisterEndpointRequest(string clientInstanceId, string endpointName) =>
        new()
        {
            ClientInstanceId = clientInstanceId ?? string.Empty,
            EndpointName = endpointName ?? string.Empty,
        };

    internal static ConsumeClientFrame ToConsumeStreamInitFrame(
        ServiceBrokerClientOptions options,
        ClientEndpointRegistration endpoint)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(endpoint);

        return new ConsumeClientFrame
        {
            Init = new ConsumeStreamInit
            {
                ClientInstanceId = options.ClientInstanceId,
                ApplicationName = options.ApplicationName,
                EndpointName = endpoint.EndpointName,
                InitialCredits = endpoint.EffectiveInitialCredits,
                ReceiveBatchSize = endpoint.EffectiveReceiveBatchSize,
                IsTemporary = endpoint.IsTemporary,
                AllowPipelinedBatchDelivery = endpoint.AllowPipelinedBatchDelivery,
            },
        };
    }

    internal static BrokerRequestMessage ToBrokerRequestMessage(
        string? destinationEndpoint,
        ReadOnlyMemory<byte> requestEnvelopeJsonUtf8,
        int timeoutMs) =>
        new()
        {
            DestinationEndpoint = destinationEndpoint ?? string.Empty,
            EnvelopeJsonUtf8 = UnsafeByteOperations.UnsafeWrap(requestEnvelopeJsonUtf8),
            TimeoutMs = timeoutMs,
        };

    internal static BrokerRequestTransportResponse ToTransportResponse(BrokerResponseMessage response)
    {
        ArgumentNullException.ThrowIfNull(response);

        return new BrokerRequestTransportResponse(response.IsFault, response.EnvelopeJsonUtf8.Memory);
    }

    internal static ConsumeClientFrame ToSettlementFrame(DeliverySettlementRequest settlement, string clientHostName)
    {
        ArgumentNullException.ThrowIfNull(settlement);

        if (settlement.IsAck)
        {
            var ack = new DeliveryAck { DeliveryId = settlement.DeliveryId };
            if (settlement.DownstreamSends is not null)
            {
                foreach (OutgoingTransportMessage send in settlement.DownstreamSends)
                {
                    ack.DownstreamSends.Add(ToProtoOutgoing(send));
                }
            }

            if (settlement.DownstreamPublishes is not null)
            {
                foreach (OutgoingTransportMessage pub in settlement.DownstreamPublishes)
                {
                    ack.DownstreamPublishes.Add(ToProtoOutgoing(pub));
                }
            }

            if (settlement.DownstreamSchedules is not null)
            {
                foreach (ScheduledTransportMessage scheduled in settlement.DownstreamSchedules)
                {
                    ack.DownstreamSchedules.Add(ToProtoScheduled(scheduled));
                }
            }

            if (settlement.ResponseEnvelopeBytes is { IsEmpty: false } responseBytes)
            {
                ack.ResponseEnvelopeJsonUtf8 = UnsafeByteOperations.UnsafeWrap(responseBytes);
            }

            return new ConsumeClientFrame { Ack = ack };
        }

        var nack = new DeliveryNack
        {
            DeliveryId = settlement.DeliveryId,
            Action = MapNackAction(settlement.NackAction),
            DeadLetterReason = (int)(settlement.DeadLetterReason ?? 0),
            ExceptionType = settlement.ExceptionType ?? string.Empty,
            FaultMessage = settlement.FaultMessage ?? string.Empty,
            StackTrace = settlement.StackTrace ?? string.Empty,
            RetryAttempts = settlement.RetryAttempts,
            ClientHostName = clientHostName ?? string.Empty,
            FaultErrorCode = settlement.FaultErrorCode ?? string.Empty,
            DelaySeconds = settlement.DelaySeconds,
        };

        if (settlement.FaultPublishes is not null)
        {
            foreach (OutgoingTransportMessage faultPublish in settlement.FaultPublishes)
            {
                nack.FaultPublishes.Add(ToProtoOutgoing(faultPublish));
            }
        }

        return new ConsumeClientFrame { Nack = nack };
    }

    internal static ConsumeClientFrame ToGrantCreditsFrame(int additionalCredits) =>
        new()
        {
            Credits = new GrantCredits { AdditionalCredits = additionalCredits },
        };

    internal static ConsumeClientFrame ToHeartbeatFrame(string deliveryId) =>
        new()
        {
            Heartbeat = new DeliveryHeartbeat { DeliveryId = deliveryId },
        };

    internal static ConsumeClientFrame ToDrainFrame() =>
        new()
        {
            Drain = new DrainRequest(),
        };

    internal static bool TryToConsumeServerEvent(
        ConsumeServerFrame frame,
        [NotNullWhen(true)] out ConsumeServerEvent? serverEvent)
    {
        ArgumentNullException.ThrowIfNull(frame);

        switch (frame.FrameCase)
        {
            case ConsumeServerFrame.FrameOneofCase.Delivery when frame.Delivery is not null:
                {
                    DeliveredMessage delivery = frame.Delivery;
                    var info = new ServiceBrokerReceiveInfo(
                        DeliveryId: delivery.DeliveryId,
                        ConversationGroupId: Guid.TryParse(delivery.ConversationGroupId, out Guid cg) ? cg : Guid.Empty,
                        ConversationHandle: Guid.TryParse(delivery.ConversationHandle, out Guid ch) ? ch : Guid.Empty,
                        MessageSequenceNumber: delivery.MessageSequenceNumber,
                        ServiceName: delivery.ServiceName,
                        ContractName: delivery.ContractName,
                        RetryAttempt: 0,
                        RedeliveryAttempt: delivery.RedeliveryAttempt,
                        LeaseExpiresAt: DateTimeOffset.FromUnixTimeMilliseconds(delivery.LeaseExpiresUnixMs));

                    serverEvent = new ConsumeServerEvent(
                        ConsumeServerEventKind.Delivery,
                        Delivery: new ReceivedClientDelivery(
                            delivery.DeliveryId,
                            delivery.EnvelopeJsonUtf8.Memory,
                            info,
                            delivery.ExpectsResponse));
                    return true;
                }

            case ConsumeServerFrame.FrameOneofCase.Draining when frame.Draining is not null:
                serverEvent = new ConsumeServerEvent(
                    ConsumeServerEventKind.ServerDraining,
                    DrainingReason: frame.Draining.Reason);
                return true;

            case ConsumeServerFrame.FrameOneofCase.LeaseExtended when frame.LeaseExtended is not null:
                serverEvent = new ConsumeServerEvent(
                    ConsumeServerEventKind.LeaseExtended,
                    DeliveryId: frame.LeaseExtended.DeliveryId,
                    NewLeaseExpiresAt: DateTimeOffset.FromUnixTimeMilliseconds(frame.LeaseExtended.NewLeaseExpiresUnixMs));
                return true;

            default:
                serverEvent = null;
                return false;
        }
    }

    private static ScheduledOperationKind MapScheduledOperationKind(ScheduledTransportOperationKind kind) =>
        kind switch
        {
            ScheduledTransportOperationKind.Send => ScheduledOperationKind.Send,
            ScheduledTransportOperationKind.Publish => ScheduledOperationKind.Publish,
            _ => ScheduledOperationKind.Unspecified,
        };

    private static RecurringMisfirePolicyProto MapRecurringMisfirePolicy(RecurringMisfirePolicy policy) =>
        policy switch
        {
            RecurringMisfirePolicy.SkipMissed => RecurringMisfirePolicyProto.SkipMissed,
            RecurringMisfirePolicy.FireOnceIfMissed => RecurringMisfirePolicyProto.FireOnceIfMissed,
            _ => RecurringMisfirePolicyProto.Unspecified,
        };

    private static NackAction MapNackAction(ClientNackAction action) =>
        action switch
        {
            ClientNackAction.DelayedRedelivery => NackAction.DelayedRedelivery,
            ClientNackAction.DeadLetter => NackAction.DeadLetter,
            ClientNackAction.RequestFault => NackAction.RequestFault,
            ClientNackAction.Discard => NackAction.Discard,
            _ => NackAction.Unspecified,
        };
}
