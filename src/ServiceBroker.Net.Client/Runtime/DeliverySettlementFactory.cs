using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Pure settlement factory mapping expired, unhandled, deserialization, and consumer failures to
/// <see cref="DeliverySettlementRequest"/> outcomes and metrics classifications.
/// </summary>
internal static class DeliverySettlementFactory
{
    public static DeliverySettlementRequest CreateEnvelopeDeserializationFailure(
        string deliveryId,
        Exception exception)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId);
        ArgumentNullException.ThrowIfNull(exception);

        return DeliverySettlementRequest.DeadLetter(
            deliveryId,
            DeadLetterReason.DeserializationFailed,
            exception.GetType().FullName,
            FormatFaultMessage(exception.Message));
    }

    public static (DeliverySettlementRequest Settlement, string MetricOutcome) CreateExpiredMessage(
        string deliveryId,
        Guid messageId,
        DateTimeOffset expiresAt,
        ExpiredMessagePolicy policy)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId);

        if (policy == ExpiredMessagePolicy.MoveToDeadLetter)
        {
            return (
                DeliverySettlementRequest.DeadLetter(
                    deliveryId,
                    DeadLetterReason.MessageExpired,
                    typeof(TimeoutException).FullName,
                    $"Message '{messageId}' expired at {expiresAt:O} UTC prior to consumption."),
                ServiceBrokerDiagnostics.Outcomes.ExpiredDeadLetter);
        }

        return (
            DeliverySettlementRequest.Discard(deliveryId),
            ServiceBrokerDiagnostics.Outcomes.ExpiredDiscard);
    }

    public static (DeliverySettlementRequest Settlement, string MetricOutcome) CreateUnhandledMessage(
        string deliveryId,
        string endpointName,
        string messageType,
        UnhandledMessagePolicy policy)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId);
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        ArgumentException.ThrowIfNullOrWhiteSpace(messageType);

        if (policy is UnhandledMessagePolicy.LogAndDiscard or UnhandledMessagePolicy.Discard)
        {
            return (
                DeliverySettlementRequest.Discard(deliveryId),
                ServiceBrokerDiagnostics.Outcomes.Discard);
        }

        return (
            DeliverySettlementRequest.DeadLetter(
                deliveryId,
                DeadLetterReason.UnhandledMessageType,
                typeof(InvalidOperationException).FullName,
                $"No consumer registered on endpoint '{endpointName}' for message type '{messageType}'."),
            ServiceBrokerDiagnostics.Outcomes.DeadLetter);
    }

    public static (DeliverySettlementRequest Settlement, string MetricOutcome) CreateTerminalFailure(
        string deliveryId,
        bool expectsResponse,
        Exception exception,
        RetryPolicyDefinition immediatePolicy,
        RetryPolicyDefinition delayedPolicy,
        int retryAttempt,
        int currentRedeliveryAttempt,
        ServiceBrokerClientOptions options,
        IReadOnlyList<OutgoingTransportMessage>? faultPublishes = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(deliveryId);
        ArgumentNullException.ThrowIfNull(exception);
        ArgumentNullException.ThrowIfNull(immediatePolicy);
        ArgumentNullException.ThrowIfNull(delayedPolicy);
        ArgumentNullException.ThrowIfNull(options);

        bool isDeserializationFailure = exception is MessageSerializationException;

        // Request/Response fault fast-path (FR-031) is triggered strictly by delivery.ExpectsResponse.
        if (expectsResponse)
        {
            DeliverySettlementRequest requestFault = DeliverySettlementRequest.RequestFault(
                deliveryId,
                exception.GetType().FullName,
                FormatFaultMessage(exception.Message),
                options.IncludeExceptionDetailsInFaults && exception.StackTrace is not null
                    ? SensitiveDataRedactor.ScrubSecrets(exception.StackTrace)
                    : null,
                retryAttempt);

            return (requestFault, ServiceBrokerDiagnostics.Outcomes.Fault);
        }

        // Tier 2: Native SQL Server BEGIN CONVERSATION TIMER delayed redelivery (FR-037)
        if (!isDeserializationFailure
            && delayedPolicy.ShouldRetry(exception)
            && delayedPolicy.TryGetDelay(currentRedeliveryAttempt, out TimeSpan delayedWait))
        {
            int delaySeconds = Math.Max(
                ServiceBrokerClientDefaults.MinDelayedRedeliverySeconds,
                (int)Math.Ceiling(delayedWait.TotalSeconds));

            DeliverySettlementRequest delayedSettlement = DeliverySettlementRequest.DelayedRedelivery(
                deliveryId,
                delaySeconds,
                exception.GetType().FullName,
                FormatFaultMessage(exception.Message),
                retryAttempt);

            return (delayedSettlement, ServiceBrokerDiagnostics.Outcomes.DelayedRedelivery);
        }

        // Tier 4: Terminal Dead-Letter Queue routing (FR-038)
        DeadLetterReason reason;
        if (isDeserializationFailure)
        {
            reason = DeadLetterReason.DeserializationFailed;
        }
        else
        {
            bool isRetryableByAnyPolicy = immediatePolicy.ShouldRetry(exception) || delayedPolicy.ShouldRetry(exception);
            reason = isRetryableByAnyPolicy && (retryAttempt > 0 || currentRedeliveryAttempt > 0)
                ? DeadLetterReason.RetryExhausted
                : DeadLetterReason.NonRetryableException;
        }

        DeliverySettlementRequest deadLetter = DeliverySettlementRequest.DeadLetter(
            deliveryId,
            reason,
            exception.GetType().FullName,
            FormatFaultMessage(exception.Message),
            options.IncludeStackTraceInDeadLetters && exception.StackTrace is not null
                ? SensitiveDataRedactor.ScrubSecrets(exception.StackTrace)
                : null,
            retryAttempt,
            faultPublishes);

        return (deadLetter, ServiceBrokerDiagnostics.Outcomes.DeadLetter);
    }

    public static string FormatFaultMessage(string message)
    {
        string scrubbed = SensitiveDataRedactor.ScrubSecrets(message);
        return scrubbed.Length <= FaultMetadata.MaxFaultMessageLength
            ? scrubbed
            : scrubbed[..FaultMetadata.MaxFaultMessageLength];
    }
}
