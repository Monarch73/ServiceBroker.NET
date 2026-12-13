using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Pure settlement factory mapping delivery deserialization and consumer failures to
/// <see cref="DeliverySettlementRequest"/> outcomes and metrics classifications.
/// </summary>
internal static class DeliveryFailureSettlementFactory
{
    public static DeliverySettlementRequest CreateEnvelopeDeserializationFailure(
        string deliveryId,
        Exception exception)
    {
        ArgumentNullException.ThrowIfNull(deliveryId);
        ArgumentNullException.ThrowIfNull(exception);

        return new DeliverySettlementRequest(
            deliveryId,
            IsAck: false,
            NackAction: ClientNackAction.DeadLetter,
            DeadLetterReason: DeadLetterReason.DeserializationFailed,
            ExceptionType: exception.GetType().FullName,
            FaultMessage: FormatFaultMessage(exception.Message));
    }

    public static (DeliverySettlementRequest Settlement, string MetricOutcome) CreateTerminalFailure(
        string deliveryId,
        bool expectsResponse,
        Exception exception,
        RetryPolicyDefinition immediatePolicy,
        RetryPolicyDefinition delayedPolicy,
        int retryAttempt,
        int currentRedeliveryAttempt,
        ServiceBrokerClientOptions options)
    {
        ArgumentNullException.ThrowIfNull(deliveryId);
        ArgumentNullException.ThrowIfNull(exception);
        ArgumentNullException.ThrowIfNull(immediatePolicy);
        ArgumentNullException.ThrowIfNull(delayedPolicy);
        ArgumentNullException.ThrowIfNull(options);

        bool isDeserializationFailure = exception is MessageSerializationException;

        // Request/Response fault fast-path (FR-031) is triggered strictly by delivery.ExpectsResponse.
        if (expectsResponse)
        {
            var requestFault = new DeliverySettlementRequest(
                deliveryId,
                IsAck: false,
                NackAction: ClientNackAction.RequestFault,
                ExceptionType: exception.GetType().FullName,
                FaultMessage: FormatFaultMessage(exception.Message),
                StackTrace: options.IncludeExceptionDetailsInFaults && exception.StackTrace is not null
                    ? SensitiveDataRedactor.ScrubSecrets(exception.StackTrace)
                    : null,
                RetryAttempts: retryAttempt);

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

            var delayedSettlement = new DeliverySettlementRequest(
                deliveryId,
                IsAck: false,
                NackAction: ClientNackAction.DelayedRedelivery,
                ExceptionType: exception.GetType().FullName,
                FaultMessage: FormatFaultMessage(exception.Message),
                RetryAttempts: retryAttempt,
                DelaySeconds: delaySeconds);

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

        var deadLetter = new DeliverySettlementRequest(
            deliveryId,
            IsAck: false,
            NackAction: ClientNackAction.DeadLetter,
            DeadLetterReason: reason,
            ExceptionType: exception.GetType().FullName,
            FaultMessage: FormatFaultMessage(exception.Message),
            StackTrace: options.IncludeStackTraceInDeadLetters && exception.StackTrace is not null
                ? SensitiveDataRedactor.ScrubSecrets(exception.StackTrace)
                : null,
            RetryAttempts: retryAttempt);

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
