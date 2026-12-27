using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Configuration;

/// <summary>
/// Validates <see cref="ManagementOptions"/> operational bounds at startup and emits the eager
/// non-Development <see cref="ManagementOptions.EnablePayloadInspection"/> warning (<c>EventId 1012</c>).
/// </summary>
internal sealed partial class ManagementOptionsValidator(
    IHostEnvironment? hostEnvironment = null,
    ILogger<ManagementOptionsValidator>? logger = null) : IValidateOptions<ManagementOptions>
{
    private const int MinPositiveCount = 1;

    private int _payloadInspectionWarningLogged;

    public ValidateOptionsResult Validate(string? name, ManagementOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        if (options.DefaultDeadLetterPeekCount < MinPositiveCount)
        {
            return ValidateOptionsResult.Fail("ManagementOptions.DefaultDeadLetterPeekCount must be at least 1.");
        }

        if (options.MaxDeadLetterPeekCount < MinPositiveCount)
        {
            return ValidateOptionsResult.Fail("ManagementOptions.MaxDeadLetterPeekCount must be at least 1.");
        }

        if (options.DefaultDeadLetterPeekCount > options.MaxDeadLetterPeekCount)
        {
            return ValidateOptionsResult.Fail(
                "ManagementOptions.DefaultDeadLetterPeekCount must be less than or equal to MaxDeadLetterPeekCount.");
        }

        if (options.DefaultScheduledPeekCount < MinPositiveCount)
        {
            return ValidateOptionsResult.Fail("ManagementOptions.DefaultScheduledPeekCount must be at least 1.");
        }

        if (options.MaxScheduledPeekCount < MinPositiveCount)
        {
            return ValidateOptionsResult.Fail("ManagementOptions.MaxScheduledPeekCount must be at least 1.");
        }

        if (options.DefaultScheduledPeekCount > options.MaxScheduledPeekCount)
        {
            return ValidateOptionsResult.Fail(
                "ManagementOptions.DefaultScheduledPeekCount must be less than or equal to MaxScheduledPeekCount.");
        }

        if (options.DefaultRecurringPeekCount < MinPositiveCount)
        {
            return ValidateOptionsResult.Fail("ManagementOptions.DefaultRecurringPeekCount must be at least 1.");
        }

        if (options.MaxRecurringPeekCount < MinPositiveCount)
        {
            return ValidateOptionsResult.Fail("ManagementOptions.MaxRecurringPeekCount must be at least 1.");
        }

        if (options.DefaultRecurringPeekCount > options.MaxRecurringPeekCount)
        {
            return ValidateOptionsResult.Fail(
                "ManagementOptions.DefaultRecurringPeekCount must be less than or equal to MaxRecurringPeekCount.");
        }

        if (options.MaxDeadLetterReplayCount < MinPositiveCount)
        {
            return ValidateOptionsResult.Fail("ManagementOptions.MaxDeadLetterReplayCount must be at least 1.");
        }

        if (options.MaxDeadLetterPurgeCount < MinPositiveCount)
        {
            return ValidateOptionsResult.Fail("ManagementOptions.MaxDeadLetterPurgeCount must be at least 1.");
        }

        if (options.MaxDeadLetterScanCount < MinPositiveCount)
        {
            return ValidateOptionsResult.Fail("ManagementOptions.MaxDeadLetterScanCount must be at least 1.");
        }

        if (options.MaxDeadLetterScanBytes < MinPositiveCount)
        {
            return ValidateOptionsResult.Fail("ManagementOptions.MaxDeadLetterScanBytes must be at least 1.");
        }

        if (options.MaxDialogCleanupCount < MinPositiveCount)
        {
            return ValidateOptionsResult.Fail("ManagementOptions.MaxDialogCleanupCount must be at least 1.");
        }

        if (options.MaxTransmissionQueueErrorsCount < MinPositiveCount)
        {
            return ValidateOptionsResult.Fail("ManagementOptions.MaxTransmissionQueueErrorsCount must be at least 1.");
        }

        if (options.EnablePayloadInspection
            && logger is not null
            && hostEnvironment is not null
            && !hostEnvironment.IsDevelopment()
            && Interlocked.Exchange(ref _payloadInspectionWarningLogged, 1) == 0)
        {
            LogPayloadInspectionEnabledWarning(logger, hostEnvironment.EnvironmentName);
        }

        return ValidateOptionsResult.Success;
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.PayloadInspectionEnabledWarning,
        EventName = "PayloadInspectionEnabledWarning",
        Level = LogLevel.Warning,
        Message = "ManagementOptions.EnablePayloadInspection is enabled in environment '{EnvironmentName}'; raw message payloads may be exposed on the Management API and WebUI to authorized principals (or anonymously when Management authentication is disabled) (NFR-011).")]
    private static partial void LogPayloadInspectionEnabledWarning(ILogger logger, string environmentName);
}
