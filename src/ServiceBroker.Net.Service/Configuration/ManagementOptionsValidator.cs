using Microsoft.Extensions.Options;

namespace ServiceBroker.Net.Service.Configuration;

/// <summary>
/// Validates <see cref="ManagementOptions"/> operational bounds at startup.
/// </summary>
internal sealed class ManagementOptionsValidator : IValidateOptions<ManagementOptions>
{
    private const int MinPositiveCount = 1;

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

        if (options.MaxDeadLetterReplayCount < MinPositiveCount)
        {
            return ValidateOptionsResult.Fail("ManagementOptions.MaxDeadLetterReplayCount must be at least 1.");
        }

        if (options.MaxDeadLetterPurgeCount < MinPositiveCount)
        {
            return ValidateOptionsResult.Fail("ManagementOptions.MaxDeadLetterPurgeCount must be at least 1.");
        }

        if (options.MaxDialogCleanupCount < MinPositiveCount)
        {
            return ValidateOptionsResult.Fail("ManagementOptions.MaxDialogCleanupCount must be at least 1.");
        }

        if (options.MaxTransmissionQueueErrorsCount < MinPositiveCount)
        {
            return ValidateOptionsResult.Fail("ManagementOptions.MaxTransmissionQueueErrorsCount must be at least 1.");
        }

        return ValidateOptionsResult.Success;
    }
}
