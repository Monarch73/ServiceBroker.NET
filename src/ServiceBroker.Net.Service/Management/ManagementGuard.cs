using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Service.Management;

internal static class ManagementGuard
{
    internal static void EnsureWriteAllowed(ManagementOptions options, string operationName)
    {
        ArgumentNullException.ThrowIfNull(options);

        if (options.ReadOnlyMode)
        {
            throw new ManagementOperationForbiddenException(
                $"Management operation '{operationName}' is blocked because ManagementOptions.ReadOnlyMode is enabled.");
        }
    }
}
