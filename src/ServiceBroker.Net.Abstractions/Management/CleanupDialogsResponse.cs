namespace ServiceBroker.Net.Management;

/// <summary>
/// Result returned by <c>POST /api/v1/admin/cleanup-dialogs</c>.
/// </summary>
public sealed record CleanupDialogsResponse(
    int CleanedUpCount,
    int OlderThanMinutes);
