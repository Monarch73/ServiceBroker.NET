namespace ServiceBroker.Net.Management;

/// <summary>
/// Explicitly double-confirmed administrative request for <c>POST /api/v1/admin/cleanup-dialogs</c>
/// (<c>ADR-003</c>, <c>ADR-012</c>, <c>FR-049</c>).
/// </summary>
public sealed record CleanupDialogsRequest(
    bool ConfirmForce = false,
    int OlderThanMinutes = 0,
    int MaxDialogs = 100);
