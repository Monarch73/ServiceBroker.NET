namespace ServiceBroker.Net.Service.Infrastructure;

/// <summary>
/// Central SQL Server and Service Broker error numbers referenced across transport, health, and management paths.
/// </summary>
internal static class SqlErrorNumbers
{
    public const int InvalidObjectName = 208;
    public const int ObjectPermissionDenied = 229;
    public const int UserPermissionDenied = 297;
    public const int ViewStatePermissionDenied = 300;
    public const int DeadlockVictim = 1205;
    public const int LockRequestTimeout = 1222;
    public const int UniqueIndexViolation = 2601;
    public const int PrimaryKeyViolation = 2627;
    public const int CannotOpenDatabase = 4060;
    public const int CannotOpenUserDefaultDatabase = 4064;
    public const int DialogClosed = 8426;
    public const int DialogErrored = 8429;
    public const int DialogNotFound = 8462;
    public const int QueueDisabled = 9617;
    public const int ServerInScriptUpgradeMode = 18401;
    public const int LoginFailed = 18456;
    public const int DialogLifetimeExpired = -8494;
}
