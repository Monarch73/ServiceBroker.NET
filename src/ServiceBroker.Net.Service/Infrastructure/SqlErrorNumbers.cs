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

    // SSPI/Schannel and CryptoAPI TLS/certificate error codes (Windows & Linux SqlClient).
    public const int SspiUnsupportedFunction = unchecked((int)0x80090302);
    public const int SspiNoCredentials = unchecked((int)0x8009030E);
    public const int SspiWrongPrincipal = unchecked((int)0x80090322);
    public const int SspiUntrustedRoot = unchecked((int)0x80090325);
    public const int SspiIllegalMessage = unchecked((int)0x80090326);
    public const int SspiCertUnknown = unchecked((int)0x80090327);
    public const int SspiCertExpired = unchecked((int)0x80090328);
    public const int SspiAlgorithmMismatch = unchecked((int)0x80090331);
    public const int CertExpired = unchecked((int)0x800B0101);
    public const int CertUntrustedRoot = unchecked((int)0x800B0109);
    public const int CertChaining = unchecked((int)0x800B010A);
    public const int CertRevoked = unchecked((int)0x800B010C);
    public const int CertCnNoMatch = unchecked((int)0x800B010F);
    public const int CertWrongUsage = unchecked((int)0x800B0110);
}
