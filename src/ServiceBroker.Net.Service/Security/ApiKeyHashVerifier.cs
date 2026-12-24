using System.Buffers;
using System.Security.Cryptography;
using System.Text;
using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Constant-time SHA-256 API key verifier that hashes the presented key once and evaluates
/// every enabled configured key without early-exit timing leaks.
/// </summary>
internal static class ApiKeyHashVerifier
{
    private const int StackAllocMaxBytes = 256;

    /// <summary>
    /// Validates and decodes a 64-character hexadecimal SHA-256 digest into <paramref name="destination"/>.
    /// </summary>
    public static bool TryParseSha256Hex(string? hex, Span<byte> destination)
    {
        if (destination.Length < SHA256.HashSizeInBytes
            || string.IsNullOrEmpty(hex)
            || hex.Length != ServiceBrokerServiceDefaults.Sha256HexLength)
        {
            return false;
        }

        foreach (char c in hex)
        {
            if (!char.IsAsciiHexDigit(c))
            {
                return false;
            }
        }

        OperationStatus status = Convert.FromHexString(hex, destination, out _, out int bytesWritten);
        return status == OperationStatus.Done && bytesWritten == SHA256.HashSizeInBytes;
    }

    /// <summary>
    /// Hashes <paramref name="rawApiKey"/> as UTF-8 bytes once using SHA-256 and compares the digest
    /// against every enabled entry in <paramref name="configuredKeys"/> using <see cref="CryptographicOperations.FixedTimeEquals"/>.
    /// </summary>
    public static bool TryVerify(
        string? rawApiKey,
        IReadOnlyList<ApiKeyCredentialOptions> configuredKeys,
        out ApiKeyCredentialOptions? matchedKey)
    {
        ArgumentNullException.ThrowIfNull(configuredKeys);

        matchedKey = null;
        if (string.IsNullOrEmpty(rawApiKey) || configuredKeys.Count == 0)
        {
            return false;
        }

        Span<byte> computedHash = stackalloc byte[SHA256.HashSizeInBytes];
        Span<byte> candidateHash = stackalloc byte[SHA256.HashSizeInBytes];
        HashUtf8Key(rawApiKey, computedHash);

        bool found = false;
        for (int i = 0; i < configuredKeys.Count; i++)
        {
            ApiKeyCredentialOptions entry = configuredKeys[i];
            if (!entry.Enabled || !TryParseSha256Hex(entry.KeySha256, candidateHash))
            {
                continue;
            }

            if (CryptographicOperations.FixedTimeEquals(computedHash, candidateHash))
            {
                matchedKey ??= entry;
                found = true;
            }
        }

        CryptographicOperations.ZeroMemory(computedHash);
        CryptographicOperations.ZeroMemory(candidateHash);
        return found;
    }

    private static void HashUtf8Key(string rawApiKey, Span<byte> destination)
    {
        int byteCount = Encoding.UTF8.GetByteCount(rawApiKey);
        byte[]? rented = null;
        Span<byte> keyBytes = byteCount <= StackAllocMaxBytes
            ? stackalloc byte[byteCount]
            : (rented = ArrayPool<byte>.Shared.Rent(byteCount)).AsSpan(0, byteCount);

        try
        {
            Encoding.UTF8.GetBytes(rawApiKey, keyBytes);
            SHA256.HashData(keyBytes, destination);
        }
        finally
        {
            CryptographicOperations.ZeroMemory(keyBytes);
            if (rented is not null)
            {
                ArrayPool<byte>.Shared.Return(rented);
            }
        }
    }
}
