using System.Buffers;
using System.Security.Cryptography;
using System.Text;

namespace Aspire.Hosting.Internal;

/// <summary>
/// Computes and validates lowercase hexadecimal SHA-256 digests for API key credentials.
/// </summary>
internal static class ServiceBrokerApiKeyHasher
{
    public const int Sha256HexLength = 64;
    private const int MaxStackAllocBytes = 256;

    /// <summary>
    /// Computes the 64-character lowercase hexadecimal SHA-256 digest of <paramref name="rawApiKey"/> (UTF-8),
    /// clearing temporary key buffers before returning.
    /// </summary>
    public static string ComputeLowerSha256Hex(string rawApiKey)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(rawApiKey);

        int maxByteCount = Encoding.UTF8.GetMaxByteCount(rawApiKey.Length);
        byte[]? rentedBuffer = maxByteCount > MaxStackAllocBytes
            ? ArrayPool<byte>.Shared.Rent(maxByteCount)
            : null;
        Span<byte> utf8Bytes = rentedBuffer is null
            ? stackalloc byte[MaxStackAllocBytes]
            : rentedBuffer;
        Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];

        try
        {
            int written = Encoding.UTF8.GetBytes(rawApiKey, utf8Bytes);
            SHA256.HashData(utf8Bytes[..written], hash);
            return Convert.ToHexStringLower(hash);
        }
        finally
        {
            CryptographicOperations.ZeroMemory(utf8Bytes);
            CryptographicOperations.ZeroMemory(hash);
            if (rentedBuffer is not null)
            {
                ArrayPool<byte>.Shared.Return(rentedBuffer, clearArray: false);
            }
        }
    }

    /// <summary>
    /// Returns <see langword="true"/> when <paramref name="value"/> is a 64-character ASCII hexadecimal string.
    /// </summary>
    public static bool IsValidSha256Hex(string? value)
    {
        if (value is null || value.Length != Sha256HexLength)
        {
            return false;
        }

        foreach (char c in value)
        {
            if (!char.IsAsciiHexDigit(c))
            {
                return false;
            }
        }

        return true;
    }
}
