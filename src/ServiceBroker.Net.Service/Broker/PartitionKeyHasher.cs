using System.Buffers.Binary;
using System.Numerics;
using System.Text;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Deterministic, process-independent <c>XxHash32</c> partition key hasher mapping logical partition keys
/// to Service Broker dialog pool slots (<c>FR-022</c>, <c>ADR-004</c>).
/// Never uses process-randomized <see cref="string.GetHashCode()"/>.
/// </summary>
public static class PartitionKeyHasher
{
    private const uint Prime1 = 2654435761U;
    private const uint Prime2 = 2246822519U;
    private const uint Prime3 = 3266489917U;
    private const uint Prime4 = 668265263U;
    private const uint Prime5 = 374761393U;
    private const int StackAllocByteThreshold = 256;

    /// <summary>
    /// Computes the canonical 32-bit <c>XxHash32</c> digest of the UTF-8 representation of <paramref name="partitionKey"/>.
    /// </summary>
    /// <param name="partitionKey">The non-empty partition key.</param>
    /// <param name="seed">Optional hash seed (default <c>0</c>).</param>
    /// <returns>The deterministic unsigned 32-bit hash value.</returns>
    public static uint HashToUInt32(string partitionKey, uint seed = 0)
    {
        ArgumentNullException.ThrowIfNull(partitionKey);

        int maxByteCount = Encoding.UTF8.GetMaxByteCount(partitionKey.Length);
        if (maxByteCount <= StackAllocByteThreshold)
        {
            Span<byte> buffer = stackalloc byte[maxByteCount];
            int written = Encoding.UTF8.GetBytes(partitionKey, buffer);
            return ComputeXxHash32(buffer[..written], seed);
        }

        byte[] bytes = Encoding.UTF8.GetBytes(partitionKey);
        return ComputeXxHash32(bytes, seed);
    }

    /// <summary>
    /// Computes the canonical 32-bit <c>XxHash32</c> digest over raw UTF-8 bytes.
    /// </summary>
    /// <param name="data">The input byte span.</param>
    /// <param name="seed">Optional hash seed (default <c>0</c>).</param>
    /// <returns>The deterministic unsigned 32-bit hash value.</returns>
    public static uint ComputeXxHash32(ReadOnlySpan<byte> data, uint seed = 0)
    {
        int length = data.Length;
        int offset = 0;
        uint hash;

        if (length >= 16)
        {
            uint v1 = seed + Prime1 + Prime2;
            uint v2 = seed + Prime2;
            uint v3 = seed;
            uint v4 = seed - Prime1;

            int limit = length - 16;
            while (offset <= limit)
            {
                v1 = Round(v1, BinaryPrimitives.ReadUInt32LittleEndian(data.Slice(offset, 4)));
                offset += 4;
                v2 = Round(v2, BinaryPrimitives.ReadUInt32LittleEndian(data.Slice(offset, 4)));
                offset += 4;
                v3 = Round(v3, BinaryPrimitives.ReadUInt32LittleEndian(data.Slice(offset, 4)));
                offset += 4;
                v4 = Round(v4, BinaryPrimitives.ReadUInt32LittleEndian(data.Slice(offset, 4)));
                offset += 4;
            }

            hash = BitOperations.RotateLeft(v1, 1)
                 + BitOperations.RotateLeft(v2, 7)
                 + BitOperations.RotateLeft(v3, 12)
                 + BitOperations.RotateLeft(v4, 18);
        }
        else
        {
            hash = seed + Prime5;
        }

        hash += (uint)length;

        while (offset <= length - 4)
        {
            hash += BinaryPrimitives.ReadUInt32LittleEndian(data.Slice(offset, 4)) * Prime3;
            hash = BitOperations.RotateLeft(hash, 17) * Prime4;
            offset += 4;
        }

        while (offset < length)
        {
            hash += data[offset] * Prime5;
            hash = BitOperations.RotateLeft(hash, 11) * Prime1;
            offset++;
        }

        hash ^= hash >> 15;
        hash *= Prime2;
        hash ^= hash >> 13;
        hash *= Prime3;
        hash ^= hash >> 16;

        return hash;
    }

    /// <summary>
    /// Maps <paramref name="partitionKey"/> deterministically to a dialog pool slot in <c>[0, poolSize - 1]</c>.
    /// </summary>
    /// <param name="partitionKey">The non-empty partition key.</param>
    /// <param name="poolSize">The dialog pool size (<c>&gt;= 1</c>).</param>
    /// <returns>The deterministic zero-based slot index.</returns>
    public static int ComputeSlot(string partitionKey, int poolSize)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(partitionKey);
        ArgumentOutOfRangeException.ThrowIfLessThan(poolSize, 1);

        return (int)(HashToUInt32(partitionKey) % (uint)poolSize);
    }

    private static uint Round(uint accumulator, uint lane)
    {
        accumulator += lane * Prime2;
        accumulator = BitOperations.RotateLeft(accumulator, 13);
        accumulator *= Prime1;
        return accumulator;
    }
}
