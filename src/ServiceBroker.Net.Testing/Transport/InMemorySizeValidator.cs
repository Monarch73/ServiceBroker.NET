using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Testing.Transport;

internal sealed class InMemorySizeValidator
{
    private readonly bool _enforce;
    private readonly int _maxMessageSizeBytes;
    private readonly int _maxBatchPayloadBytes;

    public InMemorySizeValidator(TestHarnessOptions options, ServiceBrokerClientOptions clientOptions)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(clientOptions);

        _enforce = options.EnforceMaxMessageSize;
        _maxMessageSizeBytes = clientOptions.MaxMessageSizeBytes;
        _maxBatchPayloadBytes = clientOptions.MaxBatchPayloadBytes;
    }

    public void ValidateMessageSize(int sizeBytes)
    {
        if (!_enforce)
        {
            return;
        }

        if (sizeBytes > _maxMessageSizeBytes)
        {
            throw new MessageTooLargeException(sizeBytes, _maxMessageSizeBytes);
        }
    }

    public void ValidateBatchSizes(IReadOnlyList<OutgoingTransportMessage> messages)
    {
        ArgumentNullException.ThrowIfNull(messages);
        if (!_enforce)
        {
            return;
        }

        long totalBytes = 0;
        for (int i = 0; i < messages.Count; i++)
        {
            int length = messages[i].EnvelopeJsonUtf8.Length;
            if (length > _maxMessageSizeBytes)
            {
                throw new MessageTooLargeException(length, _maxMessageSizeBytes);
            }

            totalBytes += length;
            if (totalBytes > _maxBatchPayloadBytes)
            {
                throw new MessageTooLargeException((int)Math.Min(totalBytes, int.MaxValue), _maxBatchPayloadBytes);
            }
        }
    }
}
