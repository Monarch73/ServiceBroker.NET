using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Dispatches point-to-point commands and multicast events across SQL Server Service Broker,
/// both standalone and on an existing <see cref="IBrokerTransactionContext"/>.
/// </summary>
public interface IBrokerMessageDispatcher
{
    /// <summary>
    /// Sends a serialized canonical JSON envelope point-to-point to <paramref name="endpointName"/> inside a committed SQL transaction.
    /// </summary>
    /// <param name="endpointName">The target logical endpoint name.</param>
    /// <param name="envelopeUtf8Bytes">The serialized canonical JSON envelope bytes.</param>
    /// <param name="partitionKey">Optional ordering/partition key.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    Task SendAsync(
        string endpointName,
        ReadOnlyMemory<byte> envelopeUtf8Bytes,
        string? partitionKey = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Atomically sends a batch of serialized canonical JSON envelopes inside a single ACID SQL Server transaction.
    /// </summary>
    /// <param name="messages">The batch of endpoint targets, serialized envelopes, and optional partition keys.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    Task SendBatchAsync(
        IReadOnlyList<(string EndpointName, ReadOnlyMemory<byte> EnvelopeUtf8Bytes, string? PartitionKey)> messages,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Executes a native SQL Service Broker <c>SEND</c> on an already-open caller/receive <see cref="IBrokerTransactionContext"/>.
    /// </summary>
    /// <param name="transaction">The active broker transaction context.</param>
    /// <param name="targetServiceUri">The target Service Broker service URI.</param>
    /// <param name="envelopeUtf8Bytes">The serialized canonical JSON envelope bytes.</param>
    /// <param name="partitionKey">Optional ordering/partition key.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    Task SendOnTransactionAsync(
        IBrokerTransactionContext transaction,
        string targetServiceUri,
        ReadOnlyMemory<byte> envelopeUtf8Bytes,
        string? partitionKey = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Publishes a serialized canonical JSON event envelope to all subscribed endpoints using native SQL multicast <c>SEND</c>
    /// inside a committed SQL transaction.
    /// </summary>
    /// <param name="messageTypes">The polymorphic logical message type URNs for the event.</param>
    /// <param name="envelopeUtf8Bytes">The serialized canonical JSON envelope bytes.</param>
    /// <param name="partitionKey">Optional ordering/partition key.</param>
    /// <param name="parsedEnvelope">Optional already deserialized form of <paramref name="envelopeUtf8Bytes"/>, which avoids parsing it again.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    /// <returns>The dispatch outcome.</returns>
    Task<PublishDispatchResult> PublishAsync(
        IReadOnlyList<string> messageTypes,
        ReadOnlyMemory<byte> envelopeUtf8Bytes,
        string? partitionKey = null,
        MessageEnvelope? parsedEnvelope = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Atomically publishes a batch of serialized canonical JSON event envelopes inside a single ACID SQL Server transaction.
    /// </summary>
    /// <param name="messages">The batch of event items to publish.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    Task PublishBatchAsync(
        IReadOnlyList<PublishBatchItem> messages,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Executes a native SQL Service Broker multicast <c>SEND</c> on an already-open caller/receive <see cref="IBrokerTransactionContext"/>.
    /// </summary>
    /// <param name="transaction">The active broker transaction context.</param>
    /// <param name="messageTypes">The polymorphic logical message type URNs for the event.</param>
    /// <param name="envelopeUtf8Bytes">The serialized canonical JSON envelope bytes.</param>
    /// <param name="partitionKey">Optional ordering/partition key.</param>
    /// <param name="parsedEnvelope">Optional already deserialized form of <paramref name="envelopeUtf8Bytes"/>, which avoids parsing it again.</param>
    /// <param name="cancellationToken">Token used to cancel the operation.</param>
    /// <returns>The dispatch outcome.</returns>
    Task<PublishDispatchResult> PublishOnTransactionAsync(
        IBrokerTransactionContext transaction,
        IReadOnlyList<string> messageTypes,
        ReadOnlyMemory<byte> envelopeUtf8Bytes,
        string? partitionKey = null,
        MessageEnvelope? parsedEnvelope = null,
        CancellationToken cancellationToken = default);
}
