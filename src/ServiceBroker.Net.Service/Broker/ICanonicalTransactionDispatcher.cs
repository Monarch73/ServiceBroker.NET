using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Internal companion interface implemented by <see cref="BrokerEngine"/> allowing multi-operation
/// settlements, batches, and DLQ replays to resolve slots, expand publishes, and execute all pooled-dialog
/// <c>SEND</c>s in a single canonical lock order while preserving native SQL multicast <c>SEND</c>s.
/// </summary>
internal interface ICanonicalTransactionDispatcher
{
    /// <summary>
    /// Validates payload size, resolves the target slot before sorting, and adds a point-to-point send to <paramref name="builder"/>.
    /// </summary>
    void PlanSend(
        CanonicalSendBatchBuilder builder,
        string targetServiceUri,
        ReadOnlyMemory<byte> envelopeUtf8Bytes,
        string? partitionKey = null,
        ReceivedBrokerMessage? ownerMessage = null);

    /// <summary>
    /// Validates payload size, resolves subscribers (or alternate endpoint), and adds the resulting multicast publish
    /// (or alternate send) to <paramref name="builder"/>.
    /// </summary>
    Task PlanPublishOnTransactionAsync(
        CanonicalSendBatchBuilder builder,
        IBrokerTransactionContext transaction,
        IReadOnlyList<string> messageTypes,
        ReadOnlyMemory<byte> envelopeUtf8Bytes,
        string? partitionKey = null,
        MessageEnvelope? parsedEnvelope = null,
        ReceivedBrokerMessage? ownerMessage = null,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Executes <paramref name="steps"/> sequentially on <paramref name="transaction"/> using native multicast
    /// for multi-target steps and single pooled sends otherwise, reporting the active owner message before each step.
    /// </summary>
    Task ExecuteCanonicalPlanAsync(
        IBrokerTransactionContext transaction,
        IReadOnlyList<CanonicalExecutionStep> steps,
        Action<ReceivedBrokerMessage?>? onExecutingOwner = null,
        CancellationToken cancellationToken = default);
}
