using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Transport;

/// <summary>
/// Shared extension helpers for <see cref="IServiceBrokerTransport"/> operations.
/// </summary>
internal static class ServiceBrokerTransportExtensions
{
    /// <summary>
    /// Calls <see cref="IServiceBrokerTransport.EndConversationAsync"/> and suppresses dialog-state errors
    /// (<c>8426</c>, <c>8429</c>, <c>8462</c>) when the conversation has already been closed or errored.
    /// </summary>
    /// <param name="transport">The Service Broker transport.</param>
    /// <param name="transaction">The active transaction context.</param>
    /// <param name="conversationHandle">The dialog handle to end.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns>
    /// <see langword="true"/> if the conversation was ended cleanly; <see langword="false"/> if a dialog-state error was ignored.
    /// </returns>
    public static async Task<bool> TryEndConversationIgnoringDialogErrorsAsync(
        this IServiceBrokerTransport transport,
        IBrokerTransactionContext transaction,
        Guid conversationHandle,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(transaction);

        try
        {
            await transport
                .EndConversationAsync(transaction, conversationHandle, cancellationToken: cancellationToken)
                .ConfigureAwait(false);
            return true;
        }
        catch (Exception ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))
        {
            return false;
        }
    }
}
