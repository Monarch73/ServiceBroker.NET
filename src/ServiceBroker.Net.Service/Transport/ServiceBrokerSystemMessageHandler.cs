using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Service.Transport;

/// <summary>
/// Recognizes and handles native SQL Server Service Broker system messages
/// (<c>EndDialog</c>, <c>Error</c>, and <c>DialogTimer</c>) so they are never forwarded to user consumers (<c>FR-012</c>, <c>SPEC-08</c>).
/// </summary>
public sealed partial class ServiceBrokerSystemMessageHandler
{
    private readonly IServiceBrokerTransport _transport;
    private readonly ILogger<ServiceBrokerSystemMessageHandler>? _logger;

    /// <summary>
    /// Initializes a new instance of the <see cref="ServiceBrokerSystemMessageHandler"/> class.
    /// </summary>
    /// <param name="transport">The low-level Service Broker transport.</param>
    /// <param name="logger">Optional logger for structured dialog error diagnostics.</param>
    public ServiceBrokerSystemMessageHandler(
        IServiceBrokerTransport transport,
        ILogger<ServiceBrokerSystemMessageHandler>? logger = null)
    {
        ArgumentNullException.ThrowIfNull(transport);
        _transport = transport;
        _logger = logger;
    }

    /// <summary>
    /// Inspects <paramref name="message"/> and handles it if it is a native Service Broker system message.
    /// </summary>
    /// <param name="connection">The active receive SQL connection.</param>
    /// <param name="transaction">The active receive SQL transaction.</param>
    /// <param name="message">The received queue message.</param>
    /// <param name="onEndDialog">Optional callback invoked when an <c>EndDialog</c> message is handled.</param>
    /// <param name="onDialogError">Optional callback invoked with parsed error info when an <c>Error</c> message is handled.</param>
    /// <param name="onDialogTimer">Optional callback invoked when a <c>DialogTimer</c> message arrives.</param>
    /// <param name="cancellationToken">A token to cancel the operation.</param>
    /// <returns><see langword="true"/> if handled as a system message; <see langword="false"/> if it is an application message.</returns>
    public async Task<bool> TryHandleAsync(
        SqlConnection connection,
        SqlTransaction transaction,
        ReceivedBrokerMessage message,
        Func<Guid, CancellationToken, Task>? onEndDialog = null,
        Func<Guid, ServiceBrokerErrorInfo, CancellationToken, Task>? onDialogError = null,
        Func<Guid, CancellationToken, Task>? onDialogTimer = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);

        if (string.Equals(message.MessageTypeName, ServiceBrokerSystemMessageTypes.EndDialog, StringComparison.Ordinal))
        {
            try
            {
                await _transport
                    .EndConversationAsync(connection, transaction, message.ConversationHandle, cancellationToken: cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (SqlException ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))
            {
                // Already closed concurrently or earlier in the same batch.
            }

            if (onEndDialog is not null)
            {
                await onEndDialog(message.ConversationHandle, cancellationToken).ConfigureAwait(false);
            }

            return true;
        }

        if (string.Equals(message.MessageTypeName, ServiceBrokerSystemMessageTypes.Error, StringComparison.Ordinal))
        {
            ServiceBrokerErrorInfo errorInfo;
            try
            {
                errorInfo = ServiceBrokerErrorXmlParser.Parse(message.MessageBody);
            }
            catch (MessageSerializationException ex)
            {
                errorInfo = new ServiceBrokerErrorInfo(null, $"Unparseable Service Broker Error XML: {ex.Message}");
            }

            ServiceBrokerMetrics.RecordDialogError(message.ServiceName);
            if (_logger is not null)
            {
                LogDialogError(_logger, message.ConversationHandle, message.ServiceName, errorInfo.Code, errorInfo.Description);
            }

            if (onDialogError is not null)
            {
                await onDialogError(message.ConversationHandle, errorInfo, cancellationToken).ConfigureAwait(false);
            }

            try
            {
                await _transport
                    .EndConversationAsync(connection, transaction, message.ConversationHandle, cancellationToken: cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (SqlException ex) when (SqlTransientErrorDetector.IsDialogStateError(ex))
            {
                // Already closed concurrently or earlier in the same batch.
            }

            return true;
        }

        if (string.Equals(message.MessageTypeName, ServiceBrokerSystemMessageTypes.DialogTimer, StringComparison.Ordinal))
        {
            if (onDialogTimer is not null)
            {
                await onDialogTimer(message.ConversationHandle, cancellationToken).ConfigureAwait(false);
            }

            return true;
        }

        return false;
    }

    [LoggerMessage(
        EventId = ServiceBrokerLogEventIds.ServiceBrokerDialogError,
        EventName = "ServiceBrokerDialogError",
        Level = LogLevel.Error,
        Message = "Service Broker dialog error on handle {ConversationHandle} (Service='{ServiceName}', Code={ErrorCode}): {ErrorDescription}")]
    private static partial void LogDialogError(
        ILogger logger,
        Guid conversationHandle,
        string serviceName,
        int? errorCode,
        string errorDescription);
}
