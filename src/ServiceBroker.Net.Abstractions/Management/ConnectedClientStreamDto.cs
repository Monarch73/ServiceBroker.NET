namespace ServiceBroker.Net.Management;

/// <summary>
/// Metadata for a currently connected <c>ServiceBroker.Net.Client</c> bidirectional gRPC <c>ConsumeStream</c>.
/// </summary>
/// <param name="StreamId">Unique identifier of the active gRPC consume stream.</param>
/// <param name="ClientInstanceId">Logical identifier of the connected client instance.</param>
/// <param name="ApplicationName">Reported client application name.</param>
/// <param name="EndpointName">Target receive endpoint bound to the stream.</param>
/// <param name="InitialCredits">Initial flow-control credits advertised by the client.</param>
/// <param name="ReceiveBatchSize">Maximum SQL <c>RECEIVE</c> batch size configured for the stream.</param>
/// <param name="ConnectedAtUtc">UTC timestamp when the stream connected.</param>
/// <param name="PrincipalId">Optional authenticated principal identifier bound to the stream, or <c>null</c> when anonymous.</param>
/// <param name="AuthenticationScheme">Optional authentication scheme name used to authenticate the stream, or <c>null</c> when anonymous.</param>
public sealed record ConnectedClientStreamDto(
    string StreamId,
    string ClientInstanceId,
    string ApplicationName,
    string EndpointName,
    int InitialCredits,
    int ReceiveBatchSize,
    DateTimeOffset ConnectedAtUtc,
    string? PrincipalId = null,
    string? AuthenticationScheme = null);
