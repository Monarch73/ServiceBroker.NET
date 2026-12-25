namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Originating host and endpoint metadata captured when a <see cref="Fault"/> event is published.
/// </summary>
/// <param name="MachineName">Machine name executing the consumer.</param>
/// <param name="ApplicationName">Configured client application name.</param>
/// <param name="ClientInstanceId">Unique client instance identifier.</param>
/// <param name="EndpointName">Receive endpoint name where the failure occurred.</param>
public sealed record FaultHostInfo(
    string MachineName,
    string ApplicationName,
    string ClientInstanceId,
    string EndpointName);
