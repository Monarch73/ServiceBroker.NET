using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Value-type specification describing a single outgoing message dispatch through <see cref="OutgoingMessagePipeline"/>.
/// </summary>
internal readonly record struct OutgoingDispatchSpec(
    OutgoingDispatchKind Kind,
    string OperationType,
    string? ExplicitDestination,
    string? DestinationService,
    string? MessageKind,
    bool StartProduceActivity,
    IServiceProvider? ActiveScopeProvider,
    string? PropagatedAlternateHops = null)
{
    public static OutgoingDispatchSpec Send(
        string endpointName,
        IServiceProvider? activeScopeProvider = null,
        string? propagatedAlternateHops = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        return new OutgoingDispatchSpec(
            OutgoingDispatchKind.Send,
            ServiceBrokerDiagnostics.Operations.Send,
            ExplicitDestination: endpointName,
            DestinationService: null,
            MessageKind: null,
            StartProduceActivity: true,
            ActiveScopeProvider: activeScopeProvider,
            PropagatedAlternateHops: propagatedAlternateHops);
    }

    public static OutgoingDispatchSpec Publish(
        IServiceProvider? activeScopeProvider = null,
        string? propagatedAlternateHops = null) =>
        new(
            OutgoingDispatchKind.Publish,
            ServiceBrokerDiagnostics.Operations.Publish,
            ExplicitDestination: null,
            DestinationService: null,
            MessageKind: null,
            StartProduceActivity: true,
            ActiveScopeProvider: activeScopeProvider,
            PropagatedAlternateHops: propagatedAlternateHops);

    public static OutgoingDispatchSpec Response(
        string? destinationService,
        IServiceProvider activeScopeProvider,
        string? propagatedAlternateHops = null)
    {
        ArgumentNullException.ThrowIfNull(activeScopeProvider);
        return new OutgoingDispatchSpec(
            OutgoingDispatchKind.Send,
            ServiceBrokerDiagnostics.Operations.Send,
            ExplicitDestination: null,
            DestinationService: destinationService,
            MessageKind: ServiceBrokerHeaders.MessageKinds.Response,
            StartProduceActivity: false,
            ActiveScopeProvider: activeScopeProvider,
            PropagatedAlternateHops: propagatedAlternateHops);
    }

    public static OutgoingDispatchSpec Request(
        string? destinationEndpoint,
        IServiceProvider? activeScopeProvider = null,
        string? propagatedAlternateHops = null) =>
        new(
            OutgoingDispatchKind.Send,
            ServiceBrokerDiagnostics.Operations.Request,
            ExplicitDestination: destinationEndpoint,
            DestinationService: null,
            MessageKind: ServiceBrokerHeaders.MessageKinds.Request,
            StartProduceActivity: true,
            ActiveScopeProvider: activeScopeProvider,
            PropagatedAlternateHops: propagatedAlternateHops);
}
