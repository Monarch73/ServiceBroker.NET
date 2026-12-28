using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Protocol.V1;

namespace ServiceBroker.Net.Service.Grpc;

/// <summary>
/// Maps the subscriptions of an endpoint registration to validated bindings.
/// </summary>
internal static class SubscriptionBindingProtoMapper
{
    /// <summary>
    /// Returns the bindings of <paramref name="request"/>. Clients without filter support list only message types, which
    /// become unfiltered bindings.
    /// </summary>
    /// <exception cref="ServiceBrokerConfigurationException">Thrown when a binding is invalid.</exception>
    public static IReadOnlyList<SubscriptionBinding> MapBindings(RegisterEndpointRequest request) =>
        request.SubscriptionBindings.Count > 0
            ? [.. request.SubscriptionBindings.Select(MapBinding)]
            : [.. request.SubscribedMessageTypes.Select(SubscriptionBinding.CreateUnfiltered)];

    private static SubscriptionBinding MapBinding(SubscriptionBindingProto binding) =>
        SubscriptionBinding.Create(
            binding.MessageType,
            string.IsNullOrEmpty(binding.RoutingKeyPattern) ? null : binding.RoutingKeyPattern,
            binding.HeaderFilters,
            binding.HeaderMatchMode switch
            {
                HeaderMatchModeProto.Unspecified or HeaderMatchModeProto.All => HeaderMatchMode.All,
                HeaderMatchModeProto.Any => HeaderMatchMode.Any,
                _ => throw new ServiceBrokerConfigurationException(
                    $"Unsupported header match mode '{binding.HeaderMatchMode}' for message type '{binding.MessageType}'."),
            });
}
