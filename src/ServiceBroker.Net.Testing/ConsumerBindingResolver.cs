using ServiceBroker.Net.Client.Configuration;

namespace ServiceBroker.Net.Testing;

internal static class ConsumerBindingResolver
{
    public static Type[] ResolveConsumerTypes(
        ClientConfigurationSnapshot config,
        string endpointName,
        Type? dispatchedMessageType,
        IReadOnlyList<string> messageTypeUrns)
    {
        ArgumentNullException.ThrowIfNull(config);
        ArgumentNullException.ThrowIfNull(messageTypeUrns);

        if (dispatchedMessageType is null && messageTypeUrns.Count == 0)
        {
            return [];
        }

        ClientEndpointRegistration? endpoint = null;
        for (int i = 0; i < config.Endpoints.Count; i++)
        {
            if (string.Equals(config.Endpoints[i].EndpointName, endpointName, StringComparison.OrdinalIgnoreCase))
            {
                endpoint = config.Endpoints[i];
                break;
            }
        }

        if (endpoint is null)
        {
            return [];
        }

        List<Type>? matched = null;
        for (int i = 0; i < endpoint.ConsumerBindings.Count; i++)
        {
            ConsumerMessageBinding binding = endpoint.ConsumerBindings[i];
            bool isMatch = dispatchedMessageType is not null
                ? binding.MessageType == dispatchedMessageType
                : MatchesAnyUrn(binding.MessageTypeUrn, messageTypeUrns);

            if (!isMatch)
            {
                continue;
            }

            matched ??= [];
            if (!matched.Contains(binding.ConsumerType))
            {
                matched.Add(binding.ConsumerType);
            }
        }

        return matched is null ? [] : [.. matched];
    }

    private static bool MatchesAnyUrn(string bindingUrn, IReadOnlyList<string> messageTypeUrns)
    {
        for (int i = 0; i < messageTypeUrns.Count; i++)
        {
            if (string.Equals(messageTypeUrns[i], bindingUrn, StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }
}
