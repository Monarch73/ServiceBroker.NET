using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Persistence;

namespace ServiceBroker.Net.Service.Broker;

/// <summary>
/// Immutable in-memory form of all stored subscription rows, prepared for resolving subscribers.
/// </summary>
internal sealed class SubscriptionIndex
{
    private readonly Dictionary<string, MessageTypeBindings> _byMessageType;

    private SubscriptionIndex(Dictionary<string, MessageTypeBindings> byMessageType) => _byMessageType = byMessageType;

    /// <summary>
    /// Compiles stored rows. An unusable row only affects its own message type; it is never treated as unfiltered.
    /// </summary>
    /// <param name="entries">The stored rows.</param>
    /// <param name="onCorruptRow">Called for every unusable row.</param>
    public static SubscriptionIndex Build(
        IEnumerable<SubscriptionIndexEntry> entries,
        Action<SubscriptionIndexEntry, Exception>? onCorruptRow = null)
    {
        ArgumentNullException.ThrowIfNull(entries);

        var byMessageType = new Dictionary<string, MessageTypeBindings>(StringComparer.Ordinal);
        foreach (SubscriptionIndexEntry entry in entries)
        {
            if (!byMessageType.TryGetValue(entry.MessageType, out MessageTypeBindings? bindings))
            {
                bindings = new MessageTypeBindings();
                byMessageType.Add(entry.MessageType, bindings);
            }

            if (entry is { BindingKey: SubscriptionBindingKey.Unfiltered, RoutingKeyPattern: null, HeaderFilters: null, CorruptionException: null })
            {
                bindings.UnfilteredSubscribers.Add(entry.SubscriberService);
                continue;
            }

            if (entry.CorruptionException is { } corruptionException)
            {
                bindings.CorruptSubscriber ??= entry.SubscriberService;
                onCorruptRow?.Invoke(entry, corruptionException);
                continue;
            }

            try
            {
                bindings.Filtered.Add((entry.SubscriberService, CompileFilteredBinding(entry)));
            }
            catch (ServiceBrokerConfigurationException ex)
            {
                bindings.CorruptSubscriber ??= entry.SubscriberService;
                onCorruptRow?.Invoke(entry, ex);
            }
        }

        return new SubscriptionIndex(byMessageType);
    }

    /// <summary>
    /// Resolves and deduplicates the subscriber service URIs across a polymorphic <paramref name="messageTypes"/> list.
    /// </summary>
    /// <param name="messageTypes">The message type URNs of the message.</param>
    /// <param name="getRoutingContext">Returns the routing key and headers; called at most once, and only when a filtered binding decides.</param>
    /// <exception cref="CorruptSubscriptionException">Thrown when one of the message types has an unusable row.</exception>
    public IReadOnlyList<string> Resolve(IReadOnlyList<string> messageTypes, Func<MessageRoutingContext> getRoutingContext)
    {
        var matched = new List<MessageTypeBindings>(messageTypes.Count);
        var uniqueServices = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (string urn in messageTypes)
        {
            if (!_byMessageType.TryGetValue(urn, out MessageTypeBindings? bindings))
            {
                continue;
            }

            if (bindings.CorruptSubscriber is { } corruptSubscriber)
            {
                throw new CorruptSubscriptionException(urn, corruptSubscriber);
            }

            matched.Add(bindings);
            uniqueServices.UnionWith(bindings.UnfilteredSubscribers);
        }

        MessageRoutingContext? routingContext = null;
        foreach ((string subscriber, SubscriptionBinding binding) in matched.SelectMany(static b => b.Filtered))
        {
            if (uniqueServices.Contains(subscriber))
            {
                continue;
            }

            routingContext ??= getRoutingContext();
            if (SubscriptionRouteMatcher.IsMatch(binding, routingContext.Value.RoutingKey, routingContext.Value.Headers))
            {
                uniqueServices.Add(subscriber);
            }
        }

        if (uniqueServices.Count == 0)
        {
            return [];
        }

        string[] result = [.. uniqueServices];
        Array.Sort(result, StringComparer.OrdinalIgnoreCase);
        return result;
    }

    private static SubscriptionBinding CompileFilteredBinding(SubscriptionIndexEntry entry)
    {
        var binding = SubscriptionBinding.Create(
            entry.MessageType,
            entry.RoutingKeyPattern,
            entry.HeaderFilters,
            entry.HeaderMatchMode);

        // Losing the filter columns, or the key, must not turn a filtered binding into an unfiltered one.
        return binding.IsFiltered && entry.BindingKey != SubscriptionBindingKey.Unfiltered
            ? binding
            : throw new ServiceBrokerConfigurationException("The binding key and the filter columns of the subscription row contradict each other.");
    }

    private sealed class MessageTypeBindings
    {
        public List<string> UnfilteredSubscribers { get; } = [];

        public List<(string SubscriberService, SubscriptionBinding Binding)> Filtered { get; } = [];

        public string? CorruptSubscriber { get; set; }
    }
}
