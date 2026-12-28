using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Configuration;

internal sealed class SubscriptionBindingConfigurator : ISubscriptionBindingConfigurator
{
    private readonly Dictionary<string, string> _headerFilters = new(StringComparer.OrdinalIgnoreCase);
    private string? _routingKeyPattern;
    private HeaderMatchMode _headerMatchMode = HeaderMatchMode.All;

    public ISubscriptionBindingConfigurator WithRoutingKey(string pattern)
    {
        _routingKeyPattern = RoutingKeyValidator.ValidateAndNormalizePattern(pattern);
        return this;
    }

    public ISubscriptionBindingConfigurator WithHeader(string key, string value)
    {
        AddValidatedHeader(key, value);
        return this;
    }

    public ISubscriptionBindingConfigurator WithHeaders(
        IEnumerable<KeyValuePair<string, string>> headers,
        HeaderMatchMode matchMode = HeaderMatchMode.All)
    {
        ArgumentNullException.ThrowIfNull(headers);
        ValidateHeaderMatchMode(matchMode);

        foreach (KeyValuePair<string, string> header in headers)
        {
            AddValidatedHeader(header.Key, header.Value);
        }

        _headerMatchMode = matchMode;
        return this;
    }

    public ISubscriptionBindingConfigurator WithHeaderMatchMode(HeaderMatchMode matchMode)
    {
        ValidateHeaderMatchMode(matchMode);
        _headerMatchMode = matchMode;
        return this;
    }

    public PendingSubscriptionBinding Build(Type messageType)
    {
        ArgumentNullException.ThrowIfNull(messageType);

        if (_routingKeyPattern is null && _headerFilters.Count == 0)
        {
            throw new ServiceBrokerConfigurationException(
                $"Subscription binding for message type '{messageType.FullName}' must specify at least one routing key pattern or header filter.");
        }

        IReadOnlyDictionary<string, string>? headers = _headerFilters.Count > 0
            ? new Dictionary<string, string>(_headerFilters, StringComparer.OrdinalIgnoreCase).AsReadOnly()
            : null;
        HeaderMatchMode effectiveMatchMode = headers is null ? HeaderMatchMode.All : _headerMatchMode;

        return new PendingSubscriptionBinding(
            messageType,
            _routingKeyPattern,
            headers,
            effectiveMatchMode);
    }

    private void AddValidatedHeader(string key, string value)
    {
        IReadOnlyDictionary<string, string>? validated = RoutingKeyValidator.ValidateAndNormalizeHeaderFilters(
            [new KeyValuePair<string, string>(key, value)]);
        if (validated is null)
        {
            return;
        }

        if (!_headerFilters.TryAdd(key, value)
            && !string.Equals(_headerFilters[key], value, StringComparison.Ordinal))
        {
            throw new ServiceBrokerConfigurationException(
                $"Header filter '{key}' is declared more than once with conflicting values (header keys are case-insensitive).");
        }

        if (_headerFilters.Count > RoutingKeyValidator.MaxHeaderFilterCount)
        {
            throw new ServiceBrokerConfigurationException(
                $"A subscription binding cannot declare more than {RoutingKeyValidator.MaxHeaderFilterCount} header filters.");
        }
    }

    private static void ValidateHeaderMatchMode(HeaderMatchMode matchMode)
    {
        if (!Enum.IsDefined(matchMode))
        {
            throw new ServiceBrokerConfigurationException($"Header match mode '{matchMode}' is not supported.");
        }
    }
}
