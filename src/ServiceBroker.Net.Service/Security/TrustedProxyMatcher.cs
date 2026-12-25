using System.Net;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Matches raw TCP peer IP addresses against the configured trusted reverse-proxy IP and CIDR allowlists.
/// IPv4-mapped IPv6 addresses are normalized via <see cref="IPAddress.MapToIPv4"/> before comparison.
/// </summary>
internal sealed class TrustedProxyMatcher
{
    private readonly HashSet<IPAddress> _trustedProxies;
    private readonly List<IPNetwork> _trustedNetworks;

    public TrustedProxyMatcher(IOptions<BrokerSecurityOptions> securityOptions)
    {
        ArgumentNullException.ThrowIfNull(securityOptions);

        ForwardedHeadersSecurityOptions? forwarded = securityOptions.Value.Management.ForwardedHeaders;
        _trustedProxies = [];
        _trustedNetworks = [];

        if (forwarded is null)
        {
            return;
        }

        foreach (string proxy in forwarded.TrustedProxies)
        {
            if (IPAddress.TryParse(proxy, out IPAddress? parsed))
            {
                _trustedProxies.Add(Normalize(parsed));
            }
        }

        foreach (string network in forwarded.TrustedNetworks)
        {
            if (IPNetwork.TryParse(network, out IPNetwork parsed) && parsed.PrefixLength > 0)
            {
                _trustedNetworks.Add(parsed);
            }
        }
    }

    public bool IsTrusted(IPAddress? remoteIpAddress)
    {
        if (remoteIpAddress is null)
        {
            return false;
        }

        if (_trustedProxies.Count == 0 && _trustedNetworks.Count == 0)
        {
            return false;
        }

        IPAddress normalized = Normalize(remoteIpAddress);
        if (_trustedProxies.Contains(normalized))
        {
            return true;
        }

        for (int i = 0; i < _trustedNetworks.Count; i++)
        {
            IPNetwork network = _trustedNetworks[i];
            if (network.Contains(normalized) || network.Contains(remoteIpAddress))
            {
                return true;
            }
        }

        return false;
    }

    private static IPAddress Normalize(IPAddress address) =>
        address.IsIPv4MappedToIPv6 ? address.MapToIPv4() : address;
}
