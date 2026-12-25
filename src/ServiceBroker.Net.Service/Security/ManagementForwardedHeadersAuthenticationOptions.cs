using Microsoft.AspNetCore.Authentication;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Options placeholder for the <see cref="BrokerSecuritySchemes.ManagementForwardedHeaders"/> authentication scheme.
/// Trusted proxy and header settings are read dynamically from <see cref="Configuration.BrokerSecurityOptions"/>.
/// </summary>
internal sealed class ManagementForwardedHeadersAuthenticationOptions : AuthenticationSchemeOptions;
