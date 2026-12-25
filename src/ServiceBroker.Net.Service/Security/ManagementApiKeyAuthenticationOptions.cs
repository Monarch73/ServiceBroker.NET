using Microsoft.AspNetCore.Authentication;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Options placeholder for the <see cref="BrokerSecuritySchemes.ManagementApiKey"/> authentication scheme.
/// Credential entries are read dynamically from <see cref="Configuration.BrokerSecurityOptions"/>.
/// </summary>
internal sealed class ManagementApiKeyAuthenticationOptions : AuthenticationSchemeOptions;
