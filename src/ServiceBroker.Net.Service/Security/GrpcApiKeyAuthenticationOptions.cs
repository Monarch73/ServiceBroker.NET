using Microsoft.AspNetCore.Authentication;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Authentication scheme options for <see cref="GrpcApiKeyAuthenticationHandler"/>.
/// </summary>
internal sealed class GrpcApiKeyAuthenticationOptions : AuthenticationSchemeOptions;
