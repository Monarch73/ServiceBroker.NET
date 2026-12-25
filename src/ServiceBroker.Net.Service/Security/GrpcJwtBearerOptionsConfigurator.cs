using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Configures only the named <see cref="BrokerSecuritySchemes.GrpcJwtBearer"/> scheme
/// from <see cref="BrokerSecurityOptions"/> without using <c>BuildServiceProvider()</c>.
/// </summary>
internal sealed class GrpcJwtBearerOptionsConfigurator(IOptions<BrokerSecurityOptions> securityOptions)
    : IConfigureNamedOptions<JwtBearerOptions>
{
    private readonly IOptions<BrokerSecurityOptions> _securityOptions =
        securityOptions ?? throw new ArgumentNullException(nameof(securityOptions));

    public void Configure(JwtBearerOptions options) => Configure(Options.DefaultName, options);

    public void Configure(string? name, JwtBearerOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        if (!string.Equals(name, BrokerSecuritySchemes.GrpcJwtBearer, StringComparison.Ordinal))
        {
            return;
        }

        JwtBearerSecurityOptions? jwt = _securityOptions.Value.Grpc.JwtBearer;
        if (jwt is null)
        {
            return;
        }

        JwtBearerOptionsHelper.Apply(options, jwt, BrokerSecuritySchemes.GrpcJwtBearer);
    }
}
