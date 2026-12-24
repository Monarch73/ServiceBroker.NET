using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.Extensions.Options;
using Microsoft.IdentityModel.Tokens;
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

        options.Authority = string.IsNullOrWhiteSpace(jwt.Authority) ? null : jwt.Authority;
        if (!string.IsNullOrWhiteSpace(jwt.MetadataAddress))
        {
            options.MetadataAddress = jwt.MetadataAddress;
        }

        options.Audience = jwt.Audience;
        options.RequireHttpsMetadata = jwt.RequireHttpsMetadata;
        options.MapInboundClaims = false;

        options.TokenValidationParameters = new TokenValidationParameters
        {
            ValidateIssuer = true,
            ValidIssuers = jwt.ValidIssuers.Count > 0 ? jwt.ValidIssuers : null,
            ValidateAudience = true,
            ValidAudience = jwt.Audience,
            ValidateLifetime = true,
            ValidateIssuerSigningKey = true,
            RoleClaimType = !string.IsNullOrWhiteSpace(jwt.RoleClaimType)
                ? jwt.RoleClaimType
                : ServiceBrokerServiceDefaults.DefaultJwtRoleClaimType,
            NameClaimType = jwt.PrincipalClaimTypes.Count > 0
                ? jwt.PrincipalClaimTypes[0]
                : ServiceBrokerServiceDefaults.DefaultJwtPrincipalClaimTypes[0],
        };
    }
}
