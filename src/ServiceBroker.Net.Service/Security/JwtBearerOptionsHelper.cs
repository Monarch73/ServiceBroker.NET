using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.IdentityModel.Tokens;
using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Shared helper applying <see cref="JwtBearerSecurityOptions"/> to a named <see cref="JwtBearerOptions"/> instance.
/// Reused by both the gRPC data-plane and Management API JWT bearer configurators.
/// </summary>
internal static class JwtBearerOptionsHelper
{
    public static void Apply(JwtBearerOptions options, JwtBearerSecurityOptions jwt, string? authenticationType = null)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(jwt);

        options.Authority = string.IsNullOrWhiteSpace(jwt.Authority) ? null : jwt.Authority;
        if (!string.IsNullOrWhiteSpace(jwt.MetadataAddress))
        {
            options.MetadataAddress = jwt.MetadataAddress;
        }

        options.Audience = jwt.Audience;
        options.RequireHttpsMetadata = jwt.RequireHttpsMetadata;
        options.MapInboundClaims = false;

        var validationParameters = new TokenValidationParameters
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

        if (!string.IsNullOrWhiteSpace(authenticationType))
        {
            validationParameters.AuthenticationType = authenticationType;
        }

        options.TokenValidationParameters = validationParameters;
    }
}
