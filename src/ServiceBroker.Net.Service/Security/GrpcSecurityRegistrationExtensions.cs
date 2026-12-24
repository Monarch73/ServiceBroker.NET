using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Authentication.Certificate;
using Microsoft.AspNetCore.Authentication.JwtBearer;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Dependency injection registration helpers for gRPC data-plane authentication and ACL services.
/// </summary>
internal static class GrpcSecurityRegistrationExtensions
{
    /// <summary>
    /// Registers gRPC authorization services, named auth option configurators, startup warning service,
    /// and strictly only the active gRPC authentication scheme without setting global default challenge schemes or fallback policies.
    /// </summary>
    public static IServiceCollection AddServiceBrokerGrpcSecurity(
        this IServiceCollection services,
        GrpcAuthMode mode)
    {
        ArgumentNullException.ThrowIfNull(services);

        services.TryAddSingleton<IEndpointAclEvaluator, EndpointAclEvaluator>();
        services.TryAddSingleton<IBrokerAuthorizer, BrokerAuthorizer>();
        services.TryAddSingleton<BrokerPrincipalResolver>();
        services.TryAddSingleton<MutualTlsCertificateValidator>();
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IConfigureOptions<JwtBearerOptions>, GrpcJwtBearerOptionsConfigurator>());
        services.TryAddEnumerable(ServiceDescriptor.Singleton<IConfigureOptions<CertificateAuthenticationOptions>, GrpcCertificateOptionsConfigurator>());
        services.AddHostedService<GrpcSecurityStartupHostedService>();

        if (mode != GrpcAuthMode.None)
        {
            AuthenticationBuilder authBuilder = services.AddAuthentication();
            switch (mode)
            {
                case GrpcAuthMode.ApiKey:
                    authBuilder.AddScheme<GrpcApiKeyAuthenticationOptions, GrpcApiKeyAuthenticationHandler>(
                        BrokerSecuritySchemes.GrpcApiKey,
                        configureOptions: null);
                    break;

                case GrpcAuthMode.JwtBearer:
                    authBuilder.AddJwtBearer(BrokerSecuritySchemes.GrpcJwtBearer);
                    break;

                case GrpcAuthMode.MutualTls:
                    authBuilder.AddCertificate(BrokerSecuritySchemes.GrpcCertificate);
                    break;
            }
        }

        return services;
    }
}
