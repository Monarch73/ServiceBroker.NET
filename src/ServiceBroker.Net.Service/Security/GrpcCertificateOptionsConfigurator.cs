using System.Security.Claims;
using System.Security.Cryptography.X509Certificates;
using Microsoft.AspNetCore.Authentication.Certificate;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Configures only the named <see cref="BrokerSecuritySchemes.GrpcCertificate"/> scheme
/// and delegates full validation and principal mapping to <see cref="MutualTlsCertificateValidator"/>.
/// </summary>
internal sealed class GrpcCertificateOptionsConfigurator(
    IOptions<BrokerSecurityOptions> securityOptions,
    MutualTlsCertificateValidator certificateValidator)
    : IConfigureNamedOptions<CertificateAuthenticationOptions>
{
    private readonly IOptions<BrokerSecurityOptions> _securityOptions =
        securityOptions ?? throw new ArgumentNullException(nameof(securityOptions));
    private readonly MutualTlsCertificateValidator _certificateValidator =
        certificateValidator ?? throw new ArgumentNullException(nameof(certificateValidator));

    public void Configure(CertificateAuthenticationOptions options) => Configure(Options.DefaultName, options);

    public void Configure(string? name, CertificateAuthenticationOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);

        if (!string.Equals(name, BrokerSecuritySchemes.GrpcCertificate, StringComparison.Ordinal))
        {
            return;
        }

        MutualTlsSecurityOptions? mutualTls = _securityOptions.Value.Grpc.MutualTls;
        if (mutualTls is not null)
        {
            options.AllowedCertificateTypes = mutualTls.AllowSelfSignedCertificates
                ? CertificateTypes.All
                : CertificateTypes.Chained;
            options.RevocationMode = mutualTls.CheckCertificateRevocation
                ? X509RevocationMode.Online
                : X509RevocationMode.NoCheck;
            options.ValidateCertificateUse = true;
            options.ValidateValidityPeriod = true;

            if (mutualTls.TrustedCaCertificatePaths.Count > 0)
            {
                options.ChainTrustValidationMode = X509ChainTrustMode.CustomRootTrust;
                for (int i = 0; i < mutualTls.TrustedCaCertificatePaths.Count; i++)
                {
                    options.CustomTrustStore.Add(
                        X509CertificateLoader.LoadCertificateFromFile(mutualTls.TrustedCaCertificatePaths[i]));
                }
            }
        }

        options.Events = new CertificateAuthenticationEvents
        {
            OnCertificateValidated = context =>
            {
                if (_certificateValidator.TryValidate(
                        context.ClientCertificate,
                        out ClaimsPrincipal? principal,
                        out string? failureReason)
                    && principal is not null)
                {
                    context.Principal = principal;
                    context.Success();
                }
                else
                {
                    context.Fail(failureReason ?? "Client certificate validation failed.");
                }

                return Task.CompletedTask;
            },
        };
    }
}
