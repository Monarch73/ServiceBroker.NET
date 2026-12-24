using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.AspNetCore.Server.Kestrel.Https;
using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Configures HTTPS TLS/mTLS strictly on the gRPC data-plane Kestrel listener without affecting
/// the HTTP control-plane listener.
/// </summary>
internal static class GrpcKestrelTlsConfigurator
{
    /// <summary>
    /// Applies TLS (and mutual TLS client certificate enforcement when <see cref="GrpcSecurityOptions.Mode"/>
    /// is <see cref="GrpcAuthMode.MutualTls"/>) to <paramref name="listenOptions"/>.
    /// </summary>
    public static void Configure(ListenOptions listenOptions, GrpcSecurityOptions securityOptions)
    {
        ArgumentNullException.ThrowIfNull(listenOptions);
        ArgumentNullException.ThrowIfNull(securityOptions);

        GrpcTlsOptions? tls = securityOptions.Tls;
        if (tls is null || string.IsNullOrWhiteSpace(tls.CertificatePath))
        {
            return;
        }

        X509Certificate2 serverCertificate = LoadServerCertificate(tls);
        listenOptions.UseHttps(httpsOptions =>
        {
            httpsOptions.ServerCertificate = serverCertificate;

            if (securityOptions.Mode == GrpcAuthMode.MutualTls)
            {
                // Reject cert-less clients at TLS handshake while deferring full chain/mapping validation
                // to GrpcCertificateOptionsConfigurator + MutualTlsCertificateValidator for auditable gRPC Unauthenticated.
                httpsOptions.ClientCertificateMode = ClientCertificateMode.RequireCertificate;
                httpsOptions.CheckCertificateRevocation = false;
                httpsOptions.ClientCertificateValidation = static (_, _, _) => true;
            }
        });
    }

    internal static X509Certificate2 LoadServerCertificate(GrpcTlsOptions tls)
    {
        ArgumentNullException.ThrowIfNull(tls);
        ArgumentException.ThrowIfNullOrWhiteSpace(tls.CertificatePath);

        if (!string.IsNullOrWhiteSpace(tls.CertificateKeyPath))
        {
            if (OperatingSystem.IsWindows())
            {
                using X509Certificate2 pemCertificate = X509Certificate2.CreateFromPemFile(
                    tls.CertificatePath,
                    tls.CertificateKeyPath);
                byte[] pkcs12Bytes = pemCertificate.Export(X509ContentType.Pkcs12);
                try
                {
                    return X509CertificateLoader.LoadPkcs12(
                        pkcs12Bytes,
                        password: null,
                        X509KeyStorageFlags.Exportable);
                }
                finally
                {
                    CryptographicOperations.ZeroMemory(pkcs12Bytes);
                }
            }

            return X509Certificate2.CreateFromPemFile(tls.CertificatePath, tls.CertificateKeyPath);
        }

        return X509CertificateLoader.LoadPkcs12FromFile(
            tls.CertificatePath,
            tls.CertificatePassword,
            X509KeyStorageFlags.DefaultKeySet);
    }
}
