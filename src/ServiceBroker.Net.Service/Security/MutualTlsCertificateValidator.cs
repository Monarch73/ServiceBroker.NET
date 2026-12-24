using System.Security.Claims;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Service.Security;

/// <summary>
/// Validates mutual TLS client certificates against OS trust store, custom CA roots, or explicit
/// thumbprint-pinned self-signed certificates, then maps matching certificates to broker principals.
/// </summary>
internal sealed class MutualTlsCertificateValidator(
    IOptions<BrokerSecurityOptions> securityOptions,
    TimeProvider? timeProvider = null)
{
    private const string CommonNameOid = "2.5.4.3";
    private const string SubjectAlternativeNameOid = "2.5.29.17";
    private const string GenericChainFailure = "Client certificate validation failed.";
    private const string GenericMappingFailure = "Client certificate is not mapped to an authorized principal.";

    private readonly IOptions<BrokerSecurityOptions> _securityOptions =
        securityOptions ?? throw new ArgumentNullException(nameof(securityOptions));
    private readonly TimeProvider _timeProvider = timeProvider ?? TimeProvider.System;

    /// <summary>
    /// Validates <paramref name="certificate"/> and resolves its mapped <see cref="ClaimsPrincipal"/>.
    /// </summary>
    public bool TryValidate(
        X509Certificate2? certificate,
        out ClaimsPrincipal? principal,
        out string? failureReason)
    {
        principal = null;
        failureReason = null;

        if (certificate is null)
        {
            failureReason = GenericChainFailure;
            return false;
        }

        MutualTlsSecurityOptions? mutualTls = _securityOptions.Value.Grpc.MutualTls;
        if (mutualTls is null)
        {
            failureReason = GenericChainFailure;
            return false;
        }

        DateTime utcNow = _timeProvider.GetUtcNow().UtcDateTime;
        if (utcNow < certificate.NotBefore.ToUniversalTime() || utcNow > certificate.NotAfter.ToUniversalTime())
        {
            failureReason = GenericChainFailure;
            return false;
        }

        bool isSelfSigned = IsSelfSigned(certificate);
        X509Certificate2? issuerCertificate = null;
        bool requireExplicitThumbprint = false;

        if (isSelfSigned)
        {
            if (!mutualTls.AllowSelfSignedCertificates)
            {
                failureReason = GenericChainFailure;
                return false;
            }

            requireExplicitThumbprint = true;
            issuerCertificate = certificate;
        }
        else if (!TryValidateChain(certificate, mutualTls, utcNow, out issuerCertificate))
        {
            failureReason = GenericChainFailure;
            return false;
        }

        ClientCertificatePrincipalMapping? mapping = FindMatchingMapping(
            certificate,
            issuerCertificate,
            mutualTls.ClientCertificateMappings,
            requireExplicitThumbprint);
        if (mapping is null)
        {
            failureReason = GenericMappingFailure;
            return false;
        }

        principal = BuildPrincipal(mapping);
        return true;
    }

    private static bool TryValidateChain(
        X509Certificate2 certificate,
        MutualTlsSecurityOptions mutualTls,
        DateTime verificationTimeUtc,
        out X509Certificate2? issuerCertificate)
    {
        issuerCertificate = null;
        using var chain = new X509Chain();
        chain.ChainPolicy.RevocationMode = mutualTls.CheckCertificateRevocation
            ? X509RevocationMode.Online
            : X509RevocationMode.NoCheck;
        chain.ChainPolicy.RevocationFlag = X509RevocationFlag.ExcludeRoot;
        chain.ChainPolicy.VerificationTime = verificationTimeUtc.ToLocalTime();

        var loadedCaCerts = new List<X509Certificate2>();
        try
        {
            if (mutualTls.TrustedCaCertificatePaths.Count > 0)
            {
                chain.ChainPolicy.TrustMode = X509ChainTrustMode.CustomRootTrust;
                for (int i = 0; i < mutualTls.TrustedCaCertificatePaths.Count; i++)
                {
                    X509Certificate2 caCert = X509CertificateLoader.LoadCertificateFromFile(mutualTls.TrustedCaCertificatePaths[i]);
                    loadedCaCerts.Add(caCert);
                    chain.ChainPolicy.CustomTrustStore.Add(caCert);
                }
            }

            if (!chain.Build(certificate))
            {
                return false;
            }

            if (chain.ChainElements.Count > 1)
            {
                X509Certificate2 chainIssuer = chain.ChainElements[1].Certificate;
                issuerCertificate = X509CertificateLoader.LoadCertificate(chainIssuer.RawData);
            }

            return true;
        }
        catch (CryptographicException)
        {
            return false;
        }
        finally
        {
            for (int i = 0; i < loadedCaCerts.Count; i++)
            {
                loadedCaCerts[i].Dispose();
            }
        }
    }

    private static ClientCertificatePrincipalMapping? FindMatchingMapping(
        X509Certificate2 certificate,
        X509Certificate2? issuerCertificate,
        List<ClientCertificatePrincipalMapping> mappings,
        bool requireExplicitThumbprint)
    {
        try
        {
            string certSha1 = certificate.GetCertHashString(HashAlgorithmName.SHA1);
            string certSha256 = certificate.GetCertHashString(HashAlgorithmName.SHA256);
            string? issuerSha1 = issuerCertificate?.GetCertHashString(HashAlgorithmName.SHA1);
            string? issuerSha256 = issuerCertificate?.GetCertHashString(HashAlgorithmName.SHA256);
            IReadOnlyList<string> commonNames = ExtractSubjectCommonNames(certificate);
            IReadOnlyList<string> sanDnsNames = ExtractSanDnsNames(certificate);

            for (int i = 0; i < mappings.Count; i++)
            {
                ClientCertificatePrincipalMapping mapping = mappings[i];
                if (!mapping.Enabled)
                {
                    continue;
                }

                bool hasThumbprint = !string.IsNullOrWhiteSpace(mapping.Thumbprint);
                bool hasCommonName = !string.IsNullOrWhiteSpace(mapping.SubjectCommonName);
                bool hasSanDns = !string.IsNullOrWhiteSpace(mapping.SanDnsName);

                if (!hasThumbprint && !hasCommonName && !hasSanDns)
                {
                    continue;
                }

                if (requireExplicitThumbprint && !hasThumbprint)
                {
                    continue;
                }

                if (hasThumbprint && !ThumbprintMatches(mapping.Thumbprint!, certSha1, certSha256))
                {
                    continue;
                }

                if (hasCommonName && !commonNames.Any(cn => string.Equals(cn, mapping.SubjectCommonName, StringComparison.OrdinalIgnoreCase)))
                {
                    continue;
                }

                if (hasSanDns && !sanDnsNames.Any(dns => string.Equals(dns, mapping.SanDnsName, StringComparison.OrdinalIgnoreCase)))
                {
                    continue;
                }

                if (!string.IsNullOrWhiteSpace(mapping.IssuerThumbprint)
                    && (issuerSha1 is null || issuerSha256 is null || !ThumbprintMatches(mapping.IssuerThumbprint, issuerSha1, issuerSha256)))
                {
                    continue;
                }

                return mapping;
            }

            return null;
        }
        finally
        {
            if (issuerCertificate is not null && !ReferenceEquals(issuerCertificate, certificate))
            {
                issuerCertificate.Dispose();
            }
        }
    }

    private static ClaimsPrincipal BuildPrincipal(ClientCertificatePrincipalMapping mapping)
    {
        var claims = new List<Claim>(mapping.Roles.Count + 2)
        {
            new(ClaimTypes.NameIdentifier, mapping.Principal),
            new(ClaimTypes.Name, mapping.Principal),
        };

        for (int i = 0; i < mapping.Roles.Count; i++)
        {
            string role = mapping.Roles[i];
            if (!string.IsNullOrWhiteSpace(role))
            {
                claims.Add(new Claim(ClaimTypes.Role, role.Trim()));
            }
        }

        var identity = new ClaimsIdentity(claims, BrokerSecuritySchemes.GrpcCertificate);
        return new ClaimsPrincipal(identity);
    }

    private static bool IsSelfSigned(X509Certificate2 certificate) =>
        certificate.SubjectName.RawData.AsSpan().SequenceEqual(certificate.IssuerName.RawData);

    private static bool ThumbprintMatches(string expectedThumbprint, string sha1Hex, string sha256Hex)
    {
        string normalized = NormalizeHex(expectedThumbprint);
        if (normalized.Length == 0)
        {
            return false;
        }

        return string.Equals(normalized, sha1Hex, StringComparison.OrdinalIgnoreCase)
            || string.Equals(normalized, sha256Hex, StringComparison.OrdinalIgnoreCase);
    }

    private static string NormalizeHex(string value)
    {
        var chars = new char[value.Length];
        int length = 0;
        for (int i = 0; i < value.Length; i++)
        {
            char c = value[i];
            if (c is not ' ' and not ':' and not '-')
            {
                chars[length++] = c;
            }
        }

        return new string(chars, 0, length);
    }

    private static List<string> ExtractSubjectCommonNames(X509Certificate2 certificate)
    {
        var values = new List<string>();
        foreach (X500RelativeDistinguishedName rdn in certificate.SubjectName.EnumerateRelativeDistinguishedNames())
        {
            if (string.Equals(rdn.GetSingleElementType().Value, CommonNameOid, StringComparison.Ordinal))
            {
                string? value = rdn.GetSingleElementValue();
                if (!string.IsNullOrWhiteSpace(value))
                {
                    values.Add(value);
                }
            }
        }

        return values;
    }

    private static List<string> ExtractSanDnsNames(X509Certificate2 certificate)
    {
        var dnsNames = new List<string>();
        foreach (X509Extension extension in certificate.Extensions)
        {
            if (!string.Equals(extension.Oid?.Value, SubjectAlternativeNameOid, StringComparison.Ordinal))
            {
                continue;
            }

            if (extension is X509SubjectAlternativeNameExtension sanExtension)
            {
                foreach (string dnsName in sanExtension.EnumerateDnsNames())
                {
                    if (!string.IsNullOrWhiteSpace(dnsName))
                    {
                        dnsNames.Add(dnsName);
                    }
                }
            }
        }

        return dnsNames;
    }
}
