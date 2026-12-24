namespace ServiceBroker.Net.Service.Configuration;

/// <summary>
/// Server TLS certificate options applied strictly to the gRPC data-plane listener.
/// </summary>
public sealed class GrpcTlsOptions
{
    /// <summary>
    /// Gets or sets the filesystem path to the server certificate (PFX/PKCS#12 or PEM).
    /// </summary>
    public string? CertificatePath { get; set; }

    /// <summary>
    /// Gets or sets the optional password for decrypting a password-protected certificate file.
    /// </summary>
    public string? CertificatePassword { get; set; }

    /// <summary>
    /// Gets or sets the optional filesystem path to the private key file when <see cref="CertificatePath"/> is a PEM certificate.
    /// </summary>
    public string? CertificateKeyPath { get; set; }
}
