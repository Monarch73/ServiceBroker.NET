namespace ServiceBroker.Net.Service.Configuration;

/// <summary>
/// Mutual TLS client certificate validation and principal mapping options for the gRPC data-plane listener.
/// </summary>
public sealed class MutualTlsSecurityOptions
{
    /// <summary>
    /// Gets or sets optional filesystem paths to custom trusted CA certificates used during client chain validation.
    /// </summary>
    public List<string> TrustedCaCertificatePaths { get; set; } = [];

    /// <summary>
    /// Gets or sets whether self-signed client certificates pinned by thumbprint mapping are accepted (default <see langword="false"/>).
    /// </summary>
    public bool AllowSelfSignedCertificates { get; set; }

    /// <summary>
    /// Gets or sets whether certificate revocation checking is performed during chain validation (default <see langword="true"/>).
    /// </summary>
    public bool CheckCertificateRevocation { get; set; } = true;

    /// <summary>
    /// Gets or sets the mappings from validated client certificate attributes to logical broker principals.
    /// </summary>
    public List<ClientCertificatePrincipalMapping> ClientCertificateMappings { get; set; } = [];
}
