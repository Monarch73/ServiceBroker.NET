namespace ServiceBroker.Net.Service.Configuration;

/// <summary>
/// Maps a validated mutual TLS client certificate to a logical broker principal and optional roles.
/// At least one selector (<see cref="Thumbprint"/>, <see cref="SubjectCommonName"/>, or <see cref="SanDnsName"/>) must be configured.
/// </summary>
public sealed class ClientCertificatePrincipalMapping
{
    /// <summary>
    /// Gets or sets the logical principal identifier assigned when a client certificate matches this mapping.
    /// </summary>
    public string Principal { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets an optional SHA-1 or SHA-256 certificate thumbprint selector (hexadecimal).
    /// </summary>
    public string? Thumbprint { get; set; }

    /// <summary>
    /// Gets or sets an optional certificate subject common name (<c>CN</c>) selector.
    /// </summary>
    public string? SubjectCommonName { get; set; }

    /// <summary>
    /// Gets or sets an optional Subject Alternative Name (SAN) DNS entry selector.
    /// </summary>
    public string? SanDnsName { get; set; }

    /// <summary>
    /// Gets or sets an optional issuing CA certificate thumbprint constraint.
    /// </summary>
    public string? IssuerThumbprint { get; set; }

    /// <summary>
    /// Gets or sets the roles granted to the authenticated principal.
    /// </summary>
    public List<string> Roles { get; set; } = [];

    /// <summary>
    /// Gets or sets whether this mapping is active and permitted to authenticate (default <see langword="true"/>).
    /// </summary>
    public bool Enabled { get; set; } = true;
}
