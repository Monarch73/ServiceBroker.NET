namespace ServiceBroker.Net.Service.Configuration;

/// <summary>
/// Defines a SHA-256 hashed API key credential bound to a broker principal and optional roles.
/// Shared across gRPC data-plane and management API authentication configurations.
/// </summary>
public sealed class ApiKeyCredentialOptions
{
    /// <summary>
    /// Gets or sets the logical principal identifier assigned when this API key authenticates successfully.
    /// </summary>
    public string Principal { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the 64-character hexadecimal SHA-256 digest of the UTF-8 API key bytes.
    /// Plaintext API keys are never stored in configuration.
    /// </summary>
    public string KeySha256 { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the roles granted to the authenticated principal.
    /// </summary>
    public List<string> Roles { get; set; } = [];

    /// <summary>
    /// Gets or sets whether this credential is currently active and permitted to authenticate (default <see langword="true"/>).
    /// </summary>
    public bool Enabled { get; set; } = true;
}
