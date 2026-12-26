using Aspire.Hosting.ApplicationModel;

namespace Aspire.Hosting.Internal;

/// <summary>
/// Tracks sequential configuration indices for API key credentials and ACL policies attached to a <see cref="ServiceBrokerResource"/>.
/// </summary>
internal sealed class ServiceBrokerApiKeyConfigurationState : IResourceAnnotation
{
    private int _nextApiKeyIndex;
    private int _nextPolicyIndex;

    /// <summary>
    /// Allocates the next zero-based <c>ServiceBroker:Security:Grpc:ApiKeys</c> configuration index.
    /// </summary>
    public int AllocateApiKeyIndex() => _nextApiKeyIndex++;

    /// <summary>
    /// Allocates the next zero-based <c>ServiceBroker:Security:Grpc:Policies</c> configuration index.
    /// </summary>
    public int AllocatePolicyIndex() => _nextPolicyIndex++;
}
