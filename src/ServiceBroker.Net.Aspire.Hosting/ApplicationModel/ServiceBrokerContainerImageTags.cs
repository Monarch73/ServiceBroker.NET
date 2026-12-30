namespace Aspire.Hosting.ApplicationModel;

/// <summary>
/// Default container image coordinates for <c>ServiceBroker.Net.Service</c>.
/// </summary>
public static class ServiceBrokerContainerImageTags
{
    /// <summary>
    /// Default container registry host hosting official ServiceBroker.NET images.
    /// </summary>
    public const string Registry = "ghcr.io";

    /// <summary>
    /// Default container image repository path within <see cref="Registry"/>.
    /// </summary>
    public const string Image = "monarch73/servicebroker.net";

    /// <summary>
    /// Default container image tag matching the current release of <c>ServiceBroker.Net.Service</c>.
    /// </summary>
    public const string DefaultTag = "8.0.0";
}
