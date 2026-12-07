using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Scoped ambient accessor storing the active <see cref="ConsumeContext"/> inside a per-message <see cref="AsyncServiceScope"/>
/// so scoped <see cref="ISendEndpointProvider"/> and <see cref="IPublishEndpoint"/> automatically inherit correlation and atomic buffering (<c>SPEC-06</c> Section 3.3).
/// </summary>
internal sealed class ConsumeContextAccessor
{
    public ConsumeContext? Current { get; set; }
}
