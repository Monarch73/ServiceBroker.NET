using System.Diagnostics.CodeAnalysis;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Middleware filter intercepting outgoing point-to-point send operations (<c>FR-019</c>).
/// </summary>
public interface ISendFilter
{
    /// <summary>
    /// Invokes the filter around <paramref name="next"/>.
    /// </summary>
    [SuppressMessage("Naming", "CA1716:Identifiers should not match keywords", Justification = "Idiomatic middleware delegate parameter name mandated by SPEC-06.")]
    Task InvokeAsync(
        SendContext context,
        Func<SendContext, CancellationToken, Task> next,
        CancellationToken cancellationToken = default);
}
