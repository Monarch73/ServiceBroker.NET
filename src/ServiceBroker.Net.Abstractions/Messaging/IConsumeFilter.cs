using System.Diagnostics.CodeAnalysis;

namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Middleware filter intercepting incoming message consumption inside the per-message DI scope (<c>FR-019</c>).
/// </summary>
public interface IConsumeFilter
{
    /// <summary>
    /// Invokes the filter around <paramref name="next"/>.
    /// </summary>
    [SuppressMessage("Naming", "CA1716:Identifiers should not match keywords", Justification = "Idiomatic middleware delegate parameter name mandated by SPEC-06.")]
    Task InvokeAsync(
        ConsumeContext context,
        Func<ConsumeContext, CancellationToken, Task> next,
        CancellationToken cancellationToken = default);
}
