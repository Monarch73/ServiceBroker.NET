using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Client.Extensibility;

/// <summary>
/// Scoped ambient accessor exposing the active consume context, endpoint name, and outgoing sink override
/// for transactional consumer inbox middleware.
/// </summary>
public interface IBrokerConsumeOutgoingScope
{
    /// <summary>
    /// Gets the currently active outgoing sink override, or <see langword="null"/> when downstream
    /// sends and publishes should use the default broker atomic buffer.
    /// </summary>
    IBrokerOutgoingSink? CurrentSink { get; }

    /// <summary>
    /// Gets the currently active <see cref="ConsumeContext"/>, or <see langword="null"/> outside a consume scope.
    /// </summary>
    ConsumeContext? CurrentConsumeContext { get; }

    /// <summary>
    /// Gets the name of the receive endpoint currently dispatching a message, or <see langword="null"/> outside a consume scope.
    /// </summary>
    string? CurrentEndpointName { get; }

    /// <summary>
    /// Temporarily replaces <see cref="CurrentSink"/> for the lifetime of the returned <see cref="IDisposable"/> scope,
    /// supporting nested push/pop restoration.
    /// </summary>
    /// <param name="sink">The outgoing sink to activate.</param>
    /// <returns>A disposable token restoring the previous sink on disposal.</returns>
    IDisposable PushSink(IBrokerOutgoingSink sink);

    /// <summary>
    /// Discards any buffered outgoing sends, publishes, scheduled messages, and responses accumulated
    /// on the current consume attempt. Safe no-op outside a consume scope.
    /// </summary>
    void ClearBufferedOutgoing();
}
