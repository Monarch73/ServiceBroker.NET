using System.Diagnostics.CodeAnalysis;

namespace ServiceBroker.Net.Messaging;

/// <summary>
/// Typed consume context exposing the deserialized <typeparamref name="TMessage"/> payload.
/// </summary>
/// <typeparam name="TMessage">The deserialized payload contract type.</typeparam>
[SuppressMessage("Naming", "CA1715:Identifiers should have correct prefix", Justification = "MassTransit-inspired public interface name mandated by SPEC-06.")]
[SuppressMessage("Style", "IDE1006:Naming Styles", Justification = "MassTransit-inspired public interface name mandated by SPEC-06.")]
public interface ConsumeContext<out TMessage> : ConsumeContext
    where TMessage : class
{
    /// <summary>
    /// Gets the deserialized domain message payload.
    /// </summary>
    TMessage Message { get; }
}
