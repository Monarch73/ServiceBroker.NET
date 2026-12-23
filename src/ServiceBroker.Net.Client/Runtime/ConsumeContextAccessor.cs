using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Scoped ambient accessor storing the active <see cref="ConsumeContext"/> inside a per-message <see cref="AsyncServiceScope"/>
/// so scoped <see cref="ISendEndpointProvider"/> and <see cref="IPublishEndpoint"/> automatically inherit correlation and atomic buffering (<c>SPEC-06</c> Section 3.3).
/// </summary>
internal sealed class ConsumeContextAccessor : IBrokerConsumeOutgoingScope
{
    public ConsumeContext? Current { get; set; }

    public IBrokerOutgoingSink? CurrentSink { get; private set; }

    public ConsumeContext? CurrentConsumeContext => Current;

    public string? CurrentEndpointName { get; set; }

    public IDisposable PushSink(IBrokerOutgoingSink sink)
    {
        ArgumentNullException.ThrowIfNull(sink);
        IBrokerOutgoingSink? previous = CurrentSink;
        CurrentSink = sink;
        return new SinkScope(this, previous);
    }

    private sealed class SinkScope(ConsumeContextAccessor accessor, IBrokerOutgoingSink? previous) : IDisposable
    {
        private ConsumeContextAccessor? _accessor = accessor;

        public void Dispose()
        {
            Interlocked.Exchange(ref _accessor, null)?.CurrentSink = previous;
        }
    }
}
