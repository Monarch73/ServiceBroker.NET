using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.TestBench.Models;

namespace ServiceBroker.Net.TestBench.Services;

/// <summary>
/// Minimal low-overhead consumer that records incoming <see cref="BenchmarkMessage"/> timestamps into <see cref="BenchmarkRunState"/>.
/// </summary>
internal sealed class BenchmarkMessageConsumer(BenchmarkRunState state) : IConsumer<BenchmarkMessage>
{
    /// <inheritdoc />
    public Task ConsumeAsync(ConsumeContext<BenchmarkMessage> context, CancellationToken cancellationToken = default)
    {
        state.RecordMessage(context.Message);
        return Task.CompletedTask;
    }
}
