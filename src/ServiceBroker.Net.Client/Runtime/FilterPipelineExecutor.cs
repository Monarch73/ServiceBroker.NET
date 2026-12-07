using Microsoft.Extensions.DependencyInjection;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Composes and executes <see cref="IConsumeFilter"/>, <see cref="ISendFilter"/>, and <see cref="IPublishFilter"/> chains in strict FIFO registration order (<c>FR-019</c>).
/// </summary>
internal static class FilterPipelineExecutor
{
    public static Task ExecuteSendFiltersAsync(
        IServiceProvider serviceProvider,
        IReadOnlyList<Type> filterTypes,
        SendContext context,
        Func<SendContext, CancellationToken, Task> terminal,
        CancellationToken cancellationToken)
    {
        if (filterTypes.Count == 0)
        {
            return terminal(context, cancellationToken);
        }

        Func<SendContext, CancellationToken, Task> next = terminal;
        for (int i = filterTypes.Count - 1; i >= 0; i--)
        {
            var filter = (ISendFilter)serviceProvider.GetRequiredService(filterTypes[i]);
            Func<SendContext, CancellationToken, Task> capturedNext = next;
            next = (ctx, ct) => filter.InvokeAsync(ctx, capturedNext, ct);
        }

        return next(context, cancellationToken);
    }

    public static Task ExecutePublishFiltersAsync(
        IServiceProvider serviceProvider,
        IReadOnlyList<Type> filterTypes,
        SendContext context,
        Func<SendContext, CancellationToken, Task> terminal,
        CancellationToken cancellationToken)
    {
        if (filterTypes.Count == 0)
        {
            return terminal(context, cancellationToken);
        }

        Func<SendContext, CancellationToken, Task> next = terminal;
        for (int i = filterTypes.Count - 1; i >= 0; i--)
        {
            var filter = (IPublishFilter)serviceProvider.GetRequiredService(filterTypes[i]);
            Func<SendContext, CancellationToken, Task> capturedNext = next;
            next = (ctx, ct) => filter.InvokeAsync(ctx, capturedNext, ct);
        }

        return next(context, cancellationToken);
    }

    public static Task ExecuteConsumeFiltersAsync(
        IServiceProvider serviceProvider,
        IReadOnlyList<Type> filterTypes,
        ConsumeContext context,
        Func<ConsumeContext, CancellationToken, Task> terminal,
        CancellationToken cancellationToken)
    {
        if (filterTypes.Count == 0)
        {
            return terminal(context, cancellationToken);
        }

        Func<ConsumeContext, CancellationToken, Task> next = terminal;
        for (int i = filterTypes.Count - 1; i >= 0; i--)
        {
            var filter = (IConsumeFilter)serviceProvider.GetRequiredService(filterTypes[i]);
            Func<ConsumeContext, CancellationToken, Task> capturedNext = next;
            next = (ctx, ct) => filter.InvokeAsync(ctx, capturedNext, ct);
        }

        return next(context, cancellationToken);
    }
}
