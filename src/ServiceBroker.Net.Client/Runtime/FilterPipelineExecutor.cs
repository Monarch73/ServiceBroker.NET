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
        CancellationToken cancellationToken) =>
        ExecuteFiltersAsync<ISendFilter, SendContext>(
            serviceProvider,
            filterTypes,
            context,
            static (filter, ctx, next, ct) => filter.InvokeAsync(ctx, next, ct),
            terminal,
            cancellationToken);

    public static Task ExecutePublishFiltersAsync(
        IServiceProvider serviceProvider,
        IReadOnlyList<Type> filterTypes,
        SendContext context,
        Func<SendContext, CancellationToken, Task> terminal,
        CancellationToken cancellationToken) =>
        ExecuteFiltersAsync<IPublishFilter, SendContext>(
            serviceProvider,
            filterTypes,
            context,
            static (filter, ctx, next, ct) => filter.InvokeAsync(ctx, next, ct),
            terminal,
            cancellationToken);

    public static Task ExecuteConsumeFiltersAsync(
        IServiceProvider serviceProvider,
        IReadOnlyList<Type> filterTypes,
        ConsumeContext context,
        Func<ConsumeContext, CancellationToken, Task> terminal,
        CancellationToken cancellationToken) =>
        ExecuteFiltersAsync<IConsumeFilter, ConsumeContext>(
            serviceProvider,
            filterTypes,
            context,
            static (filter, ctx, next, ct) => filter.InvokeAsync(ctx, next, ct),
            terminal,
            cancellationToken);

    private static Task ExecuteFiltersAsync<TFilter, TContext>(
        IServiceProvider serviceProvider,
        IReadOnlyList<Type> filterTypes,
        TContext context,
        Func<TFilter, TContext, Func<TContext, CancellationToken, Task>, CancellationToken, Task> invokeFilter,
        Func<TContext, CancellationToken, Task> terminal,
        CancellationToken cancellationToken)
        where TFilter : class
    {
        if (filterTypes.Count == 0)
        {
            return terminal(context, cancellationToken);
        }

        Func<TContext, CancellationToken, Task> next = terminal;
        for (int i = filterTypes.Count - 1; i >= 0; i--)
        {
            var filter = (TFilter)serviceProvider.GetRequiredService(filterTypes[i]);
            Func<TContext, CancellationToken, Task> capturedNext = next;
            next = (ctx, ct) => invokeFilter(filter, ctx, capturedNext, ct);
        }

        return next(context, cancellationToken);
    }
}
