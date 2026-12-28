using System.Collections.Frozen;
using ServiceBroker.Net.Client.Extensibility;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Client.Runtime;

/// <summary>
/// Concrete <see cref="ConsumeContext{TMessage}"/> for <see cref="Batch{TMessage}"/> consumers.
/// Buffers batch-level downstream sends/publishes/schedules onto the last item's <see cref="AtomicOutgoingBuffer"/>
/// so they commit atomically after items <c>0..N-2</c> settle, and rejects <c>RespondAsync</c>.
/// </summary>
internal sealed class ClientBatchConsumeContext<TMessage> : ConsumeContext<Batch<TMessage>>, IAlternateHopProvider
    where TMessage : class
{
    private static readonly IReadOnlyDictionary<string, string> EmptyHeaders = FrozenDictionary<string, string>.Empty;

    private readonly IServiceProvider _scopedProvider;
    private readonly OutgoingMessagePipeline _pipeline;
    private readonly AtomicOutgoingBuffer _lastItemOutgoingBuffer;
    private readonly ConsumeContextAccessor? _accessor;
    private readonly IScopedClientDispatcher? _dispatcher;

    public ClientBatchConsumeContext(
        Batch<TMessage> batch,
        IServiceProvider scopedProvider,
        OutgoingMessagePipeline pipeline,
        AtomicOutgoingBuffer lastItemOutgoingBuffer,
        CancellationToken cancellationToken,
        ConsumeContextAccessor? accessor = null,
        IScopedClientDispatcher? dispatcher = null)
    {
        ArgumentNullException.ThrowIfNull(batch);
        ArgumentNullException.ThrowIfNull(scopedProvider);
        ArgumentNullException.ThrowIfNull(pipeline);
        ArgumentNullException.ThrowIfNull(lastItemOutgoingBuffer);

        Message = batch;
        MessageId = Guid.CreateVersion7();
        CorrelationId = ResolveUniformGuid(batch, static ctx => ctx.CorrelationId);
        ConversationId = ResolveUniformGuid(batch, static ctx => ctx.ConversationId);
        ExpiresAt = ResolveEarliestExpiry(batch);
        _scopedProvider = scopedProvider;
        _pipeline = pipeline;
        _lastItemOutgoingBuffer = lastItemOutgoingBuffer;
        _accessor = accessor ?? scopedProvider.GetService(typeof(ConsumeContextAccessor)) as ConsumeContextAccessor;
        _dispatcher = dispatcher ?? scopedProvider.GetService(typeof(IScopedClientDispatcher)) as IScopedClientDispatcher;
        CancellationToken = cancellationToken;
    }

    public Batch<TMessage> Message { get; }

    public Guid MessageId { get; }

    public string MessageType => Message[0].MessageType;

    public IReadOnlyList<string> MessageTypes => Message[0].MessageTypes;

    public int SchemaVersion => Message[0].SchemaVersion;

    public Guid? CorrelationId { get; }

    public Guid? CausationId => null;

    public Guid? ConversationId { get; }

    public DateTimeOffset SentAt => Message[0].SentAt;

    public DateTimeOffset? ExpiresAt { get; }

    public string SourceService => Message[0].SourceService;

    public string DestinationService => Message[0].DestinationService;

    public string? ResponseService => null;

    public IReadOnlyDictionary<string, string> Headers => EmptyHeaders;

    public CancellationToken CancellationToken { get; }

    public ServiceBrokerReceiveInfo BrokerInfo => Message[^1].BrokerInfo;

    public ValueTask<ISendEndpoint> GetSendEndpointAsync(string endpointName, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        return ValueTask.FromResult<ISendEndpoint>(new BufferedSendEndpoint(
            endpointName,
            this,
            _scopedProvider,
            _pipeline,
            _lastItemOutgoingBuffer,
            _accessor));
    }

    public Task PublishAsync<TEvent>(TEvent message, CancellationToken cancellationToken = default) where TEvent : class =>
        PublishInternalAsync(message, configure: null, cancellationToken);

    public Task PublishAsync<TEvent>(TEvent message, Action<PublishContext<TEvent>> configure, CancellationToken cancellationToken = default) where TEvent : class
    {
        ArgumentNullException.ThrowIfNull(configure);
        return PublishInternalAsync(message, configure, cancellationToken);
    }

    public async Task PublishBatchAsync<TEvent>(
        IEnumerable<TEvent> messages,
        Action<PublishContext<TEvent>>? configureEach = null,
        CancellationToken cancellationToken = default) where TEvent : class
    {
        ArgumentNullException.ThrowIfNull(messages);
        foreach (TEvent message in messages)
        {
            await PublishInternalAsync(message, configureEach, cancellationToken).ConfigureAwait(false);
        }
    }

    public Task<ScheduledMessageHandle> ScheduleSendAsync<TCommand>(
        string endpointName,
        DateTimeOffset scheduledEnqueueTime,
        TCommand message,
        Action<SendContext<TCommand>>? configure = null,
        CancellationToken cancellationToken = default)
        where TCommand : class
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        ArgumentNullException.ThrowIfNull(message);

        ScheduleDelayPolicy.ValidateAndClassify(scheduledEnqueueTime, _pipeline.TimeProvider, out DateTimeOffset validatedUtc, out _);

        var sendContext = new SendContext<TCommand>(message)
        {
            ScheduledEnqueueTime = validatedUtc,
        };
        OutgoingMessagePipeline.ApplyAmbientCorrelation(sendContext, this);
        configure?.Invoke(sendContext);

        return _pipeline.ExecuteSingleWithResultAsync(
            message,
            sendContext,
            OutgoingDispatchSpec.Send(endpointName, _scopedProvider, ResolvePropagatedAlternateHops()),
            (Buffer: _lastItemOutgoingBuffer, Accessor: _accessor, TimeProvider: _pipeline.TimeProvider, EndpointName: endpointName),
            static (prepared, state, ct) =>
                ConsumerOutgoingDispatch.DispatchScheduledAsync(
                    prepared,
                    BrokerOutgoingOperationKind.Send,
                    state.EndpointName,
                    state.Buffer,
                    state.Accessor,
                    state.TimeProvider,
                    ct),
            OutgoingMessagePipeline.ScheduleSendShortCircuitMessage,
            cancellationToken);
    }

    public Task<ScheduledMessageHandle> ScheduleSendAsync<TCommand>(
        string endpointName,
        TimeSpan delay,
        TCommand message,
        Action<SendContext<TCommand>>? configure = null,
        CancellationToken cancellationToken = default)
        where TCommand : class
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        ArgumentNullException.ThrowIfNull(message);

        DateTimeOffset scheduledUtc = ScheduleDelayPolicy.ValidateDelay(delay, _pipeline.TimeProvider);
        return ScheduleSendAsync(endpointName, scheduledUtc, message, configure, cancellationToken);
    }

    public Task<ScheduledMessageHandle> SchedulePublishAsync<TEvent>(
        DateTimeOffset scheduledEnqueueTime,
        TEvent message,
        Action<PublishContext<TEvent>>? configure = null,
        CancellationToken cancellationToken = default)
        where TEvent : class
    {
        ArgumentNullException.ThrowIfNull(message);

        ScheduleDelayPolicy.ValidateAndClassify(scheduledEnqueueTime, _pipeline.TimeProvider, out DateTimeOffset validatedUtc, out _);

        var publishContext = new PublishContext<TEvent>(message)
        {
            ScheduledEnqueueTime = validatedUtc,
        };
        OutgoingMessagePipeline.ApplyAmbientCorrelation(publishContext, this);
        configure?.Invoke(publishContext);

        return _pipeline.ExecuteSingleWithResultAsync(
            message,
            publishContext,
            OutgoingDispatchSpec.Publish(_scopedProvider, ResolvePropagatedAlternateHops()),
            (Buffer: _lastItemOutgoingBuffer, Accessor: _accessor, TimeProvider: _pipeline.TimeProvider),
            static (prepared, state, ct) =>
                ConsumerOutgoingDispatch.DispatchScheduledAsync(
                    prepared,
                    BrokerOutgoingOperationKind.Publish,
                    string.Empty,
                    state.Buffer,
                    state.Accessor,
                    state.TimeProvider,
                    ct),
            OutgoingMessagePipeline.SchedulePublishShortCircuitMessage,
            cancellationToken);
    }

    public Task<ScheduledMessageHandle> SchedulePublishAsync<TEvent>(
        TimeSpan delay,
        TEvent message,
        Action<PublishContext<TEvent>>? configure = null,
        CancellationToken cancellationToken = default)
        where TEvent : class
    {
        ArgumentNullException.ThrowIfNull(message);

        DateTimeOffset scheduledUtc = ScheduleDelayPolicy.ValidateDelay(delay, _pipeline.TimeProvider);
        return SchedulePublishAsync(scheduledUtc, message, configure, cancellationToken);
    }

    public Task<bool> CancelScheduledAsync(Guid tokenId, CancellationToken cancellationToken = default)
    {
        if (tokenId == Guid.Empty)
        {
            return Task.FromResult(false);
        }

        if (_accessor?.CurrentSink is { } sink && sink.TryRemoveScheduled(tokenId))
        {
            return Task.FromResult(true);
        }

        if (_lastItemOutgoingBuffer.TryRemoveScheduled(tokenId))
        {
            return Task.FromResult(true);
        }

        if (_dispatcher is null)
        {
            throw new InvalidOperationException(
                "Cannot cancel cross-transaction scheduled messages because no IScopedClientDispatcher is available in the current scope.");
        }

        return _dispatcher.CancelScheduledAsync(tokenId, cancellationToken);
    }

    public Task RespondAsync<TResponse>(TResponse response, CancellationToken cancellationToken = default) where TResponse : class =>
        throw new NotSupportedException("Batch consumers do not support RespondAsync for Request/Response messages.");

    public Task RespondAsync<TResponse>(TResponse response, Action<SendContext<TResponse>> configure, CancellationToken cancellationToken = default) where TResponse : class =>
        throw new NotSupportedException("Batch consumers do not support RespondAsync for Request/Response messages.");

    private Task PublishInternalAsync<TEvent>(
        TEvent message,
        Action<PublishContext<TEvent>>? configure,
        CancellationToken cancellationToken) where TEvent : class
    {
        ArgumentNullException.ThrowIfNull(message);

        var publishContext = new PublishContext<TEvent>(message);
        OutgoingMessagePipeline.ApplyAmbientCorrelation(publishContext, this);
        configure?.Invoke(publishContext);

        return _pipeline.ExecuteSingleAsync(
            message,
            publishContext,
            OutgoingDispatchSpec.Publish(_scopedProvider, ResolvePropagatedAlternateHops()),
            (Buffer: _lastItemOutgoingBuffer, Accessor: _accessor, TimeProvider: _pipeline.TimeProvider),
            static (prepared, state, ct) =>
                ConsumerOutgoingDispatch.DispatchAsync(
                    prepared,
                    BrokerOutgoingOperationKind.Publish,
                    string.Empty,
                    state.Buffer,
                    state.Accessor,
                    state.TimeProvider,
                    ct),
            cancellationToken);
    }

    string? IAlternateHopProvider.PropagatedAlternateHops => ResolvePropagatedAlternateHops();

    private string? ResolvePropagatedAlternateHops() =>
        AlternateRoutingHops.CombineBatchHops(Message.Select(static item => item.Headers));

    private static Guid? ResolveUniformGuid(
        Batch<TMessage> batch,
        Func<ConsumeContext<TMessage>, Guid?> selector)
    {
        Guid? first = selector(batch[0]);
        if (!first.HasValue)
        {
            return null;
        }

        for (int i = 1; i < batch.Count; i++)
        {
            if (selector(batch[i]) != first)
            {
                return null;
            }
        }

        return first;
    }

    private static DateTimeOffset? ResolveEarliestExpiry(Batch<TMessage> batch)
    {
        DateTimeOffset? earliest = null;
        for (int i = 0; i < batch.Count; i++)
        {
            if (batch[i].ExpiresAt is { } expiresAt
                && (!earliest.HasValue || expiresAt < earliest.Value))
            {
                earliest = expiresAt;
            }
        }

        return earliest;
    }
}
