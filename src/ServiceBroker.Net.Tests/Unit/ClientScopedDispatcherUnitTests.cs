using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Regression unit tests for Wave 3 <see cref="IScopedClientDispatcher"/> extraction and removal of <c>ClientBus</c> downcasts.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ClientScopedDispatcherUnitTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task DecoratedBus_PreservesScopedSendAndPublishAmbientDiScope_WhileRootBusHitsDecorator()
    {
        var transport = new RecordingScopeTransport();
        var services = new ServiceCollection();
        services.AddSingleton<ILoggerFactory>(NullLoggerFactory.Instance);
        services.AddSingleton(typeof(ILogger<>), typeof(NullLogger<>));
        services.AddSingleton<IBrokerGrpcTransport>(transport);
        services.AddScoped<ScopedTenantState>();

        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt => opt.ApplicationName = "wave3-decorated-bus");
            cfg.AddSendFilter<ScopedTenantSendFilter>();
            cfg.AddPublishFilter<ScopedTenantPublishFilter>();
        });

        // Simulate Scrutor services.Decorate<IBus, DecoratingBus>()
        ServiceDescriptor originalBus = services.Last(static d => d.ServiceType == typeof(IBus));
        services.Remove(originalBus);
        services.AddSingleton(sp =>
            new DecoratingBus((IBus)ActivatorUtilities.CreateInstance(sp, originalBus.ImplementationType!)));
        services.AddSingleton<IBus>(static sp => sp.GetRequiredService<DecoratingBus>());

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        DecoratingBus decorator = provider.GetRequiredService<DecoratingBus>();
        IMessageSerializer serializer = provider.GetRequiredService<IMessageSerializer>();

        // Root IBus calls invoke the decorator with a fresh scope (no ambient tenant state).
        IBus rootBus = provider.GetRequiredService<IBus>();
        ISendEndpoint rootEndpoint = await rootBus.GetSendEndpointAsync("orders", TestContext.CancellationToken);
        await rootEndpoint.SendAsync(new DispatchCommand("root-s-1"), TestContext.CancellationToken);
        await rootBus.PublishAsync(new DispatchEvent("root-p-1"), TestContext.CancellationToken);
        await rootBus.PublishBatchAsync([new DispatchEvent("root-p-2")], cancellationToken: TestContext.CancellationToken);

        Assert.AreEqual(3, decorator.CallCount);
        Assert.HasCount(1, transport.SentMessages);
        Assert.HasCount(2, transport.PublishedMessages);
        Assert.IsFalse(serializer.DeserializeEnvelope(transport.SentMessages[0].EnvelopeJsonUtf8).Headers.ContainsKey("x-tenant-id"));
        Assert.IsFalse(serializer.DeserializeEnvelope(transport.PublishedMessages[0].EnvelopeJsonUtf8).Headers.ContainsKey("x-tenant-id"));
        Assert.IsFalse(serializer.DeserializeEnvelope(transport.PublishedMessages[1].EnvelopeJsonUtf8).Headers.ContainsKey("x-tenant-id"));

        transport.SentMessages.Clear();
        transport.PublishedMessages.Clear();

        // Inside an AsyncServiceScope, all 4 scoped send/publish paths resolve the active scope's tenant state.
        await using (AsyncServiceScope activeScope = provider.CreateAsyncScope())
        {
            ScopedTenantState tenant = activeScope.ServiceProvider.GetRequiredService<ScopedTenantState>();
            tenant.TenantId = "tenant-decorated-123";

            ISendEndpointProvider sendProvider = activeScope.ServiceProvider.GetRequiredService<ISendEndpointProvider>();
            ISendEndpoint scopedEndpoint = await sendProvider.GetSendEndpointAsync("orders", TestContext.CancellationToken);
            await scopedEndpoint.SendAsync(new DispatchCommand("scoped-s-1"), TestContext.CancellationToken);
            await scopedEndpoint.SendBatchAsync(
                [new DispatchCommand("scoped-s-2"), new DispatchCommand("scoped-s-3")],
                cancellationToken: TestContext.CancellationToken);

            IPublishEndpoint publishEndpoint = activeScope.ServiceProvider.GetRequiredService<IPublishEndpoint>();
            await publishEndpoint.PublishAsync(new DispatchEvent("scoped-p-1"), TestContext.CancellationToken);
            await publishEndpoint.PublishAsync(
                new DispatchEvent("scoped-p-2"),
                ctx => ctx.Headers["x-custom"] = "val",
                TestContext.CancellationToken);
            await publishEndpoint.PublishBatchAsync([new DispatchEvent("scoped-p-3")], cancellationToken: TestContext.CancellationToken);
        }

        Assert.AreEqual(3, decorator.CallCount);
        Assert.HasCount(3, transport.SentMessages);
        foreach (OutgoingTransportMessage sent in transport.SentMessages)
        {
            MessageEnvelope env = serializer.DeserializeEnvelope(sent.EnvelopeJsonUtf8);
            Assert.AreEqual("tenant-decorated-123", env.Headers["x-tenant-id"]);
        }

        Assert.HasCount(3, transport.PublishedMessages);
        foreach (OutgoingTransportMessage pub in transport.PublishedMessages)
        {
            MessageEnvelope env = serializer.DeserializeEnvelope(pub.EnvelopeJsonUtf8);
            Assert.AreEqual("tenant-decorated-123", env.Headers["x-tenant-id"]);
        }

        MessageEnvelope configuredPubEnv = serializer.DeserializeEnvelope(transport.PublishedMessages[1].EnvelopeJsonUtf8);
        Assert.AreEqual("val", configuredPubEnv.Headers["x-custom"]);
    }

    [TestMethod]
    public async Task ScopedWrappers_ForwardScopeWhenNoConsumeContext_AndBypassDispatcherWhenInsideConsumeContext()
    {
        IServiceProvider scopedProvider = new ServiceCollection().BuildServiceProvider();
        var accessor = new ConsumeContextAccessor();
        var fakeDispatcher = new RecordingScopedClientDispatcher();

        var publishEndpoint = new ScopedPublishEndpoint(scopedProvider, accessor, fakeDispatcher);
        var sendEndpointProvider = new ScopedSendEndpointProvider(scopedProvider, accessor, fakeDispatcher);

        // 1. Outside consumer scope (accessor.Current == null): scopedProvider is forwarded to dispatcher.
        ISendEndpoint endpoint = await sendEndpointProvider.GetSendEndpointAsync("orders", TestContext.CancellationToken);
        Assert.AreSame(fakeDispatcher.ReturnedEndpoint, endpoint);

        await publishEndpoint.PublishAsync(new DispatchEvent("e-1"), TestContext.CancellationToken);
        await publishEndpoint.PublishAsync(
            new DispatchEvent("e-2"),
            ctx => ctx.Headers["x-hdr"] = "1",
            TestContext.CancellationToken);
        await publishEndpoint.PublishBatchAsync(
            [new DispatchEvent("e-3")],
            ctx => ctx.Headers["x-batch"] = "2",
            TestContext.CancellationToken);

        Assert.HasCount(1, fakeDispatcher.GetSendEndpointCalls);
        Assert.AreEqual("orders", fakeDispatcher.GetSendEndpointCalls[0].EndpointName);
        Assert.AreSame(scopedProvider, fakeDispatcher.GetSendEndpointCalls[0].ScopeProvider);

        Assert.HasCount(2, fakeDispatcher.PublishCalls);
        Assert.AreSame(scopedProvider, fakeDispatcher.PublishCalls[0].ScopeProvider);
        Assert.IsFalse(fakeDispatcher.PublishCalls[0].HasConfigure);
        Assert.AreSame(scopedProvider, fakeDispatcher.PublishCalls[1].ScopeProvider);
        Assert.IsTrue(fakeDispatcher.PublishCalls[1].HasConfigure);

        Assert.HasCount(1, fakeDispatcher.PublishBatchCalls);
        Assert.AreSame(scopedProvider, fakeDispatcher.PublishBatchCalls[0].ScopeProvider);
        Assert.IsTrue(fakeDispatcher.PublishBatchCalls[0].HasConfigure);

        // 2. Null configure guard on ScopedPublishEndpoint.PublishAsync(msg, null!)
        Assert.ThrowsExactly<ArgumentNullException>(() =>
            publishEndpoint.PublishAsync(new DispatchEvent("e-null"), (Action<PublishContext<DispatchEvent>>)null!, TestContext.CancellationToken));

        // 3. Inside consumer scope (accessor.Current != null): fast path bypasses IScopedClientDispatcher completely.
        fakeDispatcher.Reset();
        var fakeConsumeContext = new RecordingConsumeContext();
        accessor.Current = fakeConsumeContext;

        ISendEndpoint consumerSendEndpoint = await sendEndpointProvider.GetSendEndpointAsync("consumer-ep", TestContext.CancellationToken);
        Assert.AreSame(fakeConsumeContext.ReturnedEndpoint, consumerSendEndpoint);
        await publishEndpoint.PublishAsync(new DispatchEvent("c-1"), TestContext.CancellationToken);
        await publishEndpoint.PublishAsync(
            new DispatchEvent("c-2"),
            ctx => ctx.Headers["x-hdr"] = "1",
            TestContext.CancellationToken);
        await publishEndpoint.PublishBatchAsync([new DispatchEvent("c-3")], cancellationToken: TestContext.CancellationToken);

        Assert.IsEmpty(fakeDispatcher.GetSendEndpointCalls);
        Assert.IsEmpty(fakeDispatcher.PublishCalls);
        Assert.IsEmpty(fakeDispatcher.PublishBatchCalls);

        Assert.AreEqual(1, fakeConsumeContext.GetSendEndpointCount);
        Assert.AreEqual(2, fakeConsumeContext.PublishCount);
        Assert.AreEqual(1, fakeConsumeContext.PublishBatchCount);
    }

    [TestMethod]
    public void ScopedWrappers_AndClientBus_HaveNoDowncastOrBusCoupling()
    {
        Type[] wrapperTypes = [typeof(ScopedPublishEndpoint), typeof(ScopedSendEndpointProvider)];
        const BindingFlags AllFields = BindingFlags.Instance | BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic;

        foreach (Type wrapperType in wrapperTypes)
        {
            foreach (ConstructorInfo ctor in wrapperType.GetConstructors(BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic))
            {
                foreach (ParameterInfo param in ctor.GetParameters())
                {
                    Assert.AreNotEqual(typeof(IBus), param.ParameterType, $"{wrapperType.Name} ctor must not accept IBus.");
                    Assert.AreNotEqual(typeof(ClientBus), param.ParameterType, $"{wrapperType.Name} ctor must not accept ClientBus.");
                }
            }

            foreach (FieldInfo field in wrapperType.GetFields(AllFields))
            {
                Assert.AreNotEqual(typeof(IBus), field.FieldType, $"{wrapperType.Name} must not store field of type IBus.");
                Assert.AreNotEqual(typeof(ClientBus), field.FieldType, $"{wrapperType.Name} must not store field of type ClientBus.");
            }
        }

        MethodInfo[] clientBusMethods = typeof(ClientBus).GetMethods(
            BindingFlags.Instance | BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic);
        Assert.IsFalse(
            clientBusMethods.Any(static m => m.Name.EndsWith("ForScopeAsync", StringComparison.Ordinal)),
            "ClientBus must not declare any *ForScopeAsync methods.");

        MethodInfo[] dispatcherMethods = typeof(IScopedClientDispatcher).GetMethods();
        Assert.IsFalse(
            dispatcherMethods.Any(static m => m.Name.Contains("RequestClient", StringComparison.Ordinal)),
            "IScopedClientDispatcher must remain ISP-clean without CreateRequestClient.");
    }

    [MessageType("urn:message:wave3:cmd:v1")]
    private sealed record DispatchCommand(string Id);

    [MessageType("urn:message:wave3:evt:v1")]
    private sealed record DispatchEvent(string Id);

    private sealed class ScopedTenantState
    {
        public string? TenantId { get; set; }
    }

    private sealed class ScopedTenantSendFilter(ScopedTenantState state) : ISendFilter
    {
        public Task InvokeAsync(SendContext context, Func<SendContext, CancellationToken, Task> next, CancellationToken cancellationToken = default)
        {
            if (!string.IsNullOrEmpty(state.TenantId))
            {
                context.Headers["x-tenant-id"] = state.TenantId;
            }

            return next(context, cancellationToken);
        }
    }

    private sealed class ScopedTenantPublishFilter(ScopedTenantState state) : IPublishFilter
    {
        public Task InvokeAsync(SendContext context, Func<SendContext, CancellationToken, Task> next, CancellationToken cancellationToken = default)
        {
            if (!string.IsNullOrEmpty(state.TenantId))
            {
                context.Headers["x-tenant-id"] = state.TenantId;
            }

            return next(context, cancellationToken);
        }
    }

    private sealed class DecoratingBus(IBus inner) : IBus
    {
        public int CallCount { get; private set; }

        public ValueTask<ISendEndpoint> GetSendEndpointAsync(string endpointName, CancellationToken cancellationToken = default)
        {
            CallCount++;
            return inner.GetSendEndpointAsync(endpointName, cancellationToken);
        }

        public Task PublishAsync<TMessage>(TMessage message, CancellationToken cancellationToken = default) where TMessage : class
        {
            CallCount++;
            return inner.PublishAsync(message, cancellationToken);
        }

        public Task PublishAsync<TMessage>(TMessage message, Action<PublishContext<TMessage>> configure, CancellationToken cancellationToken = default) where TMessage : class
        {
            CallCount++;
            return inner.PublishAsync(message, configure, cancellationToken);
        }

        public Task PublishBatchAsync<TMessage>(IEnumerable<TMessage> messages, Action<PublishContext<TMessage>>? configureEach = null, CancellationToken cancellationToken = default) where TMessage : class
        {
            CallCount++;
            return inner.PublishBatchAsync(messages, configureEach, cancellationToken);
        }

        public Task<ScheduledMessageHandle> ScheduleSendAsync<TMessage>(string endpointName, DateTimeOffset scheduledEnqueueTime, TMessage message, Action<SendContext<TMessage>>? configure = null, CancellationToken cancellationToken = default) where TMessage : class
        {
            CallCount++;
            return inner.ScheduleSendAsync(endpointName, scheduledEnqueueTime, message, configure, cancellationToken);
        }

        public Task<ScheduledMessageHandle> ScheduleSendAsync<TMessage>(string endpointName, TimeSpan delay, TMessage message, Action<SendContext<TMessage>>? configure = null, CancellationToken cancellationToken = default) where TMessage : class
        {
            CallCount++;
            return inner.ScheduleSendAsync(endpointName, delay, message, configure, cancellationToken);
        }

        public Task<ScheduledMessageHandle> SchedulePublishAsync<TMessage>(DateTimeOffset scheduledEnqueueTime, TMessage message, Action<PublishContext<TMessage>>? configure = null, CancellationToken cancellationToken = default) where TMessage : class
        {
            CallCount++;
            return inner.SchedulePublishAsync(scheduledEnqueueTime, message, configure, cancellationToken);
        }

        public Task<ScheduledMessageHandle> SchedulePublishAsync<TMessage>(TimeSpan delay, TMessage message, Action<PublishContext<TMessage>>? configure = null, CancellationToken cancellationToken = default) where TMessage : class
        {
            CallCount++;
            return inner.SchedulePublishAsync(delay, message, configure, cancellationToken);
        }

        public Task<bool> CancelScheduledAsync(Guid tokenId, CancellationToken cancellationToken = default)
        {
            CallCount++;
            return inner.CancelScheduledAsync(tokenId, cancellationToken);
        }

        public IRequestClient<TRequest> CreateRequestClient<TRequest>(string? destinationEndpoint = null, TimeSpan? timeout = null) where TRequest : class
        {
            CallCount++;
            return inner.CreateRequestClient<TRequest>(destinationEndpoint, timeout);
        }

        public IDisposable ConnectBusObserver(IBusObserver observer)
        {
            CallCount++;
            return inner.ConnectBusObserver(observer);
        }

        public IDisposable ConnectReceiveObserver(IReceiveObserver observer)
        {
            CallCount++;
            return inner.ConnectReceiveObserver(observer);
        }

        public IDisposable ConnectConsumeObserver(IConsumeObserver observer)
        {
            CallCount++;
            return inner.ConnectConsumeObserver(observer);
        }

        public IDisposable ConnectSendObserver(ISendObserver observer)
        {
            CallCount++;
            return inner.ConnectSendObserver(observer);
        }

        public IDisposable ConnectPublishObserver(IPublishObserver observer)
        {
            CallCount++;
            return inner.ConnectPublishObserver(observer);
        }
    }

    private sealed class RecordingScopeTransport : IBrokerGrpcTransport
    {
        public List<OutgoingTransportMessage> SentMessages { get; } = [];
        public List<OutgoingTransportMessage> PublishedMessages { get; } = [];

        public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.FromResult(false);
        public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task SendAsync(OutgoingTransportMessage message, CancellationToken cancellationToken)
        {
            SentMessages.Add(message);
            return Task.CompletedTask;
        }

        public Task SendBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken)
        {
            SentMessages.AddRange(messages);
            return Task.CompletedTask;
        }

        public Task<int> PublishAsync(OutgoingTransportMessage message, CancellationToken cancellationToken)
        {
            PublishedMessages.Add(message);
            return Task.FromResult(1);
        }

        public Task PublishBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken)
        {
            PublishedMessages.AddRange(messages);
            return Task.CompletedTask;
        }

        public Task<ScheduledTransportResult> ScheduleMessageAsync(ScheduledTransportMessage message, CancellationToken cancellationToken) =>
            throw new NotSupportedException("Should not be called.");

        public Task<bool> CancelScheduledMessageAsync(Guid tokenId, CancellationToken cancellationToken) =>
            throw new NotSupportedException("Should not be called.");
        public Task<RecurringScheduleTransportHandle> UpsertRecurringScheduleAsync(RecurringScheduleTransportRequest request, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportActionResult> PauseRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportActionResult> ResumeRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportTriggerResult> TriggerRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<bool> DeleteRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();

        public Task<BrokerRequestTransportResponse> RequestAsync(
            string? destinationEndpoint,
            Guid requestMessageId,
            ReadOnlyMemory<byte> requestEnvelopeJsonUtf8,
            TimeSpan timeout,
            CancellationToken cancellationToken) =>
            throw new NotSupportedException("Should not be called.");

        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default) =>
            throw new NotSupportedException("Should not be called.");

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class RecordingScopedClientDispatcher : IScopedClientDispatcher
    {
        public ISendEndpoint ReturnedEndpoint { get; } = new NoOpSendEndpoint();
        public List<(string EndpointName, IServiceProvider? ScopeProvider)> GetSendEndpointCalls { get; } = [];
        public List<(IServiceProvider? ScopeProvider, bool HasConfigure)> PublishCalls { get; } = [];
        public List<(IServiceProvider? ScopeProvider, bool HasConfigure)> PublishBatchCalls { get; } = [];

        public void Reset()
        {
            GetSendEndpointCalls.Clear();
            PublishCalls.Clear();
            PublishBatchCalls.Clear();
        }

        public ValueTask<ISendEndpoint> GetSendEndpointAsync(
            string endpointName,
            IServiceProvider? activeScopeProvider = null,
            CancellationToken cancellationToken = default)
        {
            GetSendEndpointCalls.Add((endpointName, activeScopeProvider));
            return ValueTask.FromResult(ReturnedEndpoint);
        }

        public Task PublishAsync<TMessage>(
            TMessage message,
            Action<PublishContext<TMessage>>? configure = null,
            IServiceProvider? activeScopeProvider = null,
            CancellationToken cancellationToken = default)
            where TMessage : class
        {
            PublishCalls.Add((activeScopeProvider, configure is not null));
            return Task.CompletedTask;
        }

        public Task PublishBatchAsync<TMessage>(
            IEnumerable<TMessage> messages,
            Action<PublishContext<TMessage>>? configureEach = null,
            IServiceProvider? activeScopeProvider = null,
            CancellationToken cancellationToken = default)
            where TMessage : class
        {
            PublishBatchCalls.Add((activeScopeProvider, configureEach is not null));
            return Task.CompletedTask;
        }

        public Task<ScheduledMessageHandle> ScheduleSendAsync<TMessage>(
            string endpointName,
            DateTimeOffset scheduledEnqueueTime,
            TMessage message,
            Action<SendContext<TMessage>>? configure = null,
            IServiceProvider? activeScopeProvider = null,
            CancellationToken cancellationToken = default)
            where TMessage : class =>
            Task.FromResult(new ScheduledMessageHandle(Guid.CreateVersion7(), Guid.CreateVersion7(), scheduledEnqueueTime.ToUniversalTime()));

        public Task<ScheduledMessageHandle> ScheduleSendAsync<TMessage>(
            string endpointName,
            TimeSpan delay,
            TMessage message,
            Action<SendContext<TMessage>>? configure = null,
            IServiceProvider? activeScopeProvider = null,
            CancellationToken cancellationToken = default)
            where TMessage : class =>
            Task.FromResult(new ScheduledMessageHandle(Guid.CreateVersion7(), Guid.CreateVersion7(), DateTimeOffset.UtcNow.Add(delay)));

        public Task<ScheduledMessageHandle> SchedulePublishAsync<TMessage>(
            DateTimeOffset scheduledEnqueueTime,
            TMessage message,
            Action<PublishContext<TMessage>>? configure = null,
            IServiceProvider? activeScopeProvider = null,
            CancellationToken cancellationToken = default)
            where TMessage : class =>
            Task.FromResult(new ScheduledMessageHandle(Guid.CreateVersion7(), Guid.CreateVersion7(), scheduledEnqueueTime.ToUniversalTime()));

        public Task<ScheduledMessageHandle> SchedulePublishAsync<TMessage>(
            TimeSpan delay,
            TMessage message,
            Action<PublishContext<TMessage>>? configure = null,
            IServiceProvider? activeScopeProvider = null,
            CancellationToken cancellationToken = default)
            where TMessage : class =>
            Task.FromResult(new ScheduledMessageHandle(Guid.CreateVersion7(), Guid.CreateVersion7(), DateTimeOffset.UtcNow.Add(delay)));

        public Task<bool> CancelScheduledAsync(Guid tokenId, CancellationToken cancellationToken = default) =>
            Task.FromResult(false);
    }

    private sealed class NoOpSendEndpoint : ISendEndpoint
    {
        public string EndpointName => "noop";

        public Task SendAsync<TMessage>(TMessage message, CancellationToken cancellationToken = default) where TMessage : class =>
            Task.CompletedTask;

        public Task SendAsync<TMessage>(TMessage message, Action<SendContext<TMessage>> configure, CancellationToken cancellationToken = default) where TMessage : class =>
            Task.CompletedTask;

        public Task SendBatchAsync<TMessage>(IEnumerable<TMessage> messages, Action<SendContext<TMessage>>? configureEach = null, CancellationToken cancellationToken = default) where TMessage : class =>
            Task.CompletedTask;
    }

    private sealed class RecordingConsumeContext : ConsumeContext
    {
        public ISendEndpoint ReturnedEndpoint { get; } = new NoOpSendEndpoint();
        public int GetSendEndpointCount { get; private set; }
        public int PublishCount { get; private set; }
        public int PublishBatchCount { get; private set; }

        public Guid MessageId { get; } = Guid.CreateVersion7();
        public string MessageType => "urn:message:wave3:evt:v1";
        public IReadOnlyList<string> MessageTypes { get; } = ["urn:message:wave3:evt:v1"];
        public int SchemaVersion => 1;
        public Guid? CorrelationId => null;
        public Guid? CausationId => null;
        public Guid? ConversationId => null;
        public DateTimeOffset SentAt { get; } = DateTimeOffset.UtcNow;
        public DateTimeOffset? ExpiresAt => null;
        public string SourceService => "test";
        public string DestinationService => "test-dest";
        public string? ResponseService => null;
        public IReadOnlyDictionary<string, string> Headers { get; } = new Dictionary<string, string>();
        public CancellationToken CancellationToken => CancellationToken.None;
        public ServiceBrokerReceiveInfo BrokerInfo { get; } = new(
            "del-1",
            Guid.Empty,
            Guid.Empty,
            1,
            "svc",
            "contract",
            0,
            0,
            DateTimeOffset.UtcNow);

        public ValueTask<ISendEndpoint> GetSendEndpointAsync(string endpointName, CancellationToken cancellationToken = default)
        {
            GetSendEndpointCount++;
            return ValueTask.FromResult(ReturnedEndpoint);
        }

        public Task PublishAsync<TMessage>(TMessage message, CancellationToken cancellationToken = default) where TMessage : class
        {
            PublishCount++;
            return Task.CompletedTask;
        }

        public Task PublishAsync<TMessage>(TMessage message, Action<PublishContext<TMessage>> configure, CancellationToken cancellationToken = default) where TMessage : class
        {
            PublishCount++;
            return Task.CompletedTask;
        }

        public Task PublishBatchAsync<TMessage>(IEnumerable<TMessage> messages, Action<PublishContext<TMessage>>? configureEach = null, CancellationToken cancellationToken = default) where TMessage : class
        {
            PublishBatchCount++;
            return Task.CompletedTask;
        }

        public Task RespondAsync<TResponse>(TResponse response, CancellationToken cancellationToken = default) where TResponse : class =>
            Task.CompletedTask;

        public Task RespondAsync<TResponse>(TResponse response, Action<SendContext<TResponse>> configure, CancellationToken cancellationToken = default) where TResponse : class =>
            Task.CompletedTask;

        public Task<ScheduledMessageHandle> ScheduleSendAsync<TMessage>(string endpointName, DateTimeOffset scheduledEnqueueTime, TMessage message, Action<SendContext<TMessage>>? configure = null, CancellationToken cancellationToken = default) where TMessage : class =>
            Task.FromResult(new ScheduledMessageHandle(Guid.CreateVersion7(), Guid.CreateVersion7(), scheduledEnqueueTime.ToUniversalTime()));

        public Task<ScheduledMessageHandle> ScheduleSendAsync<TMessage>(string endpointName, TimeSpan delay, TMessage message, Action<SendContext<TMessage>>? configure = null, CancellationToken cancellationToken = default) where TMessage : class =>
            Task.FromResult(new ScheduledMessageHandle(Guid.CreateVersion7(), Guid.CreateVersion7(), DateTimeOffset.UtcNow.Add(delay)));

        public Task<ScheduledMessageHandle> SchedulePublishAsync<TMessage>(DateTimeOffset scheduledEnqueueTime, TMessage message, Action<PublishContext<TMessage>>? configure = null, CancellationToken cancellationToken = default) where TMessage : class =>
            Task.FromResult(new ScheduledMessageHandle(Guid.CreateVersion7(), Guid.CreateVersion7(), scheduledEnqueueTime.ToUniversalTime()));

        public Task<ScheduledMessageHandle> SchedulePublishAsync<TMessage>(TimeSpan delay, TMessage message, Action<PublishContext<TMessage>>? configure = null, CancellationToken cancellationToken = default) where TMessage : class =>
            Task.FromResult(new ScheduledMessageHandle(Guid.CreateVersion7(), Guid.CreateVersion7(), DateTimeOffset.UtcNow.Add(delay)));

        public Task<bool> CancelScheduledAsync(Guid tokenId, CancellationToken cancellationToken = default) =>
            Task.FromResult(false);
    }
}
