using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using System.Threading.Channels;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Client.Transport;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Messaging;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Health;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Persistence;
using ServiceBroker.Net.Service.Topology;
using ServiceBroker.Net.Service.Transport;
using ServiceBroker.Net.Service.WebUi;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests for Batch 5 Wave 1 Round 3 minor polish items in <c>ServiceBroker.Net.Client</c>.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class Round3MinorPolishUnitTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task AddServiceBrokerClient_CreateFormatter_AcceptsValidCustomFormatters()
    {
        var services = new ServiceCollection();
        services.AddSingleton<IBrokerGrpcTransport>(new NoOpTransport());
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(o => o.ApplicationName = "formatter-valid");
            cfg.UseMessageTypeNameFormatter<ValidMessageTypeNameFormatter>();
            cfg.UseEndpointNameFormatter<ValidEndpointNameFormatter>();
        });

        await using ServiceProvider sp = services.BuildServiceProvider();
        Assert.IsInstanceOfType<ValidMessageTypeNameFormatter>(sp.GetRequiredService<IMessageTypeNameFormatter>());
        Assert.IsInstanceOfType<ValidEndpointNameFormatter>(sp.GetRequiredService<IEndpointNameFormatter>());
    }

    [TestMethod]
    public void AddServiceBrokerClient_CreateFormatter_TranslatesActivationFailuresToConfigurationException()
    {
        // Missing public parameterless constructor
        var missingCtorServices = new ServiceCollection();
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            missingCtorServices.AddServiceBrokerClient(cfg =>
                cfg.UseMessageTypeNameFormatter<NoParameterlessCtorMessageFormatter>()));

        var missingEndpointCtorServices = new ServiceCollection();
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            missingEndpointCtorServices.AddServiceBrokerClient(cfg =>
                cfg.UseEndpointNameFormatter<NoParameterlessCtorEndpointFormatter>()));

        // Abstract formatter type
        var abstractServices = new ServiceCollection();
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            abstractServices.AddServiceBrokerClient(cfg =>
                cfg.UseMessageTypeNameFormatter<AbstractMessageFormatter>()));

        // Throwing constructor unwraps inner exception into ServiceBrokerConfigurationException.InnerException
        var throwingServices = new ServiceCollection();
        ServiceBrokerConfigurationException ex = Assert.ThrowsExactly<ServiceBrokerConfigurationException>(() =>
            throwingServices.AddServiceBrokerClient(cfg =>
                cfg.UseEndpointNameFormatter<ThrowingEndpointFormatter>()));
        Assert.IsInstanceOfType<InvalidOperationException>(ex.InnerException);
        Assert.AreEqual("custom formatter boom", ex.InnerException.Message);
    }

    [TestMethod]
    public void StreamDeliveryTracker_TrackCompleteAndSnapshot_IsolateInFlightStateAndValidateArguments()
    {
        var tracker = new StreamDeliveryTracker();
        var tcs1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var tcs2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        Assert.IsEmpty(tracker.SnapshotInFlightTasks());

        tracker.TrackInFlight("del-1", tcs1.Task);
        Task[] snapshot1 = tracker.SnapshotInFlightTasks();
        Assert.HasCount(1, snapshot1);
        Assert.AreSame(tcs1.Task, snapshot1[0]);

        // Subsequent mutations do not alter the earlier snapshot.
        tracker.TrackInFlight("del-2", tcs2.Task);
        Assert.HasCount(1, snapshot1);
        Assert.HasCount(2, tracker.SnapshotInFlightTasks());

        // Mutating the returned array does not affect internal state.
        snapshot1[0] = Task.CompletedTask;
        CollectionAssert.Contains(tracker.SnapshotInFlightTasks(), tcs1.Task);

        tracker.CompleteInFlight("del-1");
        Task[] snapshot2 = tracker.SnapshotInFlightTasks();
        Assert.HasCount(1, snapshot2);
        Assert.AreSame(tcs2.Task, snapshot2[0]);

        tracker.CompleteInFlight("del-2");
        Assert.IsEmpty(tracker.SnapshotInFlightTasks());

        // Removing an absent key is a safe no-op.
        tracker.CompleteInFlight("del-missing");

        Assert.ThrowsExactly<ArgumentNullException>(() => tracker.TrackInFlight(null!, Task.CompletedTask));
        Assert.ThrowsExactly<ArgumentException>(() => tracker.TrackInFlight("   ", Task.CompletedTask));
        Assert.ThrowsExactly<ArgumentNullException>(() => tracker.TrackInFlight("del-null", null!));
        Assert.ThrowsExactly<ArgumentNullException>(() => tracker.CompleteInFlight(null!));
        Assert.ThrowsExactly<ArgumentException>(() => tracker.CompleteInFlight(""));
    }

    [TestMethod]
    public async Task DeliveryExecutionCoordinator_AcceptsOptOutHeartbeatIntervalsWithoutThrowing()
    {
        var loggerProvider = new RecordingLoggerProvider();
        await using ServiceProvider sp = BuildClientServiceProvider<NoOpItemConsumer>(loggerProvider);
        ClientConfigurationSnapshot config = sp.GetRequiredService<ClientConfigurationSnapshot>();
        MessageDispatcher dispatcher = sp.GetRequiredService<MessageDispatcher>();

        TimeSpan[] optOutIntervals = [TimeSpan.Zero, Timeout.InfiniteTimeSpan, TimeSpan.FromSeconds(-5)];
        foreach (TimeSpan interval in optOutIntervals)
        {
            var coordinator = new DeliveryExecutionCoordinator(
                dispatcher,
                new DeliveryLeaseHeartbeater(TimeProvider.System),
                interval,
                loggerProvider.CreateTypedLogger<DeliveryExecutionCoordinator>());

            var stream = new EventChannelConsumeStream();
            var tracker = new StreamDeliveryTracker();
            ReceivedClientDelivery delivery = CreateDelivery(sp, "del-optout", new PolishItem("ok"));

            await coordinator.ExecuteDeliveryAsync(
                config.Endpoints[0],
                stream,
                tracker,
                delivery,
                CancellationToken.None,
                TestContext.CancellationToken);

            Assert.HasCount(1, stream.Settlements);
            Assert.IsTrue(stream.Settlements.TryPeek(out DeliverySettlementRequest? settlement));
            Assert.IsTrue(settlement.IsAck);
            Assert.AreEqual(0, stream.Heartbeats.Count);
        }
    }

    [TestMethod]
    public async Task ConsumeStreamWorker_LogsUnderOwnCategoryAndUnifiesPumpExitDrainSemantics()
    {
        // Part A: Clean EOF while stopping preserves in-flight execution without cancelling streamAbortToken.
        var loggerProvider = new RecordingLoggerProvider();
        var consumerStartedA = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseConsumerA = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cancelObservedA = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var streamA = new EventChannelConsumeStream();
        var transportA = new SingleStreamTransport(streamA);

        await using ServiceProvider spA = BuildClientServiceProvider<GatedCancelObservingConsumer>(
            loggerProvider,
            services => services.AddSingleton(new ConsumerGate(consumerStartedA, releaseConsumerA, cancelObservedA)),
            transportA);

        ClientConfigurationSnapshot configA = spA.GetRequiredService<ClientConfigurationSnapshot>();
        var coordinatorA = new DeliveryExecutionCoordinator(
            spA.GetRequiredService<MessageDispatcher>(),
            new DeliveryLeaseHeartbeater(TimeProvider.System),
            Timeout.InfiniteTimeSpan,
            loggerProvider.CreateTypedLogger<DeliveryExecutionCoordinator>());
        var stateTrackerA = new EndpointStreamStateTracker();

        var workerA = new ConsumeStreamWorker(
            configA.Endpoints[0],
            transportA,
            coordinatorA,
            stateTrackerA,
            configA.Options.ReconnectMinDelay,
            configA.Options.ReconnectMaxDelay,
            TimeProvider.System,
            loggerProvider.CreateTypedLogger<ConsumeStreamWorker>());

        using var stopCtsA = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        using var abortCtsA = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        await workerA.ConnectInitialAsync(abortCtsA.Token, TestContext.CancellationToken);
        workerA.StartSupervisor(stopCtsA.Token, abortCtsA.Token);

        streamA.PushEvent(new ConsumeServerEvent(
            ConsumeServerEventKind.Delivery,
            Delivery: CreateDelivery(spA, "del-eof-stop", new PolishItem("eof"))));
        await consumerStartedA.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);

        await stopCtsA.CancelAsync();
        streamA.CompleteEvents();
        releaseConsumerA.TrySetResult();

        await workerA.AwaitPumpExitAsync().WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        await workerA.FinalizeAsync();
        Assert.IsFalse(await cancelObservedA.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken));
        Assert.HasCount(1, streamA.Settlements);

        // Part B: Non-OOM exception while stopping cancels streamAbortToken, waits for in-flight, and logs under ConsumeStreamWorker category.
        var hostedLoggerProvider = new RecordingLoggerProvider();
        var consumerStartedB = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseConsumerB = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var cancelObservedB = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var streamB = new EventChannelConsumeStream();
        var transportB = new SingleStreamTransport(streamB);

        var servicesB = new ServiceCollection();
        servicesB.AddLogging(b => b.AddProvider(hostedLoggerProvider));
        servicesB.AddSingleton<IBrokerGrpcTransport>(transportB);
        servicesB.AddSingleton(new ConsumerGate(consumerStartedB, releaseConsumerB, cancelObservedB));
        servicesB.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ApplicationName = "polish-worker-cat";
                opt.DeliveryLeaseHeartbeatInterval = Timeout.InfiniteTimeSpan;
            });
            cfg.ReceiveEndpoint("polish-ep", ep => ep.ConfigureConsumer<GatedCancelObservingConsumer>());
        });

        await using ServiceProvider spB = servicesB.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        ServiceBrokerClientHostedService hosted = spB.GetServices<IHostedService>()
            .OfType<ServiceBrokerClientHostedService>()
            .Single();

        await hosted.StartAsync(TestContext.CancellationToken);
        streamB.PushEvent(new ConsumeServerEvent(
            ConsumeServerEventKind.Delivery,
            Delivery: CreateDelivery(spB, "del-err-stop", new PolishItem("err"))));
        await consumerStartedB.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);

        Task stopTask = hosted.StopAsync(TestContext.CancellationToken);
        await streamB.DrainSent.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        streamB.FailEvents(new IOException("forced drop during shutdown"));

        bool wasCancelledOnDrop = await cancelObservedB.Task.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        Assert.IsTrue(wasCancelledOnDrop);
        await stopTask.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);

        // Clean server EOF on hosted service with non-stop failure logs EventId 4001 under ConsumeStreamWorker category.
        var diagLoggerProvider = new RecordingLoggerProvider();
        var streamC = new EventChannelConsumeStream();
        var transportC = new SingleStreamTransport(streamC);
        await using ServiceProvider spC = BuildClientServiceProvider<NoOpItemConsumer>(diagLoggerProvider, transport: transportC);
        ClientConfigurationSnapshot configC = spC.GetRequiredService<ClientConfigurationSnapshot>();
        var coordinatorC = new DeliveryExecutionCoordinator(
            spC.GetRequiredService<MessageDispatcher>(),
            new DeliveryLeaseHeartbeater(TimeProvider.System),
            Timeout.InfiniteTimeSpan,
            diagLoggerProvider.CreateTypedLogger<DeliveryExecutionCoordinator>());
        var workerC = new ConsumeStreamWorker(
            configC.Endpoints[0],
            transportC,
            coordinatorC,
            new EndpointStreamStateTracker(),
            configC.Options.ReconnectMinDelay,
            configC.Options.ReconnectMaxDelay,
            TimeProvider.System,
            diagLoggerProvider.CreateTypedLogger<ConsumeStreamWorker>());

        using var stopCtsC = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        using var abortCtsC = CancellationTokenSource.CreateLinkedTokenSource(TestContext.CancellationToken);
        await workerC.ConnectInitialAsync(abortCtsC.Token, TestContext.CancellationToken);
        workerC.StartSupervisor(stopCtsC.Token, abortCtsC.Token);
        streamC.CompleteEvents();
        await streamC.DisposedTask.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        await stopCtsC.CancelAsync();
        await workerC.AwaitPumpExitAsync().WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        await workerC.FinalizeAsync();

        (string Category, LogLevel Level, EventId EventId, string Message)[] warnings4003 =
            [.. diagLoggerProvider.Entries.Where(static e => e.EventId.Id == 4003)];
        Assert.HasCount(1, warnings4003);
        Assert.AreEqual(typeof(ConsumeStreamWorker).FullName, warnings4003[0].Category);
    }

    [TestMethod]
    public async Task ServiceBrokerTransportExtensions_TryEndConversationIgnoringDialogErrorsAsync_HandlesOutcomes()
    {
        var tx = new NoOpTransactionContext();
        Guid handle = Guid.NewGuid();

        var successTransport = new EndConversationStubTransport();
        bool ended = await successTransport.TryEndConversationIgnoringDialogErrorsAsync(
            tx,
            handle,
            TestContext.CancellationToken);
        Assert.IsTrue(ended);
        Assert.AreEqual(1, successTransport.EndCalls);

        var dialogErrorTransport = new EndConversationStubTransport(
            new FakeSqlErrorException(SqlErrorNumbers.DialogClosed, "Dialog closed"));
        bool ignored = await dialogErrorTransport.TryEndConversationIgnoringDialogErrorsAsync(
            tx,
            handle,
            TestContext.CancellationToken);
        Assert.IsFalse(ignored);
        Assert.AreEqual(1, dialogErrorTransport.EndCalls);

        var unrelatedTransport = new EndConversationStubTransport(
            new InvalidOperationException("Unexpected failure"));
        await Assert.ThrowsExactlyAsync<InvalidOperationException>(() =>
            unrelatedTransport.TryEndConversationIgnoringDialogErrorsAsync(
                tx,
                handle,
                TestContext.CancellationToken));
    }

    [TestMethod]
    public async Task ReplyReceiveWorker_ProcessReplyBatchAsync_TreatsOversizeReplyWithoutThrowing()
    {
        var transport = new EndConversationStubTransport();
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_unit;Integrated Security=true;TrustServerCertificate=true;",
            MaxMessageSizeBytes = 16,
        });
        var pending = new PendingRequestRegistry();
        Guid handle = Guid.NewGuid();
        Task<BrokerRequestResult> requestTask = pending.Register(handle, Guid.NewGuid(), TimeSpan.FromSeconds(10));

        var worker = new ReplyReceiveWorker(
            new NoOpTransactionFactory(),
            transport,
            options,
            new SystemTextJsonMessageSerializer(maxMessageSizeBytes: 16),
            new ServiceBrokerSystemMessageHandler(transport),
            pending);

        byte[] oversizeBody = new byte[64];
        var postCommitActions = new List<Action>();
        var batch = new[]
        {
            new ReceivedBrokerMessage(
                Guid.NewGuid(),
                handle,
                1,
                "//servicebroker.net/v1/messages/envelope",
                oversizeBody,
                "//servicebroker.net/services/broker/reply/r1",
                "//servicebroker.net/v1/contracts/messaging",
                1),
        };

        await worker.ProcessReplyBatchAsync(
            new NoOpTransactionContext(),
            batch,
            postCommitActions,
            TestContext.CancellationToken);

        Assert.HasCount(1, postCommitActions);
        postCommitActions[0]();

        BrokerRequestResult result = await requestTask.WaitAsync(TimeSpan.FromSeconds(5), TestContext.CancellationToken);
        Assert.IsFalse(result.IsFault);
        Assert.AreEqual(oversizeBody.Length, result.EnvelopeJsonUtf8.Length);
        Assert.AreEqual(1, transport.EndCalls);
    }

    [TestMethod]
    public async Task DialogPoolManager_RecoverBrokenSlotAsync_ValidatesArguments()
    {
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_unit;Integrated Security=true;TrustServerCertificate=true;",
        });
        TopologyModel model = TopologyModel.Build(options.Value.ToTopologyOptions());
        using var pool = new DialogPoolManager(
            new NoOpDialogPoolStore(),
            new NoOpTransactionFactory(),
            new EndConversationStubTransport(),
            options);

        await Assert.ThrowsExactlyAsync<ArgumentNullException>(() =>
            pool.RecoverBrokenSlotAsync(model, null!, 0, Guid.NewGuid(), cancellationToken: TestContext.CancellationToken));
        await Assert.ThrowsExactlyAsync<ArgumentException>(() =>
            pool.RecoverBrokenSlotAsync(model, "   ", 0, Guid.NewGuid(), cancellationToken: TestContext.CancellationToken));
        await Assert.ThrowsExactlyAsync<ArgumentOutOfRangeException>(() =>
            pool.RecoverBrokenSlotAsync(model, "//servicebroker.net/services/orders", -1, Guid.NewGuid(), cancellationToken: TestContext.CancellationToken));
    }

    [TestMethod]
    public void RequestFaultEnvelopeFactory_ScrubAndTruncateFaultMessage_ScrubsSecretsAndTruncatesDeterministically()
    {
        string raw = "Password=VerySecretValue99;Bearer tok.en.val " + new string('A', FaultMetadata.MaxFaultMessageLength + 500);
        string scrubbed = RequestFaultEnvelopeFactory.ScrubAndTruncateFaultMessage(raw);

        Assert.AreEqual(FaultMetadata.MaxFaultMessageLength, scrubbed.Length);
        Assert.DoesNotContain("VerySecretValue99", scrubbed, StringComparison.Ordinal);
        Assert.Contains(SensitiveDataRedactor.RedactedPlaceholder, scrubbed, StringComparison.Ordinal);

        string shortSafe = "Plain error detail";
        Assert.AreEqual(shortSafe, RequestFaultEnvelopeFactory.ScrubAndTruncateFaultMessage(shortSafe));
    }

    [TestMethod]
    public async Task SqlQueueReceiveLoop_TryInitializeTopologyAsync_ReturnsNullWhenCancelledDuringStartup()
    {
        using var cts = new CancellationTokenSource();
        var provider = new CancelingTopologyStateProvider(cts);

        ITopologyModel? result = await SqlQueueReceiveLoop.TryInitializeTopologyAsync(provider, cts.Token);

        Assert.IsNull(result);
    }

    [TestMethod]
    public async Task SqlQueueReceiveLoop_TryInitializeTopologyAsync_RetriesPoolTimeoutAndPropagatesConfigAndTopologyErrors()
    {
        var model = TopologyModel.Build(new TopologyOptions());
        var options = new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_ut;",
            SqlReconnectMinDelay = TimeSpan.FromMilliseconds(1),
            SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(5),
        };
        int transientAttempts = 0;
        var transientErrors = 0;
        var transientProvider = new ScriptedTopologyStateProvider(
            model,
            () => Interlocked.Increment(ref transientAttempts) == 1
                ? new InvalidOperationException("Timeout expired. The timeout period elapsed prior to obtaining a connection from the pool.")
                : null);

        ITopologyModel? resolved = await SqlQueueReceiveLoop.TryInitializeTopologyAsync(
            transientProvider,
            options,
            NullLogger.Instance,
            TimeProvider.System,
            (_, _, _) => transientErrors++,
            CancellationToken.None);

        Assert.AreSame(model, resolved);
        Assert.AreEqual(2, transientAttempts);
        Assert.AreEqual(1, transientErrors);

        int configAttempts = 0;
        var configProvider = new ScriptedTopologyStateProvider(
            model,
            () =>
            {
                Interlocked.Increment(ref configAttempts);
                return new ServiceBrokerConfigurationException("Bad config.");
            });

        await Assert.ThrowsExactlyAsync<ServiceBrokerConfigurationException>(() =>
            SqlQueueReceiveLoop.TryInitializeTopologyAsync(
                configProvider,
                options,
                NullLogger.Instance,
                TimeProvider.System,
                static (_, _, _) => { },
                CancellationToken.None));
        Assert.AreEqual(1, configAttempts, "Configuration errors must NOT be retried at startup.");

        int topologyAttempts = 0;
        var topologyProvider = new ScriptedTopologyStateProvider(
            model,
            () =>
            {
                Interlocked.Increment(ref topologyAttempts);
                return new TopologyValidationException("Missing objects.", ["QUEUE:[sb].[q_orders]"]);
            });

        await Assert.ThrowsExactlyAsync<TopologyValidationException>(() =>
            SqlQueueReceiveLoop.TryInitializeTopologyAsync(
                topologyProvider,
                options,
                NullLogger.Instance,
                TimeProvider.System,
                static (_, _, _) => { },
                CancellationToken.None));
        Assert.AreEqual(1, topologyAttempts, "Topology validation errors must NOT be retried at startup.");
    }

    [TestMethod]
    public async Task InitiatorBusCleanerWorker_StartupPoolTimeout_KeepsHostRunningAndRecovers()
    {
        var model = TopologyModel.Build(new TopologyOptions());
        int attempts = 0;
        var recoveredTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var provider = new ScriptedTopologyStateProvider(
            model,
            () =>
            {
                if (Interlocked.Increment(ref attempts) == 1)
                {
                    return new InvalidOperationException("Timeout expired. The timeout period elapsed prior to obtaining a connection from the pool.");
                }

                recoveredTcs.TrySetResult();
                return null;
            });

        HostApplicationBuilder builder = Host.CreateApplicationBuilder();
        builder.Logging.SetMinimumLevel(LogLevel.Warning);
        builder.Services.AddSingleton<ITopologyStateProvider>(provider);
        builder.Services.AddSingleton(Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_ut;",
            SqlReconnectMinDelay = TimeSpan.FromMilliseconds(10),
            SqlReconnectMaxDelay = TimeSpan.FromMilliseconds(20),
        }));
        var dialogPool = new DialogPoolManager(
            new NoOpDialogPoolStore(),
            new IdleTransactionFactory(),
            new NoOpBrokerTransport(),
            Options.Create(new SqlServerTransportOptions { ConnectionString = "Server=localhost;Database=sb_ut;" }));
        builder.Services.AddSingleton<IDialogPool>(dialogPool);
        builder.Services.AddSingleton<IBrokerTransactionFactory, IdleTransactionFactory>();
        builder.Services.AddSingleton<IServiceBrokerTransport, NoOpBrokerTransport>();
        builder.Services.AddSingleton<ServiceBrokerSystemMessageHandler>();
        builder.Services.AddHostedService<InitiatorBusCleanerWorker>();

        using IHost host = builder.Build();
        IHostApplicationLifetime lifetime = host.Services.GetRequiredService<IHostApplicationLifetime>();
        await host.StartAsync();
        try
        {
            await recoveredTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.IsFalse(lifetime.ApplicationStopping.IsCancellationRequested, "Host must stay running after startup pool timeout in InitiatorBusCleanerWorker.");
            Assert.AreEqual(2, Volatile.Read(ref attempts));
        }
        finally
        {
            await host.StopAsync();
            dialogPool.Dispose();
        }
    }

    private sealed class ScriptedTopologyStateProvider(ITopologyModel model, Func<Exception?> onInitialize) : ITopologyStateProvider
    {
        public string ServiceInstanceId => "startup-retry-ut";
        public ITopologyModel CurrentModel => model;
        public bool IsInitialized => false;
        public Task InitializeAsync(CancellationToken cancellationToken = default)
        {
            if (onInitialize() is { } ex)
            {
                return Task.FromException(ex);
            }

            return Task.CompletedTask;
        }
        public Task<EndpointTopologyModel> RegisterEndpointAsync(string endpointName, bool enableNativePoisonHandling = true, CancellationToken cancellationToken = default) => throw new NotSupportedException();
        public string ResolveTargetServiceUri(string endpointName) => throw new NotSupportedException();
        public bool TryExtractEndpointName(string serviceUri, [NotNullWhen(true)] out string? endpointName) => TopologyModel.TryExtractEndpointSlugFromServiceUri(serviceUri, out endpointName);
    }

    private sealed class IdleTransactionFactory : IBrokerTransactionFactory
    {
        public ValueTask<IBrokerConnectionSession> OpenSessionAsync(bool ensureXactAbortOff = false, CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerConnectionSession>(new NoOpConnectionSession());
        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new NoOpTransactionContext());
        public ValueTask<IBrokerTransactionContext> BeginAutonomousTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new NoOpTransactionContext());
        public Task ExecuteAutonomousAsync(Func<IBrokerTransactionContext, CancellationToken, Task> action, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task<TResult> ExecuteAutonomousAsync<TResult>(Func<IBrokerTransactionContext, CancellationToken, Task<TResult>> action, CancellationToken cancellationToken = default) =>
            Task.FromResult(default(TResult)!);
    }

    private sealed class NoOpConnectionSession : IBrokerConnectionSession
    {
        public bool IsOpen => true;
        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
            ValueTask.FromResult<IBrokerTransactionContext>(new NoOpTransactionContext());
        public void ClearPoolOnTransientError(Exception exception)
        {
        }
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class NoOpBrokerTransport : IServiceBrokerTransport
    {
        public Task<Guid> BeginDialogAsync(IBrokerTransactionContext transaction, string fromServiceUri, string toServiceUri, string contractUri, bool enableEncryption = false, int? lifetimeSeconds = null, string? brokerInstanceSpecifier = null, Guid? relatedConversationGroupId = null, CancellationToken cancellationToken = default) =>
            Task.FromResult(Guid.NewGuid());
        public Task SendAsync(IBrokerTransactionContext transaction, Guid conversationHandle, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task SendMulticastAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public async Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(IBrokerTransactionContext transaction, string schemaName, string queueName, int batchSize, int waitTimeoutMs, CancellationToken cancellationToken = default)
        {
            await Task.Delay(50, cancellationToken).ConfigureAwait(false);
            return [];
        }
        public Task EndConversationAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int? errorCode = null, string? errorDescription = null, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
        public Task BeginConversationTimerAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int timeoutSeconds, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private static ServiceProvider BuildClientServiceProvider<TConsumer>(
        RecordingLoggerProvider loggerProvider,
        Action<IServiceCollection>? configureExtra = null,
        IBrokerGrpcTransport? transport = null)
        where TConsumer : class, IConsumer<PolishItem>
    {
        var services = new ServiceCollection();
        services.AddLogging(b => b.AddProvider(loggerProvider));
        services.AddSingleton<IBrokerGrpcTransport>(transport ?? new NoOpTransport());
        configureExtra?.Invoke(services);
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ApplicationName = "polish-unit-test";
                opt.DeliveryLeaseHeartbeatInterval = Timeout.InfiniteTimeSpan;
            });
            cfg.ReceiveEndpoint("polish-ep", ep => ep.ConfigureConsumer<TConsumer>());
        });

        return services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });
    }

    [TestMethod]
    public async Task MonitoringWebUiEndpoints_EmbeddedHtmlLoadsWithoutDeadLetterMapAndUsesFormatApiErrorInRefreshAll()
    {
        CancellationToken ct = TestContext.CancellationToken;
        WebApplicationBuilder builder = WebApplication.CreateBuilder();
        builder.WebHost.UseUrls("http://127.0.0.1:0");

        await using WebApplication app = builder.Build();
        app.MapServiceBrokerWebUi();
        await app.StartAsync(ct);

        string baseAddress = app.Services.GetRequiredService<IServer>().Features
            .Get<IServerAddressesFeature>()!.Addresses.Single();
        using var http = new HttpClient { BaseAddress = new Uri(baseAddress) };

        string html = await http.GetStringAsync("/", ct);

        Assert.Contains("<!DOCTYPE html>", html, StringComparison.Ordinal);
        Assert.DoesNotContain("DEAD_LETTER_REASONS", html, StringComparison.Ordinal);
        Assert.Contains("return r ? String(r) : 'Unknown';", html, StringComparison.Ordinal);

        int refreshStart = html.IndexOf("async function refreshAll()", StringComparison.Ordinal);
        Assert.IsGreaterThanOrEqualTo(0, refreshStart, "Expected refreshAll() in embedded monitoring.html.");
        int refreshEnd = html.IndexOf("function renderOverview(", refreshStart, StringComparison.Ordinal);
        Assert.IsGreaterThan(refreshStart, refreshEnd, "Expected renderOverview() after refreshAll().");
        string refreshBody = html[refreshStart..refreshEnd];
        Assert.Contains("const d = await readJsonSafe(res);", refreshBody, StringComparison.Ordinal);
        Assert.Contains("if (!res.ok) throw new Error(formatApiError(d, res.status));", refreshBody, StringComparison.Ordinal);

        using Stream? resourceStream = typeof(MonitoringWebUiEndpoints).Assembly
            .GetManifestResourceStream("ServiceBroker.Net.Service.WebUi.monitoring.html");
        Assert.IsNotNull(resourceStream, "Embedded monitoring.html manifest resource must exist.");
        using var reader = new StreamReader(resourceStream);
        string resourceHtml = await reader.ReadToEndAsync(ct);
        Assert.AreEqual(resourceHtml, html);

        await app.StopAsync(ct);
    }

    [TestMethod]
    public async Task ServiceBrokerHealthCheck_EvaluatesHealthyDegradedAndUnhealthyViaCatalogStore()
    {
        CancellationToken ct = TestContext.CancellationToken;
        var transportOptions = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=localhost;Database=sb_wave3_ut;Integrated Security=true;TrustServerCertificate=true;",
            SchemaName = "sb",
            Endpoints = { new EndpointTopologyDefinition("orders") },
        });
        TopologyModel model = TopologyModel.Build(transportOptions.Value.ToTopologyOptions());
        var topologyProvider = new StaticTopologyStateProvider(model);
        var catalogStore = new FakeReadinessCatalogStore();
        using var pipelineState = new ReceivePipelineState(transportOptions);
        using var lifetime = new StubHostLifetime();

        var healthCheck = new ServiceBrokerHealthCheck(
            topologyProvider,
            catalogStore,
            pipelineState,
            lifetime,
            Options.Create(new ServiceBrokerHealthCheckOptions
            {
                CheckTransmissionQueue = true,
                DegradedTransmissionQueueThreshold = 10,
                DegradedDeadLetterQueueThreshold = 5,
            }));

        // 1. Healthy
        catalogStore.Snapshot = new BrokerReadinessCatalogSnapshot(
            IsBrokerEnabled: true,
            QueueStatuses: new Dictionary<string, bool>(StringComparer.OrdinalIgnoreCase)
            {
                ["q_orders"] = true,
            },
            TransmissionQueueStats: (TotalCount: 2, ErrorCount: 0),
            DeadLetterQueueDepth: 1);
        HealthCheckResult healthy = await healthCheck.CheckHealthAsync(new HealthCheckContext(), ct);
        Assert.AreEqual(HealthStatus.Healthy, healthy.Status);

        // 2. Degraded (transmission errors)
        catalogStore.Snapshot = catalogStore.Snapshot with { TransmissionQueueStats = (TotalCount: 2, ErrorCount: 1) };
        HealthCheckResult txError = await healthCheck.CheckHealthAsync(new HealthCheckContext(), ct);
        Assert.AreEqual(HealthStatus.Degraded, txError.Status);
        Assert.Contains("transmission_status", txError.Description ?? string.Empty, StringComparison.OrdinalIgnoreCase);

        // 3. Degraded (transmission backlog threshold)
        catalogStore.Snapshot = catalogStore.Snapshot with { TransmissionQueueStats = (TotalCount: 10, ErrorCount: 0) };
        HealthCheckResult txBacklog = await healthCheck.CheckHealthAsync(new HealthCheckContext(), ct);
        Assert.AreEqual(HealthStatus.Degraded, txBacklog.Status);
        Assert.Contains("backlog", txBacklog.Description ?? string.Empty, StringComparison.OrdinalIgnoreCase);

        // 4. Degraded (DLQ depth threshold)
        catalogStore.Snapshot = catalogStore.Snapshot with
        {
            TransmissionQueueStats = (TotalCount: 0, ErrorCount: 0),
            DeadLetterQueueDepth = 5,
        };
        HealthCheckResult dlqDegraded = await healthCheck.CheckHealthAsync(new HealthCheckContext(), ct);
        Assert.AreEqual(HealthStatus.Degraded, dlqDegraded.Status);
        Assert.Contains("Dead-letter queue depth", dlqDegraded.Description ?? string.Empty, StringComparison.OrdinalIgnoreCase);

        // 5. Unhealthy (is_broker_enabled == false)
        catalogStore.Snapshot = new BrokerReadinessCatalogSnapshot(
            IsBrokerEnabled: false,
            QueueStatuses: new Dictionary<string, bool>(StringComparer.OrdinalIgnoreCase),
            TransmissionQueueStats: null,
            DeadLetterQueueDepth: null);
        HealthCheckResult brokerDisabled = await healthCheck.CheckHealthAsync(new HealthCheckContext(), ct);
        Assert.AreEqual(HealthStatus.Unhealthy, brokerDisabled.Status);
        Assert.Contains("is_broker_enabled = 0", brokerDisabled.Description ?? string.Empty, StringComparison.OrdinalIgnoreCase);

        // 6. Unhealthy (disabled queue in SQL catalog)
        catalogStore.Snapshot = new BrokerReadinessCatalogSnapshot(
            IsBrokerEnabled: true,
            QueueStatuses: new Dictionary<string, bool>(StringComparer.OrdinalIgnoreCase)
            {
                ["q_orders"] = false,
            },
            TransmissionQueueStats: (TotalCount: 0, ErrorCount: 0),
            DeadLetterQueueDepth: 0);
        HealthCheckResult queueDisabled = await healthCheck.CheckHealthAsync(new HealthCheckContext(), ct);
        Assert.AreEqual(HealthStatus.Unhealthy, queueDisabled.Status);
        Assert.Contains("q_orders", queueDisabled.Description ?? string.Empty, StringComparison.OrdinalIgnoreCase);
    }

    private static ReceivedClientDelivery CreateDelivery(IServiceProvider sp, string deliveryId, PolishItem item)
    {
        var serializer = (SystemTextJsonMessageSerializer)sp.GetRequiredService<IMessageSerializer>();
        MessageTypeRegistry registry = sp.GetRequiredService<MessageTypeRegistry>();
        ReadOnlyMemory<byte> payload = serializer.SerializeEnvelope(serializer.CreateEnvelope(item, registry, "caller"));
        return new ReceivedClientDelivery(
            deliveryId,
            payload,
            new ServiceBrokerReceiveInfo(deliveryId, Guid.NewGuid(), Guid.NewGuid(), 1, "svc", "c", 0, 0, DateTimeOffset.UtcNow.AddSeconds(30)),
            ExpectsResponse: false);
    }

    private sealed class ValidMessageTypeNameFormatter : IMessageTypeNameFormatter
    {
        public string FormatMessageType(Type messageType) => $"urn:custom:{messageType.Name.ToLowerInvariant()}";
    }

    private sealed class ValidEndpointNameFormatter : IEndpointNameFormatter
    {
        public string FormatEndpointName(Type consumerType) => $"custom-{consumerType.Name.ToLowerInvariant()}";
    }

    private sealed class NoParameterlessCtorMessageFormatter(string prefix) : IMessageTypeNameFormatter
    {
        public string FormatMessageType(Type messageType) => $"{prefix}:{messageType.Name}";
    }

    private sealed class NoParameterlessCtorEndpointFormatter(string prefix) : IEndpointNameFormatter
    {
        public string FormatEndpointName(Type consumerType) => $"{prefix}:{consumerType.Name}";
    }

    private abstract class AbstractMessageFormatter : IMessageTypeNameFormatter
    {
        public abstract string FormatMessageType(Type messageType);
    }

    private sealed class ThrowingEndpointFormatter : IEndpointNameFormatter
    {
        public ThrowingEndpointFormatter() => throw new InvalidOperationException("custom formatter boom");

        public string FormatEndpointName(Type consumerType) => consumerType.Name;
    }

    [MessageType("urn:message:polish:item:v1")]
    private sealed record PolishItem(string Value);

    private sealed class NoOpItemConsumer : IConsumer<PolishItem>
    {
        public Task ConsumeAsync(ConsumeContext<PolishItem> context, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;
    }

    private sealed record ConsumerGate(
        TaskCompletionSource Started,
        TaskCompletionSource Release,
        TaskCompletionSource<bool> CancelObserved);

    private sealed class GatedCancelObservingConsumer(ConsumerGate gate) : IConsumer<PolishItem>
    {
        public async Task ConsumeAsync(ConsumeContext<PolishItem> context, CancellationToken cancellationToken = default)
        {
            gate.Started.TrySetResult();
            using var reg = cancellationToken.Register(() => gate.CancelObserved.TrySetResult(true));
            try
            {
                await gate.Release.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
                gate.CancelObserved.TrySetResult(false);
            }
            catch (OperationCanceledException)
            {
                gate.CancelObserved.TrySetResult(true);
                throw;
            }
        }
    }

    private sealed class EventChannelConsumeStream : IBrokerConsumeStream
    {
        private readonly Channel<ConsumeServerEvent> _events = Channel.CreateUnbounded<ConsumeServerEvent>();
        private readonly TaskCompletionSource _drainSent = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _disposed = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task DrainSent => _drainSent.Task;
        public Task DisposedTask => _disposed.Task;
        public ConcurrentQueue<DeliverySettlementRequest> Settlements { get; } = new();
        public ConcurrentQueue<string> Heartbeats { get; } = new();

        public void PushEvent(ConsumeServerEvent serverEvent) => _events.Writer.TryWrite(serverEvent);
        public void CompleteEvents() => _events.Writer.TryComplete();
        public void FailEvents(Exception error) => _events.Writer.TryComplete(error);

        public async IAsyncEnumerable<ConsumeServerEvent> ReadEventsAsync(
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await foreach (ConsumeServerEvent item in _events.Reader.ReadAllAsync(cancellationToken).ConfigureAwait(false))
            {
                yield return item;
            }
        }

        public Task SendSettlementAsync(DeliverySettlementRequest settlement, CancellationToken cancellationToken)
        {
            Settlements.Enqueue(settlement);
            return Task.CompletedTask;
        }

        public Task GrantCreditsAsync(int additionalCredits, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task SendHeartbeatAsync(string deliveryId, CancellationToken cancellationToken)
        {
            Heartbeats.Enqueue(deliveryId);
            return Task.CompletedTask;
        }

        public Task SendDrainAsync(CancellationToken cancellationToken)
        {
            _drainSent.TrySetResult();
            return Task.CompletedTask;
        }

        public Task CompleteRequestsAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public ValueTask DisposeAsync()
        {
            _events.Writer.TryComplete();
            _disposed.TrySetResult();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class SingleStreamTransport(IBrokerConsumeStream stream) : IBrokerGrpcTransport
    {
        public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.FromResult(false);
        public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task<int> PublishAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) => Task.FromResult(0);
        public Task PublishBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task<ScheduledTransportResult> ScheduleMessageAsync(ScheduledTransportMessage message, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<bool> CancelScheduledMessageAsync(Guid tokenId, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportHandle> UpsertRecurringScheduleAsync(RecurringScheduleTransportRequest request, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportActionResult> PauseRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportActionResult> ResumeRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportTriggerResult> TriggerRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<bool> DeleteRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException(); public Task<BrokerRequestTransportResponse> RequestAsync(string? destinationEndpoint, Guid requestMessageId, ReadOnlyMemory<byte> requestEnvelopeJsonUtf8, TimeSpan timeout, CancellationToken cancellationToken) =>
            throw new NotSupportedException();
        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default) =>
            Task.FromResult(stream);
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class NoOpTransport : IBrokerGrpcTransport
    {
        public Task<bool> UnregisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.FromResult(false);
        public Task RegisterEndpointAsync(ClientEndpointRegistration endpoint, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task SendBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task<int> PublishAsync(OutgoingTransportMessage message, CancellationToken cancellationToken) => Task.FromResult(0);
        public Task PublishBatchAsync(IReadOnlyList<OutgoingTransportMessage> messages, CancellationToken cancellationToken) => Task.CompletedTask;
        public Task<ScheduledTransportResult> ScheduleMessageAsync(ScheduledTransportMessage message, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<bool> CancelScheduledMessageAsync(Guid tokenId, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportHandle> UpsertRecurringScheduleAsync(RecurringScheduleTransportRequest request, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportActionResult> PauseRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportActionResult> ResumeRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<RecurringScheduleTransportTriggerResult> TriggerRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException();
        public Task<bool> DeleteRecurringScheduleAsync(string scheduleKey, CancellationToken cancellationToken) => throw new NotSupportedException(); public Task<BrokerRequestTransportResponse> RequestAsync(string? destinationEndpoint, Guid requestMessageId, ReadOnlyMemory<byte> requestEnvelopeJsonUtf8, TimeSpan timeout, CancellationToken cancellationToken) =>
            throw new NotSupportedException();
        public Task<IBrokerConsumeStream> OpenConsumeStreamAsync(
            ClientEndpointRegistration endpoint,
            CancellationToken cancellationToken,
            CancellationToken handshakeCancellationToken = default) =>
            throw new NotSupportedException();
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class FakeSqlErrorException(int sqlErrorNumber, string message)
        : Exception(message), ISqlErrorCodeProvider
    {
        public int SqlErrorNumber { get; } = sqlErrorNumber;
    }

    private sealed class EndConversationStubTransport(Exception? endConversationException = null) : IServiceBrokerTransport
    {
        public int EndCalls { get; private set; }

        public Task<Guid> BeginDialogAsync(IBrokerTransactionContext transaction, string fromServiceUri, string toServiceUri, string contractUri, bool enableEncryption = false, int? lifetimeSeconds = null, string? brokerInstanceSpecifier = null, Guid? relatedConversationGroupId = null, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task SendAsync(IBrokerTransactionContext transaction, Guid conversationHandle, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task SendMulticastAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, string messageTypeUri, ReadOnlyMemory<byte> messageBody, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task LockConversationsAsync(IBrokerTransactionContext transaction, IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task<IReadOnlyList<ReceivedBrokerMessage>> ReceiveBatchAsync(IBrokerTransactionContext transaction, string schemaName, string queueName, int batchSize, int waitTimeoutMs, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task EndConversationAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int? errorCode = null, string? errorDescription = null, CancellationToken cancellationToken = default)
        {
            EndCalls++;
            if (endConversationException is not null)
            {
                return Task.FromException(endConversationException);
            }

            return Task.CompletedTask;
        }

        public Task BeginConversationTimerAsync(IBrokerTransactionContext transaction, Guid conversationHandle, int timeoutSeconds, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
    }

    private sealed class NoOpTransactionContext : IBrokerTransactionContext
    {
        public Task CommitAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task RollbackAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task SafeRollbackAsync() => Task.CompletedTask;
        public Task SavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<bool> TryRollbackToSavepointAsync(string savepointName, CancellationToken cancellationToken = default) => Task.FromResult(true);
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class NoOpTransactionFactory : IBrokerTransactionFactory
    {
        public ValueTask<IBrokerConnectionSession> OpenSessionAsync(bool ensureXactAbortOff = false, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public ValueTask<IBrokerTransactionContext> BeginTransactionAsync(CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public ValueTask<IBrokerTransactionContext> BeginAutonomousTransactionAsync(CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task ExecuteAutonomousAsync(Func<IBrokerTransactionContext, CancellationToken, Task> action, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public Task<TResult> ExecuteAutonomousAsync<TResult>(Func<IBrokerTransactionContext, CancellationToken, Task<TResult>> action, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
    }

    private sealed class NoOpDialogPoolStore : IDialogPoolStore
    {
        public Task DeleteByConversationHandleAsync(IBrokerTransactionContext transaction, string schemaName, Guid conversationHandle, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<PersistedDialogSlot?> TryReadActiveSlotForUpdateAsync(IBrokerTransactionContext transaction, string schemaName, string initiatorService, string targetService, int slotIndex, CancellationToken cancellationToken = default) => Task.FromResult<PersistedDialogSlot?>(null);
        public Task<bool> TryInsertSlotAsync(IBrokerTransactionContext transaction, string schemaName, string initiatorService, string targetService, int slotIndex, Guid conversationHandle, DateTime createdAtUtc, DateTime expiresAtUtc, int messageCount, CancellationToken cancellationToken = default) => Task.FromResult(true);
        public Task UpsertSlotAsync(IBrokerTransactionContext transaction, string schemaName, string initiatorService, string targetService, int slotIndex, Guid conversationHandle, DateTime createdAtUtc, DateTime expiresAtUtc, int messageCount, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task DeleteByInitiatorAsync(string schemaName, string initiatorService, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task DeleteSlotIfHandleMatchesAsync(string schemaName, string initiatorService, string targetService, int slotIndex, Guid conversationHandle, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<IReadOnlyList<Guid>> DeleteByTargetAndReturnHandlesAsync(string schemaName, string targetService, CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlyList<Guid>>([]);
        public Task<Guid> GetServiceBrokerGuidAsync(CancellationToken cancellationToken = default) => Task.FromResult(Guid.Empty);
        public Task<IReadOnlySet<Guid>> GetHealthyConversationHandlesAsync(IReadOnlyList<Guid> conversationHandles, CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlySet<Guid>>(new HashSet<Guid>());
        public Task<IReadOnlyList<Guid>> DeleteCrossDatabaseDialogsAndReturnHandlesAsync(IBrokerTransactionContext transaction, string schemaName, IReadOnlySet<string> excludedRemoteTargetServices, CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlyList<Guid>>([]);
        public Task<IReadOnlySet<string>> GetExistingServiceUrisAsync(IBrokerTransactionContext transaction, IReadOnlyList<string> serviceUris, CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlySet<string>>(new HashSet<string>(StringComparer.OrdinalIgnoreCase));
    }

    private sealed class StaticTopologyStateProvider(ITopologyModel model) : ITopologyStateProvider
    {
        public string ServiceInstanceId => "wave3-ut-instance";
        public ITopologyModel CurrentModel => model;
        public bool IsInitialized => true;
        public Task InitializeAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<EndpointTopologyModel> RegisterEndpointAsync(string endpointName, bool enableNativePoisonHandling = true, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();
        public string ResolveTargetServiceUri(string endpointName) => throw new NotSupportedException();
        public bool TryExtractEndpointName(string serviceUri, [NotNullWhen(true)] out string? endpointName) =>
            TopologyModel.TryExtractEndpointSlugFromServiceUri(serviceUri, out endpointName);
    }

    private sealed class FakeReadinessCatalogStore : IBrokerCatalogStore
    {
        public string TargetDescription => "fake-sql/sb_wave3_ut";

        public BrokerReadinessCatalogSnapshot Snapshot { get; set; } = new(
            IsBrokerEnabled: true,
            QueueStatuses: new Dictionary<string, bool>(StringComparer.OrdinalIgnoreCase),
            TransmissionQueueStats: null,
            DeadLetterQueueDepth: null);

        public Task<BrokerDiagnosticsCatalogSnapshot> ReadDiagnosticsSnapshotAsync(
            string schemaName,
            int maxTransmissionQueueErrors,
            CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public Task<BrokerReadinessCatalogSnapshot> ReadReadinessSnapshotAsync(
            string schemaName,
            bool checkTransmissionQueue,
            bool checkDeadLetterDepth,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(Snapshot);
    }

    private sealed class StubHostLifetime : IHostApplicationLifetime, IDisposable
    {
        private readonly CancellationTokenSource _stopping = new();
        public CancellationToken ApplicationStarted => CancellationToken.None;
        public CancellationToken ApplicationStopping => _stopping.Token;
        public CancellationToken ApplicationStopped => CancellationToken.None;
        public void StopApplication() => _stopping.Cancel();
        public void Dispose() => _stopping.Dispose();
    }

    private sealed class CancelingTopologyStateProvider(CancellationTokenSource cts) : ITopologyStateProvider
    {
        public string ServiceInstanceId => "test-instance";
        public ITopologyModel CurrentModel => throw new InvalidOperationException("Should not access CurrentModel when cancelled.");
        public bool IsInitialized => false;

        public async Task InitializeAsync(CancellationToken cancellationToken = default)
        {
            await cts.CancelAsync().ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
        }

        public Task<EndpointTopologyModel> RegisterEndpointAsync(string endpointName, bool enableNativePoisonHandling = true, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public string ResolveTargetServiceUri(string endpointName) => throw new NotSupportedException();

        public bool TryExtractEndpointName(string serviceUri, [NotNullWhen(true)] out string? endpointName) =>
            TopologyModel.TryExtractEndpointSlugFromServiceUri(serviceUri, out endpointName);
    }

    private sealed class RecordingLoggerProvider : ILoggerProvider
    {
        public ConcurrentQueue<(string Category, LogLevel Level, EventId EventId, string Message)> Entries { get; } = new();

        public ILogger CreateLogger(string categoryName) => new RecordingLogger(categoryName, Entries);

        public ILogger<T> CreateTypedLogger<T>() => new TypedRecordingLogger<T>(Entries);

        public void Dispose()
        {
        }

        private sealed class RecordingLogger(
            string categoryName,
            ConcurrentQueue<(string Category, LogLevel Level, EventId EventId, string Message)> entries) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter) =>
                entries.Enqueue((categoryName, logLevel, eventId, formatter(state, exception)));
        }

        private sealed class TypedRecordingLogger<T>(
            ConcurrentQueue<(string Category, LogLevel Level, EventId EventId, string Message)> entries) : ILogger<T>
        {
            private readonly string _categoryName = typeof(T).FullName ?? typeof(T).Name;

            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter) =>
                entries.Enqueue((_categoryName, logLevel, eventId, formatter(state, exception)));
        }
    }
}
