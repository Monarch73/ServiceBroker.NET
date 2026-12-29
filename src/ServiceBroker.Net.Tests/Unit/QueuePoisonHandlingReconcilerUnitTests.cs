using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Topology;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests for <see cref="QueuePoisonHandlingReconciler"/> and <see cref="QueuePoisonHandlingReconcilerWorker"/>
/// covering clean shutdown, transient connection outage recovery, live topology reads, and non-AutoCreate no-op behavior.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class QueuePoisonHandlingReconcilerUnitTests
{
    public TestContext TestContext { get; set; } = null!;

    [TestMethod]
    public async Task Worker_StopsCleanlyOnShutdown()
    {
        var connFactory = new StubSqlConnectionFactory();
        var reconciler = new QueuePoisonHandlingReconciler(connFactory);
        var state = new MutableTopologyStateProvider(CreateModel("ep-a"));
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=unused;Database=unused;",
            ProvisioningMode = ProvisioningMode.AutoCreate,
        });
        using var loggerFactory = LoggerFactory.Create(static _ => { });
        using var worker = new QueuePoisonHandlingReconcilerWorker(
            state,
            reconciler,
            options,
            loggerFactory.CreateLogger<QueuePoisonHandlingReconcilerWorker>(),
            retryInterval: TimeSpan.FromSeconds(10));

        await worker.StartAsync(TestContext.CancellationToken);
        await Task.Delay(TimeSpan.FromMilliseconds(50), TestContext.CancellationToken);

        var stopSw = System.Diagnostics.Stopwatch.StartNew();
        await worker.StopAsync(TestContext.CancellationToken);
        stopSw.Stop();

        Assert.IsLessThan(2_000, stopSw.ElapsedMilliseconds, "Worker must stop promptly on host shutdown.");
        Assert.AreEqual(0, connFactory.AttemptCount, "Worker should not open SQL connections when no queues are deferred.");
    }

    [TestMethod]
    public async Task Worker_DoesNothingWhenProvisioningModeIsNotAutoCreate()
    {
        var connFactory = new StubSqlConnectionFactory();
        var reconciler = new QueuePoisonHandlingReconciler(connFactory);
        await reconciler.ReconcileModelAsync(
            existingConnection: null,
            CreateModel("ep-a"),
            timeBudget: TimeSpan.FromSeconds(2),
            isBackgroundPass: false,
            TestContext.CancellationToken);

        Assert.IsTrue(reconciler.HasPendingWork, "Failed initial read must schedule background rescan.");

        var state = new MutableTopologyStateProvider(CreateModel("ep-a"));
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=unused;Database=unused;",
            ProvisioningMode = ProvisioningMode.ValidateOnly,
        });
        using var loggerFactory = LoggerFactory.Create(static _ => { });
        using var worker = new QueuePoisonHandlingReconcilerWorker(
            state,
            reconciler,
            options,
            loggerFactory.CreateLogger<QueuePoisonHandlingReconcilerWorker>(),
            retryInterval: TimeSpan.FromMilliseconds(20));

        await worker.StartAsync(TestContext.CancellationToken);
        await Task.Delay(TimeSpan.FromMilliseconds(100), TestContext.CancellationToken);
        await worker.StopAsync(TestContext.CancellationToken);

        Assert.AreEqual(1, connFactory.AttemptCount, "ValidateOnly mode must not run background ALTER QUEUE attempts.");
    }

    [TestMethod]
    [DataRow(ProvisioningMode.ValidateOnly)]
    [DataRow(ProvisioningMode.None)]
    public async Task Worker_InValidateOnlyAndNone_RetriesOnlyDeferredTemporaryWorkAndSkipsDurableRescan(ProvisioningMode mode)
    {
        var loggerProvider = new RecordingLoggerProvider();
        using var loggerFactory = LoggerFactory.Create(b => b.AddProvider(loggerProvider));
        var connFactory = new StubSqlConnectionFactory
        {
            FailWith = new InvalidOperationException("Simulated SQL outage."),
        };
        var reconciler = new QueuePoisonHandlingReconciler(
            connFactory,
            loggerFactory.CreateLogger<QueuePoisonHandlingReconciler>());

        // Queue a durable full rescan; non-AutoCreate worker must NOT act on it.
        await reconciler.ReconcileModelAsync(
            existingConnection: null,
            CreateModel("ep-durable"),
            timeBudget: TimeSpan.FromSeconds(2),
            isBackgroundPass: false,
            TestContext.CancellationToken);
        Assert.IsTrue(reconciler.HasPendingWork);
        Assert.IsFalse(reconciler.HasPendingTemporaryWork);

        var state = new MutableTopologyStateProvider(CreateModel("ep-durable"));
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=unused;Database=unused;",
            ProvisioningMode = mode,
        });

        using var worker = new QueuePoisonHandlingReconcilerWorker(
            state,
            reconciler,
            options,
            loggerFactory.CreateLogger<QueuePoisonHandlingReconcilerWorker>(),
            retryInterval: TimeSpan.FromMilliseconds(20));

        await worker.StartAsync(TestContext.CancellationToken);
        try
        {
            await Task.Delay(TimeSpan.FromMilliseconds(100), TestContext.CancellationToken);
            Assert.AreEqual(1, connFactory.AttemptCount, $"{mode} must not run durable background rescans.");
            Assert.AreEqual(0, state.CurrentModelReadCount, $"{mode} must never read durable CurrentModel.");

            // Now defer a temporary endpoint via a transient failure in ReconcileSingleQueueAsync.
            bool liveState = await reconciler.ReconcileSingleQueueAsync(
                "sb",
                "q_tmp_unit_0001",
                expectedEnabled: false,
                onDeferredAltered: null,
                TestContext.CancellationToken);
            Assert.IsFalse(liveState, "When connection fails before reading actual state, ReconcileSingleQueueAsync returns expectedEnabled.");
            Assert.IsTrue(reconciler.HasPendingTemporaryWork, "Transient failure during single-queue reconcile must defer temporary retry.");
            Assert.IsTrue(loggerProvider.Entries.Any(static e => e.EventId == ServiceBrokerLogEventIds.QueuePoisonMessageHandlingAlterDeferred));

            await WaitForConditionAsync(
                () => loggerProvider.Entries.Any(static e => e.EventId == ServiceBrokerLogEventIds.QueuePoisonReconcilerTransientOutage),
                TimeSpan.FromSeconds(5),
                TestContext.CancellationToken);
            Assert.AreEqual(0, state.CurrentModelReadCount, $"{mode} must never touch durable CurrentModel even while retrying temporary queues.");
            Assert.IsTrue(reconciler.HasPendingTemporaryWork, "Deferred temporary queue must remain pending during SQL outage.");
        }
        finally
        {
            await worker.StopAsync(TestContext.CancellationToken);
        }
    }

    [TestMethod]
    public async Task Worker_SurvivesConnectionErrorsUsesCurrentTopologyAndLogsOutageAndRecovery()
    {
        var loggerProvider = new RecordingLoggerProvider();
        using var loggerFactory = LoggerFactory.Create(b => b.AddProvider(loggerProvider));
        var connFactory = new StubSqlConnectionFactory
        {
            FailWith = new InvalidOperationException("Simulated SQL outage."),
        };
        var reconciler = new QueuePoisonHandlingReconciler(
            connFactory,
            loggerFactory.CreateLogger<QueuePoisonHandlingReconciler>());

        // Force initial full rescan pending flag via failed startup read.
        await reconciler.ReconcileModelAsync(
            existingConnection: null,
            CreateModel("ep-initial"),
            timeBudget: TimeSpan.FromSeconds(2),
            isBackgroundPass: false,
            TestContext.CancellationToken);
        Assert.IsTrue(reconciler.HasPendingWork);
        Assert.IsTrue(loggerProvider.Entries.Any(static e => e.EventId == ServiceBrokerLogEventIds.QueuePoisonMessageHandlingAlterFailed));

        var state = new MutableTopologyStateProvider(CreateModel("ep-initial"));
        var options = Options.Create(new SqlServerTransportOptions
        {
            ConnectionString = "Server=unused;Database=unused;",
            ProvisioningMode = ProvisioningMode.AutoCreate,
        });

        using var worker = new QueuePoisonHandlingReconcilerWorker(
            state,
            reconciler,
            options,
            loggerFactory.CreateLogger<QueuePoisonHandlingReconcilerWorker>(),
            retryInterval: TimeSpan.FromMilliseconds(25));

        await worker.StartAsync(TestContext.CancellationToken);
        try
        {
            // Wait until the worker logs at least one transient outage warning (EventId 4017) while still running.
            await WaitForConditionAsync(
                () => loggerProvider.Entries.Any(static e => e.EventId == ServiceBrokerLogEventIds.QueuePoisonReconcilerTransientOutage),
                TimeSpan.FromSeconds(5),
                TestContext.CancellationToken);

            // Dynamically update the live topology snapshot to confirm CurrentModel is read on each tick.
            state.UpdateModel(CreateModel("ep-initial", "ep-dynamic"));
            Assert.IsTrue(state.CurrentModel.Endpoints.Any(static e => e.EndpointName == "ep-dynamic"));

            int readsBefore = state.CurrentModelReadCount;
            await WaitForConditionAsync(
                () => state.CurrentModelReadCount > readsBefore,
                TimeSpan.FromSeconds(5),
                TestContext.CancellationToken);

            Assert.IsTrue(reconciler.HasPendingWork, "Pending flag must stay set while background passes keep failing.");
        }
        finally
        {
            await worker.StopAsync(TestContext.CancellationToken);
        }
    }

    private static TopologyModel CreateModel(params string[] endpoints)
    {
        var opts = new TopologyOptions { ProvisioningMode = ProvisioningMode.AutoCreate };
        foreach (string endpoint in endpoints)
        {
            opts.Endpoints.Add(new EndpointTopologyDefinition(endpoint));
        }

        return TopologyModel.Build(opts);
    }

    private static async Task WaitForConditionAsync(Func<bool> condition, TimeSpan timeout, CancellationToken ct)
    {
        var deadline = DateTimeOffset.UtcNow.Add(timeout);
        while (DateTimeOffset.UtcNow < deadline)
        {
            if (condition())
            {
                return;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(15), ct).ConfigureAwait(false);
        }

        Assert.Fail($"Condition was not met within {timeout.TotalSeconds:F1}s.");
    }

    private sealed class StubSqlConnectionFactory : ISqlConnectionFactory
    {
        private int _attempts;

        public Exception? FailWith { get; set; }

        public int AttemptCount => Volatile.Read(ref _attempts);

        public ValueTask<SqlConnection> CreateOpenConnectionAsync(CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _attempts);
            if (FailWith is not null)
            {
                return ValueTask.FromException<SqlConnection>(FailWith);
            }

            return ValueTask.FromException<SqlConnection>(new InvalidOperationException("No SQL Server in unit test."));
        }

        public string DescribeTarget() => "stub/unit";
    }

    private sealed class MutableTopologyStateProvider(TopologyModel initialModel) : ITopologyStateProvider
    {
        private TopologyModel _model = initialModel;
        private int _readCount;

        public string ServiceInstanceId => "unit-inst";

        public bool IsInitialized => true;

        public int CurrentModelReadCount => Volatile.Read(ref _readCount);

        public ITopologyModel CurrentModel
        {
            get
            {
                Interlocked.Increment(ref _readCount);
                return Volatile.Read(ref _model);
            }
        }

        public void UpdateModel(TopologyModel model) => Volatile.Write(ref _model, model);

        public Task InitializeAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task<EndpointTopologyModel> RegisterEndpointAsync(string endpointName, bool enableNativePoisonHandling = false, CancellationToken cancellationToken = default) =>
            throw new NotSupportedException();

        public string ResolveTargetServiceUri(string endpointName) =>
            TopologyModel.FormatEndpointServiceUri(_model.ServicePrefix, endpointName);

        public bool TryExtractEndpointName(string serviceUri, [NotNullWhen(true)] out string? endpointName) =>
            TopologyModel.TryExtractEndpointSlugFromServiceUri(serviceUri, out endpointName);
    }

    private sealed class RecordingLoggerProvider : ILoggerProvider
    {
        public ConcurrentQueue<(LogLevel Level, int EventId, string Message)> Entries { get; } = new();

        public ILogger CreateLogger(string categoryName) => new RecordingLogger(Entries);

        public void Dispose()
        {
        }

        private sealed class RecordingLogger(ConcurrentQueue<(LogLevel, int, string)> entries) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter) =>
                entries.Enqueue((logLevel, eventId.Id, formatter(state, exception)));
        }
    }
}
