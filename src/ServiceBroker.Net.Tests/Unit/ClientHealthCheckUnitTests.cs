using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using ServiceBroker.Net.Client;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Client.Health;
using ServiceBroker.Net.Client.Runtime;
using ServiceBroker.Net.Messaging;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Wave 3 unit tests verifying <see cref="IEndpointStreamStateProvider"/>,
/// <see cref="EndpointStreamStateTracker"/>, isolated <see cref="ServiceBrokerClientHealthCheck"/> behavior,
/// DI decoupling from concrete <see cref="ServiceBrokerClientHostedService"/>, and builder guards.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ClientHealthCheckUnitTests
{
    public TestContext TestContext { get; set; } = null!;

    // -------------------------------------------------------------------------
    // 1. Isolated ServiceBrokerClientHealthCheck behavior with fake provider
    // -------------------------------------------------------------------------

    [TestMethod]
    public void ServiceBrokerClientHealthCheck_Constructor_ThrowsOnNullArguments()
    {
        ClientConfigurationSnapshot config = CreateSnapshot();
        var provider = new FakeEndpointStreamStateProvider();

        Assert.ThrowsExactly<ArgumentNullException>(() => new ServiceBrokerClientHealthCheck(null!, provider));
        Assert.ThrowsExactly<ArgumentNullException>(() => new ServiceBrokerClientHealthCheck(config, null!));
    }

    [TestMethod]
    public async Task CheckHealthAsync_ProducerOnly_ReturnsHealthyWithoutQueryingStateProvider()
    {
        ClientConfigurationSnapshot config = CreateSnapshot(endpointNames: []);
        var provider = new FakeEndpointStreamStateProvider();
        var check = new ServiceBrokerClientHealthCheck(config, provider);

        HealthCheckResult result = await check.CheckHealthAsync(new HealthCheckContext(), TestContext.CancellationToken);

        Assert.AreEqual(HealthStatus.Healthy, result.Status);
        Assert.AreEqual(0, provider.GetEndpointStatesCallCount);
        Assert.AreEqual(0, result.Data["endpointCount"]);
        Assert.AreEqual("ut-client", result.Data["applicationName"]);
    }

    [TestMethod]
    public async Task CheckHealthAsync_AllEndpointsConnected_ReturnsHealthy()
    {
        ClientConfigurationSnapshot config = CreateSnapshot("orders", "billing");
        var provider = new FakeEndpointStreamStateProvider(new Dictionary<string, EndpointStreamState>(StringComparer.OrdinalIgnoreCase)
        {
            ["orders"] = EndpointStreamState.Connected,
            ["billing"] = EndpointStreamState.Connected,
        });
        var check = new ServiceBrokerClientHealthCheck(config, provider);

        HealthCheckResult result = await check.CheckHealthAsync(new HealthCheckContext(), TestContext.CancellationToken);

        Assert.AreEqual(HealthStatus.Healthy, result.Status);
        Assert.AreEqual(1, provider.GetEndpointStatesCallCount);
        Assert.AreEqual("Connected", result.Data["endpoint:orders"]);
        Assert.AreEqual("Connected", result.Data["endpoint:billing"]);
    }

    [TestMethod]
    public async Task CheckHealthAsync_MixedConnectedAndNonConnected_ReturnsDegraded()
    {
        ClientConfigurationSnapshot config = CreateSnapshot("orders", "billing", "audit");
        var provider = new FakeEndpointStreamStateProvider(new Dictionary<string, EndpointStreamState>(StringComparer.OrdinalIgnoreCase)
        {
            ["orders"] = EndpointStreamState.Connected,
            ["billing"] = EndpointStreamState.Reconnecting,
            // "audit" omitted -> treated as Stopped
        });
        var check = new ServiceBrokerClientHealthCheck(config, provider);

        HealthCheckResult result = await check.CheckHealthAsync(new HealthCheckContext(), TestContext.CancellationToken);

        Assert.AreEqual(HealthStatus.Degraded, result.Status);
        Assert.Contains("1/3 connected", result.Description!, StringComparison.Ordinal);
        Assert.Contains("1 reconnecting", result.Description!, StringComparison.Ordinal);
        Assert.Contains("1 stopped", result.Description!, StringComparison.Ordinal);
        Assert.AreEqual("Connected", result.Data["endpoint:orders"]);
        Assert.AreEqual("Reconnecting", result.Data["endpoint:billing"]);
        Assert.AreEqual("Stopped", result.Data["endpoint:audit"]);
    }

    [TestMethod]
    public async Task CheckHealthAsync_AllReconnecting_ReturnsUnhealthy()
    {
        ClientConfigurationSnapshot config = CreateSnapshot("orders", "billing");
        var provider = new FakeEndpointStreamStateProvider(new Dictionary<string, EndpointStreamState>(StringComparer.OrdinalIgnoreCase)
        {
            ["orders"] = EndpointStreamState.Reconnecting,
            ["billing"] = EndpointStreamState.Reconnecting,
        });
        var check = new ServiceBrokerClientHealthCheck(config, provider);

        HealthCheckResult result = await check.CheckHealthAsync(new HealthCheckContext(), TestContext.CancellationToken);

        Assert.AreEqual(HealthStatus.Unhealthy, result.Status);
        Assert.Contains("reconnecting", result.Description!, StringComparison.OrdinalIgnoreCase);
    }

    [TestMethod]
    public async Task CheckHealthAsync_AllStoppedOrMissing_ReturnsUnhealthy()
    {
        ClientConfigurationSnapshot config = CreateSnapshot("orders", "billing");
        var provider = new FakeEndpointStreamStateProvider(new Dictionary<string, EndpointStreamState>(StringComparer.OrdinalIgnoreCase)
        {
            ["orders"] = EndpointStreamState.Stopped,
        });
        var check = new ServiceBrokerClientHealthCheck(config, provider);

        HealthCheckResult result = await check.CheckHealthAsync(new HealthCheckContext(), TestContext.CancellationToken);

        Assert.AreEqual(HealthStatus.Unhealthy, result.Status);
        Assert.Contains("stopped (2/2)", result.Description!, StringComparison.Ordinal);
    }

    [TestMethod]
    public async Task CheckHealthAsync_MixedReconnectingAndStopped_ReturnsUnhealthy()
    {
        ClientConfigurationSnapshot config = CreateSnapshot("orders", "billing");
        var provider = new FakeEndpointStreamStateProvider(new Dictionary<string, EndpointStreamState>(StringComparer.OrdinalIgnoreCase)
        {
            ["orders"] = EndpointStreamState.Reconnecting,
            ["billing"] = EndpointStreamState.Stopped,
        });
        var check = new ServiceBrokerClientHealthCheck(config, provider);

        HealthCheckResult result = await check.CheckHealthAsync(new HealthCheckContext(), TestContext.CancellationToken);

        Assert.AreEqual(HealthStatus.Unhealthy, result.Status);
        Assert.Contains("1 reconnecting, 1 stopped of 2", result.Description!, StringComparison.Ordinal);
    }

    [TestMethod]
    public async Task CheckHealthAsync_RedactsCredentialsFromServiceAddress()
    {
        ClientConfigurationSnapshot config = CreateSnapshot(
            serviceAddress: new Uri("http://user:SuperSecret@broker:5001"),
            endpointNames: ["orders"]);
        var provider = new FakeEndpointStreamStateProvider(new Dictionary<string, EndpointStreamState>(StringComparer.OrdinalIgnoreCase)
        {
            ["orders"] = EndpointStreamState.Connected,
        });
        var check = new ServiceBrokerClientHealthCheck(config, provider);

        HealthCheckResult result = await check.CheckHealthAsync(new HealthCheckContext(), TestContext.CancellationToken);

        Assert.AreEqual(HealthStatus.Healthy, result.Status);
        string serviceAddressData = result.Data["serviceAddress"]?.ToString() ?? string.Empty;
        Assert.DoesNotContain("SuperSecret", serviceAddressData, StringComparison.Ordinal);
        Assert.DoesNotContain("SuperSecret", result.Description!, StringComparison.Ordinal);
    }

    // -------------------------------------------------------------------------
    // 2. DI Registration & Decoupling Invariants
    // -------------------------------------------------------------------------

    [TestMethod]
    public async Task AddServiceBrokerClient_DoesNotRegisterConcreteHostedServiceAndSharesTrackerSingleton()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = new Uri("http://localhost:5001");
                opt.ApplicationName = "di-decouple-test";
            });
            cfg.ReceiveEndpoint("orders", ep => ep.ConfigureConsumer<NoOpHealthTestConsumer>());
        });
        services.AddHealthChecks().AddServiceBrokerClientHealthCheck();

        Assert.IsFalse(
            services.Any(d => d.ServiceType == typeof(ServiceBrokerClientHostedService)),
            "ServiceBrokerClientHostedService must not be registered directly as a concrete singleton service type.");

        await using ServiceProvider sp = services.BuildServiceProvider(
            new ServiceProviderOptions { ValidateScopes = true, ValidateOnBuild = true });

        Assert.IsNull(sp.GetService<ServiceBrokerClientHostedService>());

        ServiceBrokerClientHostedService hosted = sp.GetServices<IHostedService>()
            .OfType<ServiceBrokerClientHostedService>()
            .Single();
        Assert.IsNotNull(hosted);

        EndpointStreamStateTracker tracker = sp.GetRequiredService<EndpointStreamStateTracker>();
        IEndpointStreamStateProvider stateProvider = sp.GetRequiredService<IEndpointStreamStateProvider>();
        Assert.AreSame(tracker, stateProvider);
    }

    [TestMethod]
    public async Task AddServiceBrokerClientHealthCheck_HonorsPreRegisteredFakeStateProviderWithoutRunningHostedService()
    {
        var fakeProvider = new FakeEndpointStreamStateProvider(new Dictionary<string, EndpointStreamState>(StringComparer.OrdinalIgnoreCase)
        {
            ["orders"] = EndpointStreamState.Connected,
        });

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IEndpointStreamStateProvider>(fakeProvider);
        services.AddServiceBrokerClient(cfg =>
        {
            cfg.UseBrokerService(opt =>
            {
                opt.ServiceAddress = new Uri("http://localhost:5001");
                opt.ApplicationName = "fake-provider-override";
            });
            cfg.ReceiveEndpoint("orders", ep => ep.ConfigureConsumer<NoOpHealthTestConsumer>());
        });
        services.AddHealthChecks().AddServiceBrokerClientHealthCheck();

        await using ServiceProvider sp = services.BuildServiceProvider(
            new ServiceProviderOptions { ValidateScopes = true, ValidateOnBuild = true });

        Assert.AreSame(fakeProvider, sp.GetRequiredService<IEndpointStreamStateProvider>());

        HealthCheckService healthCheckService = sp.GetRequiredService<HealthCheckService>();
        HealthReport report = await healthCheckService.CheckHealthAsync(TestContext.CancellationToken);

        Assert.AreEqual(HealthStatus.Healthy, report.Status);
        Assert.AreEqual(1, fakeProvider.GetEndpointStatesCallCount);
    }

    // -------------------------------------------------------------------------
    // 3. DIP/ISP Reflection Guard
    // -------------------------------------------------------------------------

    [TestMethod]
    public void ServiceBrokerClientHealthCheck_DependsOnlyOnStateProviderAbstractionNotHostedService()
    {
        Type healthCheckType = typeof(ServiceBrokerClientHealthCheck);

        ConstructorInfo[] constructors = healthCheckType.GetConstructors(
            BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance);
        Assert.IsNotEmpty(constructors);

        foreach (ConstructorInfo ctor in constructors)
        {
            ParameterInfo[] parameters = ctor.GetParameters();
            Assert.IsFalse(
                parameters.Any(p => p.ParameterType == typeof(ServiceBrokerClientHostedService) || typeof(IHostedService).IsAssignableFrom(p.ParameterType)),
                "ServiceBrokerClientHealthCheck must not depend on ServiceBrokerClientHostedService or IHostedService.");
            Assert.IsTrue(
                parameters.Any(p => p.ParameterType == typeof(IEndpointStreamStateProvider)),
                "ServiceBrokerClientHealthCheck constructor must depend on IEndpointStreamStateProvider.");
        }

        FieldInfo[] fields = healthCheckType.GetFields(
            BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.Static);
        Assert.IsFalse(
            fields.Any(f => f.FieldType == typeof(ServiceBrokerClientHostedService) || typeof(IHostedService).IsAssignableFrom(f.FieldType)),
            "ServiceBrokerClientHealthCheck fields must not reference ServiceBrokerClientHostedService or IHostedService.");
        Assert.IsTrue(
            fields.Any(f => f.FieldType == typeof(IEndpointStreamStateProvider)),
            "ServiceBrokerClientHealthCheck must store IEndpointStreamStateProvider.");
    }

    // -------------------------------------------------------------------------
    // 4. EndpointStreamStateTracker Unit Tests
    // -------------------------------------------------------------------------

    [TestMethod]
    public void EndpointStreamStateTracker_LookupIsCaseInsensitiveAndDefaultsToStopped()
    {
        var tracker = new EndpointStreamStateTracker();

        Assert.AreEqual(EndpointStreamState.Stopped, tracker.GetEndpointState("missing"));

        tracker.SetInitialState("Orders", EndpointStreamState.Connected);

        Assert.AreEqual(EndpointStreamState.Connected, tracker.GetEndpointState("orders"));
        Assert.AreEqual(EndpointStreamState.Connected, tracker.GetEndpointState("ORDERS"));
    }

    [TestMethod]
    public void EndpointStreamStateTracker_TransitionState_DoesNotResurrectZombieAfterClear()
    {
        var tracker = new EndpointStreamStateTracker();
        tracker.SetInitialState("orders", EndpointStreamState.Connected);
        tracker.Clear();

        EndpointStreamState previous = tracker.TransitionState("orders", EndpointStreamState.Reconnecting);

        Assert.AreEqual(EndpointStreamState.Stopped, previous);
        Assert.AreEqual(EndpointStreamState.Stopped, tracker.GetEndpointState("orders"));
        Assert.AreEqual(0, tracker.GetEndpointStates().Count);
    }

    [TestMethod]
    public void EndpointStreamStateTracker_TryTransitionState_EnforcesAtomicCompareAndSwap()
    {
        var tracker = new EndpointStreamStateTracker();

        Assert.IsFalse(tracker.TryTransitionState("orders", EndpointStreamState.Reconnecting, EndpointStreamState.Connected));

        tracker.SetInitialState("orders", EndpointStreamState.Reconnecting);

        Assert.IsFalse(tracker.TryTransitionState("orders", EndpointStreamState.Connected, EndpointStreamState.Stopped));
        Assert.AreEqual(EndpointStreamState.Reconnecting, tracker.GetEndpointState("orders"));

        Assert.IsTrue(tracker.TryTransitionState("orders", EndpointStreamState.Reconnecting, EndpointStreamState.Connected));
        Assert.AreEqual(EndpointStreamState.Connected, tracker.GetEndpointState("orders"));

        tracker.Clear();
        Assert.IsFalse(tracker.TryTransitionState("orders", EndpointStreamState.Connected, EndpointStreamState.Stopped));
    }

    [TestMethod]
    public void EndpointStreamStateTracker_GetEndpointStates_ReturnsDefensiveSnapshotAndClearResets()
    {
        var tracker = new EndpointStreamStateTracker();
        tracker.SetInitialState("orders", EndpointStreamState.Connected);
        tracker.SetInitialState("billing", EndpointStreamState.Reconnecting);

        IReadOnlyDictionary<string, EndpointStreamState> snapshot = tracker.GetEndpointStates();
        Assert.AreEqual(2, snapshot.Count);
        Assert.AreEqual(EndpointStreamState.Connected, snapshot["ORDERS"]);
        Assert.AreEqual(EndpointStreamState.Reconnecting, snapshot["BILLING"]);

        tracker.TransitionState("orders", EndpointStreamState.Stopped);
        tracker.SetInitialState("audit", EndpointStreamState.Connected);

        // Previously captured snapshot remains unchanged
        Assert.AreEqual(2, snapshot.Count);
        Assert.AreEqual(EndpointStreamState.Connected, snapshot["orders"]);

        tracker.Clear();
        Assert.AreEqual(0, tracker.GetEndpointStates().Count);
        Assert.AreEqual(EndpointStreamState.Stopped, tracker.GetEndpointState("orders"));
        Assert.AreEqual(EndpointStreamState.Stopped, tracker.GetEndpointState("billing"));
        Assert.AreEqual(EndpointStreamState.Stopped, tracker.GetEndpointState("audit"));
    }

    [TestMethod]
    public void EndpointStreamStateTracker_ThrowsOnNullOrWhitespaceEndpointName()
    {
        var tracker = new EndpointStreamStateTracker();

        Assert.ThrowsExactly<ArgumentNullException>(() => tracker.SetInitialState(null!, EndpointStreamState.Connected));
        Assert.ThrowsExactly<ArgumentException>(() => tracker.SetInitialState("   ", EndpointStreamState.Connected));
        Assert.ThrowsExactly<ArgumentNullException>(() => tracker.TransitionState(null!, EndpointStreamState.Stopped));
        Assert.ThrowsExactly<ArgumentException>(() => tracker.TransitionState("", EndpointStreamState.Stopped));
        Assert.ThrowsExactly<ArgumentNullException>(() => tracker.TryTransitionState(null!, EndpointStreamState.Stopped, EndpointStreamState.Connected));
        Assert.ThrowsExactly<ArgumentException>(() => tracker.TryTransitionState(" ", EndpointStreamState.Stopped, EndpointStreamState.Connected));
        Assert.ThrowsExactly<ArgumentNullException>(() => tracker.GetEndpointState(null!));
        Assert.ThrowsExactly<ArgumentException>(() => tracker.GetEndpointState(""));
    }

    // -------------------------------------------------------------------------
    // 5. ServiceBrokerClientHealthCheckBuilderExtensions Guard Tests
    // -------------------------------------------------------------------------

    [TestMethod]
    public void AddServiceBrokerClientHealthCheck_ThrowsOnNullBuilderOrWhitespaceName()
    {
        IHealthChecksBuilder? nullBuilder = null;
        Assert.ThrowsExactly<ArgumentNullException>(() => nullBuilder!.AddServiceBrokerClientHealthCheck());

        var services = new ServiceCollection();
        IHealthChecksBuilder builder = services.AddHealthChecks();
        Assert.ThrowsExactly<ArgumentNullException>(() => builder.AddServiceBrokerClientHealthCheck(null!));
        Assert.ThrowsExactly<ArgumentException>(() => builder.AddServiceBrokerClientHealthCheck("   "));
    }

    // -------------------------------------------------------------------------
    // Helpers & Test Doubles
    // -------------------------------------------------------------------------

    private static ClientConfigurationSnapshot CreateSnapshot(
        params string[] endpointNames) =>
        CreateSnapshot(new Uri("http://localhost:5001"), endpointNames);

    private static ClientConfigurationSnapshot CreateSnapshot(
        Uri serviceAddress,
        params string[] endpointNames)
    {
        var options = new ServiceBrokerClientOptions
        {
            ServiceAddress = serviceAddress,
            ApplicationName = "ut-client",
        };

        ClientEndpointRegistration[] endpoints = endpointNames
            .Select(static name => new ClientEndpointRegistration(
                EndpointName: name,
                ConcurrencyLimit: 4,
                ReceiveBatchSize: 4,
                ReceiveWaitTimeout: TimeSpan.FromSeconds(5),
                EnableNativePoisonMessageHandling: true,
                PoisonRollbackThreshold: 5,
                UnhandledMessagePolicy: UnhandledMessagePolicy.MoveToDeadLetter,
                ExpiredMessagePolicy: ExpiredMessagePolicy.MoveToDeadLetter,
                ConsumerBindings: [],
                EndpointConsumeFilterTypes: [],
                ImmediateRetryPolicy: RetryPolicyDefinition.Disabled,
                DelayedRedeliveryPolicy: RetryPolicyDefinition.Disabled))
            .ToArray();

        return new ClientConfigurationSnapshot(
            Options: options,
            Endpoints: endpoints,
            GlobalConsumeFilterTypes: [],
            GlobalSendFilterTypes: [],
            GlobalPublishFilterTypes: []);
    }

    private sealed class FakeEndpointStreamStateProvider(
        IReadOnlyDictionary<string, EndpointStreamState>? initialStates = null)
        : IEndpointStreamStateProvider
    {
        private readonly Dictionary<string, EndpointStreamState> _states = initialStates is null
            ? new Dictionary<string, EndpointStreamState>(StringComparer.OrdinalIgnoreCase)
            : new Dictionary<string, EndpointStreamState>(initialStates, StringComparer.OrdinalIgnoreCase);

        public int GetEndpointStatesCallCount { get; private set; }

        public EndpointStreamState GetEndpointState(string endpointName) =>
            _states.TryGetValue(endpointName, out EndpointStreamState state)
                ? state
                : EndpointStreamState.Stopped;

        public IReadOnlyDictionary<string, EndpointStreamState> GetEndpointStates()
        {
            GetEndpointStatesCallCount++;
            return new Dictionary<string, EndpointStreamState>(_states, StringComparer.OrdinalIgnoreCase);
        }
    }

    private sealed record DummyHealthMessage(string Value);

    private sealed class NoOpHealthTestConsumer : IConsumer<DummyHealthMessage>
    {
        public Task ConsumeAsync(ConsumeContext<DummyHealthMessage> context, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }
}
