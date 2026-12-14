using System.Collections.Concurrent;
using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.FileProviders;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Service;
using ServiceBroker.Net.Service.Broker;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Health;
using ServiceBroker.Net.Service.Infrastructure;
using ServiceBroker.Net.Service.Management;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Unit tests verifying Item #2 Wave 1: 5-service management split, eager <c>EnablePayloadInspection</c>
/// startup warning (<c>EventId 1012</c>), and read-only purity in <see cref="ServiceBrokerHealthCheck"/>
/// and <see cref="PipelineDiagnosticsService"/>.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ServiceManagementSplitUnitTests
{
    private const string ValidConnectionString = "Server=localhost;Database=sb_test_split;Integrated Security=true;TrustServerCertificate=true;";

    [TestMethod]
    public void StartupValidationEmitsPayloadInspectionWarningOnceInNonDevelopmentBeforeManagementResolution()
    {
        var loggerProvider = new RecordingLoggerProvider();
        HostApplicationBuilder builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
        {
            EnvironmentName = Environments.Production,
        });
        builder.Logging.ClearProviders();
        builder.Logging.AddProvider(loggerProvider);
        builder.Services.AddServiceBrokerService(
            transport => transport.ConnectionString = ValidConnectionString,
            mgmt => mgmt.EnablePayloadInspection = true);

        using IHost host = builder.Build();

        // Trigger ValidateOnStart() pipeline (runs before Kestrel/hosted workers start and before any management service is resolved)
        IStartupValidator startupValidator = host.Services.GetRequiredService<IStartupValidator>();
        startupValidator.Validate();
        startupValidator.Validate();

        // Also resolve IOptions<T> and IOptionsMonitor<T> to confirm dual-resolution still logs strictly once
        _ = host.Services.GetRequiredService<IOptions<ManagementOptions>>().Value;
        _ = host.Services.GetRequiredService<IOptionsMonitor<ManagementOptions>>().CurrentValue;

        List<RecordedLogEntry> warnings = loggerProvider.Entries
            .Where(static e => e.EventId.Id == ServiceBrokerLogEventIds.PayloadInspectionEnabledWarning)
            .ToList();

        Assert.AreEqual(1, warnings.Count);
        Assert.AreEqual(LogLevel.Warning, warnings[0].Level);
        Assert.Contains("Production", warnings[0].Message, StringComparison.Ordinal);
    }

    [TestMethod]
    public void ManagementOptionsValidatorLogsOncePerValidatorAndSkipsDevelopmentOrDisabled()
    {
        // Non-Development + EnablePayloadInspection = true -> logs strictly once across repeated Validate calls
        var prodLogger = new RecordingLogger<ManagementOptionsValidator>();
        var prodValidator = new ManagementOptionsValidator(new StubHostEnvironment(Environments.Staging), prodLogger);
        var enabledOptions = new ManagementOptions { EnablePayloadInspection = true };

        Assert.IsTrue(prodValidator.Validate(null, enabledOptions).Succeeded);
        Assert.IsTrue(prodValidator.Validate(null, enabledOptions).Succeeded);
        Assert.AreEqual(1, prodLogger.Entries.Count(static e => e.EventId.Id == ServiceBrokerLogEventIds.PayloadInspectionEnabledWarning));

        // Development + EnablePayloadInspection = true -> 0 warnings
        var devLogger = new RecordingLogger<ManagementOptionsValidator>();
        var devValidator = new ManagementOptionsValidator(new StubHostEnvironment(Environments.Development), devLogger);
        Assert.IsTrue(devValidator.Validate(null, enabledOptions).Succeeded);
        Assert.AreEqual(0, devLogger.Entries.Count);

        // Non-Development + EnablePayloadInspection = false -> 0 warnings
        var disabledLogger = new RecordingLogger<ManagementOptionsValidator>();
        var disabledValidator = new ManagementOptionsValidator(new StubHostEnvironment(Environments.Production), disabledLogger);
        Assert.IsTrue(disabledValidator.Validate(null, new ManagementOptions { EnablePayloadInspection = false }).Succeeded);
        Assert.AreEqual(0, disabledLogger.Entries.Count);
    }

    [TestMethod]
    public void ReadOnlyHealthAndDiagnosticsExposeZeroClearQueueDisabledMutations()
    {
        MethodInfo? clearMethod = typeof(EndpointReceiveCoordinator).GetMethod(
            "ClearQueueDisabled",
            BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.Static);
        Assert.IsNull(clearMethod, "EndpointReceiveCoordinator must not expose ClearQueueDisabled.");

        string repoRoot = FindRepositoryRoot();
        string healthCheckSource = File.ReadAllText(Path.Combine(repoRoot, "src", "ServiceBroker.Net.Service", "Health", "ServiceBrokerHealthCheck.cs"));
        string diagnosticsSource = File.ReadAllText(Path.Combine(repoRoot, "src", "ServiceBroker.Net.Service", "Management", "PipelineDiagnosticsService.cs"));

        Assert.DoesNotContain("ClearQueueDisabled", healthCheckSource, StringComparison.Ordinal);
        Assert.DoesNotContain("ClearQueueDisabled", diagnosticsSource, StringComparison.Ordinal);
        Assert.DoesNotContain("SetPoisonRollbackThreshold", healthCheckSource, StringComparison.Ordinal);
        Assert.DoesNotContain("SetPoisonRollbackThreshold", diagnosticsSource, StringComparison.Ordinal);
    }

    [TestMethod]
    public async Task AddServiceBrokerServiceResolvesFiveFocusedManagementServicesAndDropsGodService()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IHostApplicationLifetime, StubHostLifetime>();
        services.AddServiceBrokerService(
            transport => transport.ConnectionString = ValidConnectionString,
            mgmt => mgmt.ReadOnlyMode = true);

        await using ServiceProvider provider = services.BuildServiceProvider(new ServiceProviderOptions
        {
            ValidateScopes = true,
            ValidateOnBuild = true,
        });

        Assert.IsNotNull(provider.GetRequiredService<PipelineDiagnosticsService>());
        Assert.IsNotNull(provider.GetRequiredService<TopologyManagementService>());
        Assert.IsNotNull(provider.GetRequiredService<DeadLetterManagementService>());
        Assert.IsNotNull(provider.GetRequiredService<SubscriptionManagementService>());
        Assert.IsNotNull(provider.GetRequiredService<DialogMaintenanceService>());

        Type? legacyType = typeof(ServiceBrokerServiceExtensions).Assembly.GetType("ServiceBroker.Net.Service.Management.ServiceBrokerManagementService");
        Assert.IsNull(legacyType, "Legacy ServiceBrokerManagementService God service must be deleted.");
    }

    private static string FindRepositoryRoot()
    {
        DirectoryInfo? dir = new(AppContext.BaseDirectory);
        while (dir is not null)
        {
            if (File.Exists(Path.Combine(dir.FullName, "ServiceBroker.Net.slnx")))
            {
                return dir.FullName;
            }

            dir = dir.Parent;
        }

        throw new InvalidOperationException("Could not locate ServiceBroker.Net.slnx repository root.");
    }

    private sealed record RecordedLogEntry(LogLevel Level, EventId EventId, string Message);

    private sealed class RecordingLoggerProvider : ILoggerProvider
    {
        public ConcurrentQueue<RecordedLogEntry> Entries { get; } = new();

        public ILogger CreateLogger(string categoryName) => new ProviderLogger(Entries);

        public void Dispose()
        {
        }

        private sealed class ProviderLogger(ConcurrentQueue<RecordedLogEntry> entries) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => true;

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter) =>
                entries.Enqueue(new RecordedLogEntry(logLevel, eventId, formatter(state, exception)));
        }
    }

    private sealed class RecordingLogger<T> : ILogger<T>
    {
        public ConcurrentQueue<RecordedLogEntry> Entries { get; } = new();

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter) =>
            Entries.Enqueue(new RecordedLogEntry(logLevel, eventId, formatter(state, exception)));
    }

    private sealed class StubHostEnvironment(string environmentName) : IHostEnvironment
    {
        public string EnvironmentName { get; set; } = environmentName;
        public string ApplicationName { get; set; } = "ServiceBroker.Net.Tests";
        public string ContentRootPath { get; set; } = AppContext.BaseDirectory;
        public IFileProvider ContentRootFileProvider { get; set; } = new NullFileProvider();
    }

    private sealed class StubHostLifetime : IHostApplicationLifetime
    {
        public CancellationToken ApplicationStarted => CancellationToken.None;
        public CancellationToken ApplicationStopping => CancellationToken.None;
        public CancellationToken ApplicationStopped => CancellationToken.None;
        public void StopApplication() { }
    }
}
