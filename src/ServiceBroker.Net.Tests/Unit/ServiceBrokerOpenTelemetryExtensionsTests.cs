using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;
using ServiceBroker.Net.Service;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Verifies opt-in OTLP OpenTelemetry registration behavior for <see cref="ServiceBrokerOpenTelemetryExtensions"/>.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ServiceBrokerOpenTelemetryExtensionsTests
{
    [TestMethod]
    public void AddServiceBrokerOpenTelemetry_WhenEndpointMissing_ReturnsFalseAndRegistersNothing()
    {
        // Arrange
        var services = new ServiceCollection();
        IConfiguration configuration = new ConfigurationBuilder().Build();

        // Act
        bool enabled = services.AddServiceBrokerOpenTelemetry(configuration);

        // Assert
        Assert.IsFalse(enabled);
        Assert.IsEmpty(services);
        Assert.IsFalse(services.Any(static d => d.ServiceType == typeof(TracerProvider)));
        Assert.IsFalse(services.Any(static d => d.ServiceType == typeof(MeterProvider)));
        Assert.IsFalse(services.Any(static d => d.ServiceType == typeof(IHostedService)));
    }

    [TestMethod]
    public void AddServiceBrokerOpenTelemetry_WhenEndpointWhitespace_ReturnsFalseAndRegistersNothing()
    {
        // Arrange
        var services = new ServiceCollection();
        IConfiguration configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["OTEL_EXPORTER_OTLP_ENDPOINT"] = "   ",
            })
            .Build();

        // Act
        bool enabled = services.AddServiceBrokerOpenTelemetry(configuration);

        // Assert
        Assert.IsFalse(enabled);
        Assert.IsEmpty(services);
        Assert.IsFalse(services.Any(static d => d.ServiceType == typeof(TracerProvider)));
        Assert.IsFalse(services.Any(static d => d.ServiceType == typeof(MeterProvider)));
        Assert.IsFalse(services.Any(static d => d.ServiceType == typeof(IHostedService)));
    }

    [TestMethod]
    public void AddServiceBrokerOpenTelemetry_WhenEndpointConfigured_RegistersAndResolvesProviders()
    {
        // Arrange
        var services = new ServiceCollection();
        IConfiguration configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["OTEL_EXPORTER_OTLP_ENDPOINT"] = "http://localhost:4317",
            })
            .Build();

        // Act
        bool enabled = services.AddServiceBrokerOpenTelemetry(configuration);

        // Assert
        Assert.IsTrue(enabled);
        Assert.IsTrue(services.Any(static d => d.ServiceType == typeof(TracerProvider)));
        Assert.IsTrue(services.Any(static d => d.ServiceType == typeof(MeterProvider)));
        Assert.IsTrue(services.Any(static d => d.ServiceType == typeof(IHostedService)));

        using ServiceProvider provider = services.BuildServiceProvider();
        TracerProvider? tracerProvider = provider.GetService<TracerProvider>();
        MeterProvider? meterProvider = provider.GetService<MeterProvider>();

        Assert.IsNotNull(tracerProvider);
        Assert.IsNotNull(meterProvider);
    }

    [TestMethod]
    public void AddServiceBrokerOpenTelemetry_WhenCustomServiceNameConfigured_RegistersAndResolvesProviders()
    {
        // Arrange
        var services = new ServiceCollection();
        IConfiguration configuration = new ConfigurationBuilder()
            .AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["OTEL_EXPORTER_OTLP_ENDPOINT"] = "http://localhost:4317",
                ["OTEL_SERVICE_NAME"] = "custom-broker",
            })
            .Build();

        // Act
        bool enabled = services.AddServiceBrokerOpenTelemetry(configuration);

        // Assert
        Assert.IsTrue(enabled);

        using ServiceProvider provider = services.BuildServiceProvider();
        TracerProvider? tracerProvider = provider.GetService<TracerProvider>();
        MeterProvider? meterProvider = provider.GetService<MeterProvider>();

        Assert.IsNotNull(tracerProvider);
        Assert.IsNotNull(meterProvider);
    }
}
