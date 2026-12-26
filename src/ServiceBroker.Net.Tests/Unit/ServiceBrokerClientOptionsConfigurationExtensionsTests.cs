using Microsoft.Extensions.Configuration;
using ServiceBroker.Net.Client.Configuration;
using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Tests.Unit;

[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ServiceBrokerClientOptionsConfigurationExtensionsTests
{
    [TestMethod]
    public void UseServiceAddressFromConfiguration_AllKeysPresent_PrefersConnectionString()
    {
        IConfiguration configuration = BuildConfiguration(new Dictionary<string, string?>
        {
            ["ConnectionStrings:servicebroker"] = "http://conn-host:5001",
            [ServiceBrokerClientOptionsConfigurationExtensions.GrpcAddressConfigKey] = "http://grpc-host:5002",
            [ServiceBrokerClientOptionsConfigurationExtensions.ServiceAddressConfigKey] = "http://service-host:5003",
        });
        ServiceBrokerClientOptions options = new();

        ServiceBrokerClientOptions result = options.UseServiceAddressFromConfiguration(configuration);

        Assert.AreSame(options, result);
        Assert.AreEqual(new Uri("http://conn-host:5001"), options.ServiceAddress);
    }

    [TestMethod]
    public void UseServiceAddressFromConfiguration_NoConnectionString_PrefersGrpcAddressOverServiceAddress()
    {
        IConfiguration configuration = BuildConfiguration(new Dictionary<string, string?>
        {
            ["ConnectionStrings:servicebroker"] = "   ",
            [ServiceBrokerClientOptionsConfigurationExtensions.GrpcAddressConfigKey] = "http://grpc-host:5002",
            [ServiceBrokerClientOptionsConfigurationExtensions.ServiceAddressConfigKey] = "http://service-host:5003",
        });
        ServiceBrokerClientOptions options = new();

        options.UseServiceAddressFromConfiguration(configuration);

        Assert.AreEqual(new Uri("http://grpc-host:5002"), options.ServiceAddress);
    }

    [TestMethod]
    public void UseServiceAddressFromConfiguration_OnlyServiceAddressPresent_UsesServiceAddress()
    {
        IConfiguration configuration = BuildConfiguration(new Dictionary<string, string?>
        {
            [ServiceBrokerClientOptionsConfigurationExtensions.ServiceAddressConfigKey] = "  https://service-host:5443  ",
        });
        ServiceBrokerClientOptions options = new();

        options.UseServiceAddressFromConfiguration(configuration);

        Assert.AreEqual(new Uri("https://service-host:5443"), options.ServiceAddress);
    }

    [TestMethod]
    public void UseServiceAddressFromConfiguration_CustomConnectionName_ReadsMatchingKey()
    {
        IConfiguration configuration = BuildConfiguration(new Dictionary<string, string?>
        {
            ["ConnectionStrings:servicebroker"] = "http://default-host:5001",
            ["ConnectionStrings:orders-broker"] = "https://orders-broker.internal:8443",
        });
        ServiceBrokerClientOptions options = new();

        options.UseServiceAddressFromConfiguration(configuration, "orders-broker");

        Assert.AreEqual(new Uri("https://orders-broker.internal:8443"), options.ServiceAddress);
    }

    [TestMethod]
    public void UseServiceAddressFromConfiguration_HttpsScheme_Succeeds()
    {
        IConfiguration configuration = BuildConfiguration(new Dictionary<string, string?>
        {
            ["ConnectionStrings:servicebroker"] = "HTTPS://broker.example.com:5001",
        });
        ServiceBrokerClientOptions options = new();

        options.UseServiceAddressFromConfiguration(configuration);

        Assert.AreEqual(new Uri("https://broker.example.com:5001"), options.ServiceAddress);
    }

    [TestMethod]
    public void UseServiceAddressFromConfiguration_AllKeysMissingOrWhitespace_RetainsExistingDefault()
    {
        IConfiguration configuration = BuildConfiguration(new Dictionary<string, string?>
        {
            ["ConnectionStrings:servicebroker"] = "",
            [ServiceBrokerClientOptionsConfigurationExtensions.GrpcAddressConfigKey] = "   ",
            [ServiceBrokerClientOptionsConfigurationExtensions.ServiceAddressConfigKey] = null,
        });
        Uri initialAddress = new("http://existing:9999");
        ServiceBrokerClientOptions options = new() { ServiceAddress = initialAddress };

        ServiceBrokerClientOptions result = options.UseServiceAddressFromConfiguration(configuration);

        Assert.AreSame(options, result);
        Assert.AreEqual(initialAddress, options.ServiceAddress);
    }

    [TestMethod]
    public void UseServiceAddressFromConfiguration_InvalidUri_ThrowsWithoutLeakingRawValue()
    {
        const string SecretLikeRawValue = "not-a-uri-super-secret-token";
        IConfiguration configuration = BuildConfiguration(new Dictionary<string, string?>
        {
            ["ConnectionStrings:custom-broker"] = SecretLikeRawValue,
        });
        ServiceBrokerClientOptions options = new();

        ServiceBrokerConfigurationException ex = Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => options.UseServiceAddressFromConfiguration(configuration, "custom-broker"));

        StringAssert.Contains(ex.Message, "ConnectionStrings:custom-broker");
        Assert.IsFalse(ex.Message.Contains(SecretLikeRawValue, StringComparison.Ordinal));
    }

    [TestMethod]
    public void UseServiceAddressFromConfiguration_NonHttpScheme_ThrowsWithoutLeakingRawValue()
    {
        const string RawFtpUri = "ftp://user:secret-pass@broker.example.com:21";
        IConfiguration configuration = BuildConfiguration(new Dictionary<string, string?>
        {
            [ServiceBrokerClientOptionsConfigurationExtensions.GrpcAddressConfigKey] = RawFtpUri,
        });
        ServiceBrokerClientOptions options = new();

        ServiceBrokerConfigurationException ex = Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => options.UseServiceAddressFromConfiguration(configuration));

        StringAssert.Contains(ex.Message, ServiceBrokerClientOptionsConfigurationExtensions.GrpcAddressConfigKey);
        Assert.IsFalse(ex.Message.Contains("secret-pass", StringComparison.Ordinal));
        Assert.IsFalse(ex.Message.Contains(RawFtpUri, StringComparison.Ordinal));
    }

    [TestMethod]
    public void UseServiceAddressFromConfiguration_InvalidArguments_Throws()
    {
        IConfiguration configuration = BuildConfiguration(new Dictionary<string, string?>());
        ServiceBrokerClientOptions options = new();

        Assert.ThrowsExactly<ArgumentNullException>(
            () => ServiceBrokerClientOptionsConfigurationExtensions.UseServiceAddressFromConfiguration(null!, configuration));
        Assert.ThrowsExactly<ArgumentNullException>(
            () => options.UseServiceAddressFromConfiguration(null!));
        Assert.ThrowsExactly<ArgumentException>(
            () => options.UseServiceAddressFromConfiguration(configuration, "   "));
    }

    private static IConfiguration BuildConfiguration(IDictionary<string, string?> values) =>
        new ConfigurationBuilder()
            .AddInMemoryCollection(values)
            .Build();
}
