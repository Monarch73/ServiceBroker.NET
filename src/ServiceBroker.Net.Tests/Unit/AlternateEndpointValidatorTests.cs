using System.Text;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Options;
using ServiceBroker.Net.Service.Configuration;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Verifies validation, topology inclusion, and configuration binding of alternate endpoints.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class AlternateEndpointValidatorTests
{
    private const string Urn = "urn:message:orders:created:v1";

    [TestMethod]
    [DataRow(null)]
    [DataRow("")]
    [DataRow("unroutable")]
    public void ValidateTransportOptions_ValidOrMissingGlobalEndpoint_Succeeds(string? endpointName)
    {
        SqlServerTransportOptions options = CreateOptions();
        options.AlternateEndpoint = endpointName;
        options.AlternateEndpointsByMessageType[Urn] = "orders-unroutable";

        Assert.IsTrue(AlternateEndpointValidator.ValidateTransportOptions(options).Succeeded);
        Assert.IsTrue(new SqlServerTransportOptionsValidator().Validate(null, options).Succeeded);
    }

    [TestMethod]
    [DataRow("tmp-worker-1")]
    [DataRow("Upper")]
    [DataRow("a b")]
    [DataRow("-lead")]
    public void ValidateTransportOptions_InvalidEndpoint_Fails(string endpointName)
    {
        SqlServerTransportOptions global = CreateOptions();
        global.AlternateEndpoint = endpointName;
        SqlServerTransportOptions perType = CreateOptions();
        perType.AlternateEndpointsByMessageType[Urn] = endpointName;

        foreach (SqlServerTransportOptions options in new[] { global, perType })
        {
            ValidateOptionsResult result = new SqlServerTransportOptionsValidator().Validate(null, options);
            Assert.IsTrue(result.Failed);
            Assert.Contains(endpointName, result.FailureMessage!);
        }
    }

    [TestMethod]
    [DataRow("not a urn", "unroutable")]
    [DataRow("", "unroutable")]
    [DataRow(Urn, "")]
    [DataRow(Urn, null)]
    public void ValidateTransportOptions_InvalidPerTypeEntry_Fails(string messageTypeUrn, string? endpointName)
    {
        SqlServerTransportOptions options = CreateOptions();
        options.AlternateEndpointsByMessageType[messageTypeUrn] = endpointName!;

        Assert.IsTrue(AlternateEndpointValidator.ValidateTransportOptions(options).Failed);
    }

    [TestMethod]
    public void ToTopologyOptions_AlternateEndpoints_AreIncludedOnce()
    {
        SqlServerTransportOptions options = CreateOptions();
        options.Endpoints.Add(new EndpointTopologyDefinition("orders", EnableNativePoisonMessageHandling: false));
        options.AlternateEndpoint = "unroutable";
        options.AlternateEndpointsByMessageType[Urn] = "special";
        options.AlternateEndpointsByMessageType["urn:message:a:b:v1"] = "orders";
        options.AlternateEndpointsByMessageType["urn:message:a:c:v1"] = "unroutable";
        string[] expected = ["orders", "extra", "unroutable", "special"];

        TopologyOptions topology = options.ToTopologyOptions([new EndpointTopologyDefinition("extra")]);

        CollectionAssert.AreEqual(expected, topology.Endpoints.Select(static e => e.EndpointName).ToArray());
        Assert.IsFalse(topology.Endpoints[0].EnableNativePoisonMessageHandling);
    }

    [TestMethod]
    public void Bind_UrnKeysContainingPathSeparator_AreRead()
    {
        const string json = """
            { "ServiceBroker": {
                "AlternateEndpoint": "unroutable",
                "AlternateEndpointsByMessageType": { "urn:message:orders:created:v1": "special", "urn:message:orders:deleted:v1": "" } } }
            """;
        using var stream = new MemoryStream(Encoding.UTF8.GetBytes(json));
        IConfigurationSection section = new ConfigurationBuilder().AddJsonStream(stream).Build().GetSection("ServiceBroker");
        SqlServerTransportOptions options = CreateOptions();

        options.BindFrom(section);

        Assert.AreEqual("unroutable", options.AlternateEndpoint);
        Assert.HasCount(2, options.AlternateEndpointsByMessageType);
        Assert.AreEqual("special", options.AlternateEndpointsByMessageType[Urn]);
        Assert.IsTrue(AlternateEndpointValidator.ValidateTransportOptions(options).Failed, "A blank per-type endpoint is a configuration mistake.");
    }

    private static SqlServerTransportOptions CreateOptions() => new()
    {
        ConnectionString = "Server=localhost;Database=sb_ut;Integrated Security=true;TrustServerCertificate=true;",
    };
}
