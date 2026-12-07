using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service.Infrastructure;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Verifies <c>UT-01</c> and <c>NFR-010</c>: SQL identifier allowlist validation and bracket escaping.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class SqlIdentifierValidatorTests
{
    [TestMethod]
    [DataRow("sb")]
    [DataRow("service_broker")]
    [DataRow("_internal1")]
    [DataRow("SB_V2")]
    public void ValidateSchemaNameAcceptsValidIdentifiers(string schemaName)
    {
        string result = SqlIdentifierValidator.ValidateSchemaName(schemaName);
        Assert.AreEqual(schemaName, result);
    }

    [TestMethod]
    [DataRow(null)]
    [DataRow("")]
    [DataRow("   ")]
    [DataRow("1sb")]
    [DataRow("sb-name")]
    [DataRow("sb]; DROP TABLE dbo.Orders; --")]
    [DataRow("sb.dbo")]
    public void ValidateSchemaNameRejectsInvalidOrInjectionInputs(string? schemaName)
    {
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => SqlIdentifierValidator.ValidateSchemaName(schemaName));
    }

    [TestMethod]
    public void ValidateSchemaNameRejectsOversizedIdentifier()
    {
        string oversized = new('a', 65);
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => SqlIdentifierValidator.ValidateSchemaName(oversized));
    }

    [TestMethod]
    [DataRow("orders")]
    [DataRow("order-processing")]
    [DataRow("billing_v2")]
    [DataRow("01-queue")]
    public void ValidateEndpointNameAcceptsValidLowercaseSlugs(string endpointName)
    {
        string result = SqlIdentifierValidator.ValidateEndpointName(endpointName);
        Assert.AreEqual(endpointName, result);
    }

    [TestMethod]
    [DataRow(null)]
    [DataRow("")]
    [DataRow("Orders")]
    [DataRow("-orders")]
    [DataRow("_orders")]
    [DataRow("orders/sub")]
    [DataRow("orders]; DROP QUEUE [sb].[q_orders]; --")]
    public void ValidateEndpointNameRejectsInvalidOrUppercaseInputs(string? endpointName)
    {
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => SqlIdentifierValidator.ValidateEndpointName(endpointName));
    }

    [TestMethod]
    [DataRow("q_orders")]
    [DataRow("DialogPool")]
    [DataRow("_q_reply_1234")]
    public void ValidateSqlObjectNameAcceptsValidNames(string objectName)
    {
        Assert.AreEqual(objectName, SqlIdentifierValidator.ValidateSqlObjectName(objectName));
    }

    [TestMethod]
    [DataRow(null)]
    [DataRow("")]
    [DataRow("1queue")]
    [DataRow("q-orders")]
    [DataRow("q_orders]; EXEC xp_cmdshell 'whoami'; --")]
    public void ValidateSqlObjectNameRejectsInvalidNames(string? objectName)
    {
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => SqlIdentifierValidator.ValidateSqlObjectName(objectName));
    }

    [TestMethod]
    [DataRow("//servicebroker.net")]
    [DataRow("//acme.internal/v1")]
    public void ValidateServicePrefixAcceptsValidPrefixes(string prefix)
    {
        Assert.AreEqual(prefix, SqlIdentifierValidator.ValidateServicePrefix(prefix));
    }

    [TestMethod]
    [DataRow(null)]
    [DataRow("")]
    [DataRow("servicebroker.net")]
    [DataRow("//ServiceBroker.Net")]
    [DataRow("//servicebroker.net/")]
    [DataRow("//servicebroker.net//extra")]
    [DataRow("//servicebroker.net/../admin")]
    [DataRow("//servicebroker.net]; DROP SERVICE [x]; --")]
    public void ValidateServicePrefixRejectsInvalidPrefixes(string? prefix)
    {
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => SqlIdentifierValidator.ValidateServicePrefix(prefix));
    }

    [TestMethod]
    [DataRow("//servicebroker.net/services/orders")]
    [DataRow("//servicebroker.net/v1/contracts/messaging")]
    public void ValidateServiceBrokerUriAcceptsValidUris(string uri)
    {
        Assert.AreEqual(uri, SqlIdentifierValidator.ValidateServiceBrokerUri(uri));
    }

    [TestMethod]
    [DataRow(null)]
    [DataRow("")]
    [DataRow("http://servicebroker.net/services/orders")]
    [DataRow("//servicebroker.net/services/Orders")]
    [DataRow("//servicebroker.net/services/orders/")]
    [DataRow("//servicebroker.net/services//orders")]
    [DataRow("//servicebroker.net/services/../orders")]
    public void ValidateServiceBrokerUriRejectsInvalidUris(string? uri)
    {
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => SqlIdentifierValidator.ValidateServiceBrokerUri(uri));
    }

    [TestMethod]
    public void NormalizeEndpointToQueueSuffixReplacesHyphensWithUnderscores()
    {
        string normalized = SqlIdentifierValidator.NormalizeEndpointToQueueSuffix("order-intake-v1");
        Assert.AreEqual("order_intake_v1", normalized);
    }

    [TestMethod]
    public void EscapeBracketIdentifierDoublesClosingBrackets()
    {
        string escaped = SqlIdentifierValidator.EscapeBracketIdentifier("my]name");
        Assert.AreEqual("[my]]name]", escaped);
    }

    [TestMethod]
    [DataRow(null)]
    [DataRow("")]
    [DataRow("   ")]
    [DataRow("bad\0name")]
    public void EscapeBracketIdentifierRejectsNullEmptyOrNulCharacters(string? identifier)
    {
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => SqlIdentifierValidator.EscapeBracketIdentifier(identifier));
    }

    [TestMethod]
    public void EscapeBracketIdentifierRejectsOversizedIdentifier()
    {
        string oversized = new('a', 257);
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => SqlIdentifierValidator.EscapeBracketIdentifier(oversized));
    }

    [TestMethod]
    public void FormatSchemaQualifiedObjectValidatesAndEscapesBothParts()
    {
        string formatted = SqlIdentifierValidator.FormatSchemaQualifiedObject("sb", "q_orders");
        Assert.AreEqual("[sb].[q_orders]", formatted);
    }
}
