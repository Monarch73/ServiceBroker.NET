using System.Text;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Service.Transport;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Verifies <c>UT-07</c>, <c>FR-012</c>, and <c>NFR-010</c>: safe Service Broker <c>Error</c> XML parsing
/// (UTF-16LE and UTF-8) and strict XXE/DTD rejection.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ServiceBrokerErrorXmlParserTests
{
    private const string SampleSqlErrorXml = """
        <Error xmlns="http://schemas.microsoft.com/SQL/ServiceBroker/Error">
          <Code>-8490</Code>
          <Description>Cannot find the remote service '//servicebroker.net/services/billing' because it does not exist.</Description>
        </Error>
        """;

    [TestMethod]
    public void ParsesSqlServerErrorXmlFromUtf16LeWithBomUtf8AndString()
    {
        // SQL Server writes Service Broker Error XML as UTF-16LE with BOM
        byte[] utf16WithBom = [.. Encoding.Unicode.GetPreamble(), .. Encoding.Unicode.GetBytes(SampleSqlErrorXml)];
        byte[] utf8Bytes = Encoding.UTF8.GetBytes(SampleSqlErrorXml);

        ServiceBrokerErrorInfo fromUtf16 = ServiceBrokerErrorXmlParser.Parse(utf16WithBom);
        ServiceBrokerErrorInfo fromUtf8 = ServiceBrokerErrorXmlParser.Parse(utf8Bytes);
        ServiceBrokerErrorInfo fromString = ServiceBrokerErrorXmlParser.Parse(SampleSqlErrorXml);

        foreach (ServiceBrokerErrorInfo parsed in new[] { fromUtf16, fromUtf8, fromString })
        {
            Assert.AreEqual(-8490, parsed.Code);
            StringAssert.Contains(parsed.Description, "//servicebroker.net/services/billing", StringComparison.Ordinal);
        }
    }

    [TestMethod]
    public void RejectsXxeAndDtdPayloadsSafely()
    {
        const string xxePayload = """
            <?xml version="1.0"?>
            <!DOCTYPE foo [
              <!ENTITY xxe SYSTEM "file:///etc/passwd">
            ]>
            <Error xmlns="http://schemas.microsoft.com/SQL/ServiceBroker/Error">
              <Code>1</Code>
              <Description>&xxe;</Description>
            </Error>
            """;

        Assert.ThrowsExactly<MessageSerializationException>(
            () => ServiceBrokerErrorXmlParser.Parse(xxePayload));
        Assert.ThrowsExactly<MessageSerializationException>(
            () => ServiceBrokerErrorXmlParser.Parse(Encoding.UTF8.GetBytes(xxePayload)));
    }

    [TestMethod]
    public void HandlesEmptyPayloadsGracefullyAndRejectsMalformedXml()
    {
        ServiceBrokerErrorInfo emptyBytes = ServiceBrokerErrorXmlParser.Parse(ReadOnlyMemory<byte>.Empty);
        ServiceBrokerErrorInfo emptyString = ServiceBrokerErrorXmlParser.Parse("   ");

        Assert.IsNull(emptyBytes.Code);
        Assert.IsNull(emptyString.Code);
        StringAssert.Contains(emptyBytes.Description, "Empty", StringComparison.Ordinal);

        Assert.ThrowsExactly<MessageSerializationException>(
            () => ServiceBrokerErrorXmlParser.Parse("<Error><Code>1</Error>"));
    }

    [TestMethod]
    public void SystemMessageTypeDetectorIdentifiesNativeTypesOnly()
    {
        Assert.IsTrue(ServiceBrokerSystemMessageTypes.IsSystemMessageType(ServiceBrokerSystemMessageTypes.EndDialog));
        Assert.IsTrue(ServiceBrokerSystemMessageTypes.IsSystemMessageType(ServiceBrokerSystemMessageTypes.Error));
        Assert.IsTrue(ServiceBrokerSystemMessageTypes.IsSystemMessageType(ServiceBrokerSystemMessageTypes.DialogTimer));
        Assert.IsFalse(ServiceBrokerSystemMessageTypes.IsSystemMessageType("//servicebroker.net/v1/messages/envelope"));
        Assert.IsFalse(ServiceBrokerSystemMessageTypes.IsSystemMessageType(null));
    }
}
