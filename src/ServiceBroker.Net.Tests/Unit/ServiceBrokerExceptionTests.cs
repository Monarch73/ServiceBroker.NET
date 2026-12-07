using ServiceBroker.Net.Exceptions;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Verifies the public <c>ServiceBroker.Net.Abstractions</c> exception hierarchy (<c>SPEC-06</c>).
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class ServiceBrokerExceptionTests
{
    [TestMethod]
    public void ConfigurationAndTransportExceptionsPreserveMessagesAndInnerExceptions()
    {
        var inner = new InvalidOperationException("root");

        var configEx = new ServiceBrokerConfigurationException("bad config", inner);
        Assert.AreEqual("bad config", configEx.Message);
        Assert.AreSame(inner, configEx.InnerException);

        var unavailableEx = new BrokerUnavailableException("broker down", inner);
        Assert.AreEqual("broker down", unavailableEx.Message);
        Assert.AreSame(inner, unavailableEx.InnerException);

        var serializationEx = new MessageSerializationException("invalid json", inner);
        Assert.AreEqual("invalid json", serializationEx.Message);
        Assert.AreSame(inner, serializationEx.InnerException);
    }

    [TestMethod]
    public void SpecializedExceptionsExposeStructuredDiagnosticProperties()
    {
        Guid messageId = Guid.CreateVersion7();

        var leaseEx = new DeliveryLeaseExpiredException("del-1", TimeSpan.FromSeconds(30));
        Assert.AreEqual("del-1", leaseEx.DeliveryId);
        Assert.AreEqual(TimeSpan.FromSeconds(30), leaseEx.LeaseDuration);
        StringAssert.Contains(leaseEx.Message, "del-1", StringComparison.Ordinal);

        var dupEx = new DuplicateMessageTypeException("urn:message:orders:created:v1", typeof(string), typeof(Uri));
        Assert.AreEqual("urn:message:orders:created:v1", dupEx.MessageTypeUrn);
        Assert.AreEqual(typeof(string), dupEx.FirstType);
        Assert.AreEqual(typeof(Uri), dupEx.SecondType);

        var notEnabledEx = new ServiceBrokerNotEnabledException("OrdersDb");
        Assert.AreEqual("OrdersDb", notEnabledEx.DatabaseName);
        StringAssert.Contains(notEnabledEx.Message, "ALTER DATABASE [OrdersDb] SET ENABLE_BROKER;", StringComparison.Ordinal);

        var unsupportedEx = new ServiceBrokerUnsupportedEngineException(5, "Azure SQL DB unsupported");
        Assert.AreEqual(5, unsupportedEx.EngineEdition);

        var topoEx = new TopologyValidationException("missing objects", ["[sb].[q_orders]"]);
        Assert.AreEqual(1, topoEx.MissingObjects.Count);
        Assert.AreEqual("[sb].[q_orders]", topoEx.MissingObjects[0]);

        var schemaEx = new IncompatibleSchemaVersionException(3, 1);
        Assert.AreEqual(3, schemaEx.DatabaseVersion);
        Assert.AreEqual(1, schemaEx.MaxSupportedVersion);

        var tooLargeEx = new MessageTooLargeException(5_000_000, 4_194_304);
        Assert.AreEqual(5_000_000, tooLargeEx.ActualSizeBytes);
        Assert.AreEqual(4_194_304, tooLargeEx.MaxAllowedBytes);

        var disabledEx = new QueueDisabledException("[sb].[q_orders]");
        Assert.AreEqual("[sb].[q_orders]", disabledEx.QueueName);

        var timeoutEx = new RequestTimeoutException(messageId, TimeSpan.FromSeconds(15));
        Assert.AreEqual(messageId, timeoutEx.RequestMessageId);
        Assert.AreEqual(TimeSpan.FromSeconds(15), timeoutEx.Timeout);

        var faultEx = new RequestFaultException(messageId, "System.ArgumentException", "Invalid total", "INVALID_TOTAL");
        Assert.AreEqual(messageId, faultEx.RequestMessageId);
        Assert.AreEqual("System.ArgumentException", faultEx.RemoteExceptionType);
        Assert.AreEqual("Invalid total", faultEx.RemoteMessage);
        Assert.AreEqual("INVALID_TOTAL", faultEx.ErrorCode);
    }

    [TestMethod]
    public void ExceptionsRejectEmptyRequiredArguments()
    {
        Assert.ThrowsExactly<ArgumentException>(() => new ServiceBrokerConfigurationException(" "));
        Assert.ThrowsExactly<ArgumentException>(() => new DeliveryLeaseExpiredException("", TimeSpan.FromSeconds(1)));
        Assert.ThrowsExactly<ArgumentException>(() => new ServiceBrokerNotEnabledException(""));
        Assert.ThrowsExactly<ArgumentException>(() => new QueueDisabledException(""));
        Assert.ThrowsExactly<ArgumentNullException>(() => new TopologyValidationException("err", null!));
    }
}
