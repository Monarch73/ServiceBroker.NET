using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using ServiceBroker.Net.Diagnostics;
using ServiceBroker.Net.Exceptions;
using ServiceBroker.Net.Management;
using ServiceBroker.Net.Protocol;
using ServiceBroker.Net.Service.Configuration;
using ServiceBroker.Net.Service.Topology;

namespace ServiceBroker.Net.Tests.Unit;

/// <summary>
/// Verifies Schema v6 T-SQL native bridge DDL, stored procedure batch separation,
/// <c>sb_sql_producer</c> least-privilege grants, headers, metrics, and additive DTO extensions.
/// </summary>
[TestClass]
[TestCategory(TestCategories.Unit)]
public sealed class TSqlTopologyScriptTests
{
    private static readonly string[] ExpectedTSqlMetrics =
    [
        "servicebroker.tsql.messages.received",
        "servicebroker.tsql.dialogs.rotated",
        "servicebroker.tsql.dialogs.cleaned",
    ];

    [TestMethod]
    public void ProvisioningScriptContainsTSqlBridgeObjectsAndGoSeparators()
    {
        var options = new TopologyOptions
        {
            SchemaName = "sb",
            ServicePrefix = "//servicebroker.net",
            MaxMessageSizeBytes = 2_097_152,
        };
        options.Endpoints.Add(new EndpointTopologyDefinition("orders"));
        TopologyModel model = TopologyModel.Build(options);

        string script = TopologyScriptGenerator.GenerateProvisioningScript(model);
        string scriptAgain = TopologyScriptGenerator.GenerateProvisioningScript(model);

        Assert.AreEqual(script, scriptAgain);
        StringAssert.Contains(script, "SQL Server 2022+ / Azure SQL MI (COMPATIBILITY_LEVEL >= 160)", StringComparison.Ordinal);
        StringAssert.Contains(script, "CREATE TABLE [sb].[TSqlDialogPool]", StringComparison.Ordinal);
        StringAssert.Contains(script, "CREATE QUEUE [sb].[q_tsql_initiator]", StringComparison.Ordinal);
        StringAssert.Contains(script, "CREATE SERVICE [//servicebroker.net/services/system/tsql-initiator]", StringComparison.Ordinal);
        StringAssert.Contains(script, "CREATE OR ALTER PROCEDURE [sb].[sp_Send]", StringComparison.Ordinal);
        StringAssert.Contains(script, "CREATE OR ALTER PROCEDURE [sb].[sp_Publish]", StringComparison.Ordinal);
        StringAssert.Contains(script, "WITH EXECUTE AS OWNER", StringComparison.Ordinal);
        StringAssert.Contains(script, "Latin1_General_100_CI_AS_SC_UTF8", StringComparison.Ordinal);
        StringAssert.Contains(script, "JSON_OBJECT(", StringComparison.Ordinal);
        StringAssert.Contains(script, "ABSENT ON NULL", StringComparison.Ordinal);
        StringAssert.Contains(script, "JSON_MODIFY(", StringComparison.Ordinal);
        StringAssert.Contains(script, "JSON_ARRAY(@MessageType)", StringComparison.Ordinal);
        StringAssert.Contains(script, "ISJSON(@HeadersJson, OBJECT) <> 1", StringComparison.Ordinal);
        StringAssert.Contains(script, "DATALENGTH([key]) / 2 > 256", StringComparison.Ordinal);
        StringAssert.Contains(script, "DATALENGTH([value]) / 2 > 4096", StringComparison.Ordinal);
        StringAssert.Contains(script, "2097152", StringComparison.Ordinal);
        StringAssert.Contains(script, "@CausationId UNIQUEIDENTIFIER = NULL", StringComparison.Ordinal);
        StringAssert.Contains(script, "@ConversationId UNIQUEIDENTIFIER = NULL", StringComparison.Ordinal);
        StringAssert.Contains(script, "ORDER BY s.[SubscriberService] ASC", StringComparison.Ordinal);

        Assert.IsFalse(script.Contains("JSON_OBJECTAGG", StringComparison.OrdinalIgnoreCase));
        Assert.IsFalse(script.Contains("sp_executesql", StringComparison.OrdinalIgnoreCase));
        Assert.IsFalse(script.Contains("WITH CLEANUP", StringComparison.OrdinalIgnoreCase));

        // Verify every THROW error code 51001..51013 is emitted.
        for (int code = 51001; code <= 51013; code++)
        {
            StringAssert.Contains(script, $"THROW {code},", StringComparison.Ordinal);
        }

        // sp_Publish calls the function, so a fresh deployment must create the function first.
        int functionIndex = script.IndexOf("CREATE OR ALTER FUNCTION [sb].[fn_MatchRoutingKey]", StringComparison.Ordinal);
        Assert.IsGreaterThan(0, functionIndex);
        Assert.IsLessThan(script.IndexOf("CREATE OR ALTER PROCEDURE [sb].[sp_Send]", StringComparison.Ordinal), functionIndex);
        StringAssert.Contains(script, "WITH SCHEMABINDING", StringComparison.Ordinal);
        StringAssert.Contains(script, "PRIMARY KEY CLUSTERED ([MessageType], [SubscriberService], [BindingKey])", StringComparison.Ordinal);
        StringAssert.Contains(script, "'routingKey': @normalizedRoutingKey", StringComparison.Ordinal);

        // Verify GO batch separator appears immediately before and after fn_MatchRoutingKey, sp_Send, and sp_Publish,
        // and that neither stored procedure contains dynamic SQL (EXEC / sp_executesql).
        string[] lines = script.Split('\n').Select(static l => l.TrimEnd('\r')).ToArray();
        _ = AssertObjectIsIsolatedByGoAndGetBody(lines, "CREATE OR ALTER FUNCTION [sb].[fn_MatchRoutingKey] (@Pattern NVARCHAR(256), @RoutingKey NVARCHAR(256))");
        string sendProcBody = AssertObjectIsIsolatedByGoAndGetBody(lines, "CREATE OR ALTER PROCEDURE [sb].[sp_Send]");
        string publishProcBody = AssertObjectIsIsolatedByGoAndGetBody(lines, "CREATE OR ALTER PROCEDURE [sb].[sp_Publish]");
        StringAssert.Contains(publishProcBody, "sys.sp_getapplock", StringComparison.Ordinal);
        StringAssert.Contains(publishProcBody, "sys.sp_releaseapplock", StringComparison.Ordinal);
        StringAssert.Contains(publishProcBody, "@Resource = N'[sb].[Subscriptions]:registration'", StringComparison.Ordinal);
        StringAssert.Contains(publishProcBody, "@LockMode = 'Shared'", StringComparison.Ordinal);
        StringAssert.Contains(publishProcBody, "@LockOwner = 'Transaction'", StringComparison.Ordinal);
        StringAssert.Contains(publishProcBody, "@DbPrincipal = 'public'", StringComparison.Ordinal);
        StringAssert.Contains(publishProcBody, "@@OPTIONS & 16384", StringComparison.Ordinal);
        StringAssert.Contains(publishProcBody, "SET XACT_ABORT ON;", StringComparison.Ordinal);
        StringAssert.Contains(publishProcBody, "XACT_STATE() = 1", StringComparison.Ordinal);
        Assert.IsFalse(publishProcBody.Contains("@LockOwner = 'Session'", StringComparison.OrdinalIgnoreCase));

        foreach (string body in new[] { sendProcBody, publishProcBody })
        {
            Assert.IsFalse(body.Contains("EXEC(", StringComparison.OrdinalIgnoreCase));
            Assert.IsFalse(body.Contains("EXECUTE(", StringComparison.OrdinalIgnoreCase));
            Assert.IsFalse(body.Contains("EXEC ", StringComparison.OrdinalIgnoreCase));
            Assert.IsFalse(body.Contains("sp_executesql", StringComparison.OrdinalIgnoreCase));
        }
    }

    [TestMethod]
    public void GenerateProvisioningScriptAppendsSqlProducerGrantsWhenRequested()
    {
        var options = new TopologyOptions();
        options.Endpoints.Add(new EndpointTopologyDefinition("orders"));
        TopologyModel model = TopologyModel.Build(options);

        string script = TopologyScriptGenerator.GenerateProvisioningScript(
            model,
            grantRoleName: "sb_service_runtime",
            includeDlqReceiveGrant: true,
            sqlProducerRoleName: "custom_sql_producer");

        StringAssert.Contains(script, "GRANT EXECUTE ON [sb].[sp_Send] TO [custom_sql_producer];", StringComparison.Ordinal);
        StringAssert.Contains(script, "GRANT EXECUTE ON [sb].[sp_Publish] TO [custom_sql_producer];", StringComparison.Ordinal);
    }

    [TestMethod]
    public void GenerateSqlProducerGrantScriptEmitsStrictlyExecuteOnlyGrants()
    {
        var options = new TopologyOptions();
        options.Endpoints.Add(new EndpointTopologyDefinition("orders"));
        TopologyModel model = TopologyModel.Build(options);

        string grantScript = TopologyScriptGenerator.GenerateSqlProducerGrantScript(model);

        StringAssert.Contains(grantScript, "GRANT EXECUTE ON [sb].[sp_Send] TO [sb_sql_producer];", StringComparison.Ordinal);
        StringAssert.Contains(grantScript, "GRANT EXECUTE ON [sb].[sp_Publish] TO [sb_sql_producer];", StringComparison.Ordinal);

        Assert.IsFalse(grantScript.Contains("RECEIVE", StringComparison.OrdinalIgnoreCase));
        Assert.IsFalse(grantScript.Contains("CREATE", StringComparison.OrdinalIgnoreCase));
        Assert.IsFalse(grantScript.Contains("ALTER", StringComparison.OrdinalIgnoreCase));
        Assert.IsFalse(grantScript.Contains("SELECT", StringComparison.OrdinalIgnoreCase));
        Assert.IsFalse(grantScript.Contains("SEND ON SERVICE", StringComparison.OrdinalIgnoreCase));

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => TopologyScriptGenerator.GenerateSqlProducerGrantScript(model, "bad]; DROP ROLE sb_sql_producer; --"));
    }

    [TestMethod]
    public void GenerateLeastPrivilegeGrantScriptIncludesTSqlDialogPoolDmlAndInitiatorQueueReceive()
    {
        var options = new TopologyOptions();
        options.Endpoints.Add(new EndpointTopologyDefinition("orders"));
        TopologyModel model = TopologyModel.Build(options);

        string grantScript = TopologyScriptGenerator.GenerateLeastPrivilegeGrantScript(model, "sb_service_runtime");

        StringAssert.Contains(grantScript, "GRANT SELECT, INSERT, UPDATE, DELETE ON [sb].[TSqlDialogPool] TO [sb_service_runtime];", StringComparison.Ordinal);
        StringAssert.Contains(grantScript, "GRANT RECEIVE ON [sb].[q_tsql_initiator] TO [sb_service_runtime];", StringComparison.Ordinal);
        StringAssert.Contains(grantScript, "GRANT SEND ON SERVICE::[//servicebroker.net/services/system/tsql-initiator] TO [sb_service_runtime];", StringComparison.Ordinal);
        StringAssert.Contains(grantScript, "GRANT VIEW DEFINITION ON SCHEMA::[sb] TO [sb_service_runtime];", StringComparison.Ordinal);
        Assert.IsFalse(grantScript.Contains("CREATE QUEUE", StringComparison.OrdinalIgnoreCase));
        Assert.IsFalse(grantScript.Contains("CREATE PROCEDURE", StringComparison.OrdinalIgnoreCase));
        Assert.IsFalse(grantScript.Contains("db_ddladmin", StringComparison.OrdinalIgnoreCase));
    }

    [TestMethod]
    public void TopologyModelRejectsNonPositiveMaxMessageSizeBytesAndCopiesFromTransportOptions()
    {
        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => TopologyModel.Build(new TopologyOptions { MaxMessageSizeBytes = 0 }));

        Assert.ThrowsExactly<ServiceBrokerConfigurationException>(
            () => TopologyModel.Build(new TopologyOptions { MaxMessageSizeBytes = -1 }));

        var transportOptions = new SqlServerTransportOptions { MaxMessageSizeBytes = 1_048_576 };
        TopologyOptions topologyOptions = transportOptions.ToTopologyOptions();
        Assert.AreEqual(1_048_576, topologyOptions.MaxMessageSizeBytes);

        TopologyModel model = TopologyModel.Build(topologyOptions);
        Assert.AreEqual(1_048_576, model.MaxMessageSizeBytes);
    }

    [TestMethod]
    public void AbstractionsExposeTSqlHeadersMetricsAndDefaultedDtoFields()
    {
        Assert.AreEqual("sb-source", ServiceBrokerHeaders.Source);
        Assert.AreEqual("sb-routing-key", ServiceBrokerHeaders.RoutingKey);
        Assert.AreEqual("tsql", ServiceBrokerHeaders.Sources.TSql);

        var recordedInstruments = new ConcurrentBag<string>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, meterListener) =>
        {
            if (string.Equals(instrument.Meter.Name, ServiceBrokerMetrics.MeterName, StringComparison.Ordinal)
                && instrument.Name.StartsWith("servicebroker.tsql.", StringComparison.Ordinal))
            {
                meterListener.EnableMeasurementEvents(instrument);
            }
        };
        listener.SetMeasurementEventCallback<long>((instrument, _, _, _) => recordedInstruments.Add(instrument.Name));
        listener.Start();

        ServiceBrokerMetrics.RecordTSqlMessageReceived("orders");
        ServiceBrokerMetrics.RecordTSqlDialogRotated();
        ServiceBrokerMetrics.RecordTSqlDialogCleaned();

        foreach (string expected in ExpectedTSqlMetrics)
        {
            Assert.IsTrue(recordedInstruments.Contains(expected), $"Expected metric '{expected}' to be recorded.");
        }

        var overview = new PipelineOverviewDto(
            "svc-1",
            "localhost/db",
            "sb",
            DateTimeOffset.UnixEpoch,
            "Healthy",
            ReadOnlyMode: false,
            PayloadInspectionEnabled: false,
            AllowAdministrativeDialogCleanup: false,
            ActiveGrpcStreams: 0,
            ActiveSqlWorkers: 0,
            RetryQueueDepth: 0,
            BusQueueDepth: 0,
            SchedulerQueueDepth: 0,
            PendingScheduledMessageCount: 0,
            Endpoints: [],
            Subscriptions: [],
            ConnectedClients: [],
            ConversationStates: [],
            TransmissionQueueErrors: []);
        Assert.AreEqual(0L, overview.TSqlInitiatorQueueDepth);

        var response = new TopologyScriptResponse("sb", 5, null, "-- script");
        Assert.IsNull(response.SqlProducerRole);
    }

    private static string AssertObjectIsIsolatedByGoAndGetBody(string[] lines, string headerLine)
    {
        int startIndex = Array.IndexOf(lines, headerLine);
        Assert.IsGreaterThan(0, startIndex, $"Object header '{headerLine}' not found.");

        int prevNonEmpty = startIndex - 1;
        while (prevNonEmpty >= 0 && string.IsNullOrWhiteSpace(lines[prevNonEmpty]))
        {
            prevNonEmpty--;
        }

        Assert.IsGreaterThanOrEqualTo(0, prevNonEmpty);
        Assert.AreEqual("GO", lines[prevNonEmpty], $"Expected GO immediately before '{headerLine}'.");

        int nextGo = Array.IndexOf(lines, "GO", startIndex + 1);
        Assert.IsGreaterThan(startIndex, nextGo, $"Expected GO after '{headerLine}'.");

        int endLine = nextGo - 1;
        while (endLine > startIndex && string.IsNullOrWhiteSpace(lines[endLine]))
        {
            endLine--;
        }

        Assert.AreEqual("END;", lines[endLine], $"Expected object '{headerLine}' to end cleanly with 'END;' before GO.");
        return string.Join('\n', lines[startIndex..(endLine + 1)]);
    }
}
